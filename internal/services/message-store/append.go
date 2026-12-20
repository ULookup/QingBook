package messagestore

import (
	"context"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	messagepb "qingbook/internal/services/message/proto"
)

type sendKey struct{ sender, client string }

type appendCall struct {
	ctx    context.Context
	key    sendKey
	req    *messagepb.Send
	digest string
	body   []byte
	ready  chan []*appendCall
	result *messagepb.Commit
	err    error
	// Only the Kafka writer persists permanent business rejections.
	queued    bool
	rejection string
	replay    bool
}

// Only concurrent requests for the same conversation on this replica share
// a transaction. The database head lock remains authoritative across replicas.
// A leader starts immediately and passes already waiting requests to the next
// leader on completion. There are no timers or permanent goroutines per group.
type appendQueue struct {
	mu      sync.Mutex
	waiting map[string][]*appendCall
}

const maxQueuedPerConversation = 256

func (q *appendQueue) enter(cid string, call *appendCall) []*appendCall {
	q.mu.Lock()
	queue, busy := q.waiting[cid]
	if !busy {
		if q.waiting == nil {
			q.waiting = make(map[string][]*appendCall)
		}
		q.waiting[cid] = nil
		q.mu.Unlock()
		return []*appendCall{call}
	}
	if len(queue) >= maxQueuedPerConversation {
		q.mu.Unlock()
		p.Count("append_queue_full")
		call.err = p.Unavailable
		return nil
	}
	call.ready = make(chan []*appendCall, 1)
	q.waiting[cid] = append(queue, call)
	q.mu.Unlock()
	start := time.Now()
	p.Gauges.WithLabelValues("queued_appends").Inc()
	batch := <-call.ready // nil when this call was completed by a peer
	p.Gauges.WithLabelValues("queued_appends").Dec()
	p.Observe("append_queue", time.Since(start))
	return batch
}

func (q *appendQueue) leave(cid string, limit int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	queue := q.waiting[cid]
	if len(queue) == 0 {
		delete(q.waiting, cid)
		return
	}
	n := min(limit, len(queue))
	q.waiting[cid] = queue[n:]
	queue[0].ready <- queue[:n:n]
}

func prepareAppend(ctx context.Context, r *messagepb.Send) (*appendCall, error) {
	cid := r.ConversationId
	if !p.ValidID(cid) || !p.ValidID(r.ClientMsgId) || !p.ValidText(r.Text, 4096) {
		return nil, p.Invalid
	}
	body, err := proto.Marshal(&messagepb.Item{Text: r.Text, ReplyTo: r.ReplyTo, MentionIds: r.MentionIds, Activity: r.Activity, MeetupId: r.MeetupId, ThreadRootId: r.ThreadRootId})
	if err != nil {
		return nil, err
	}
	return &appendCall{ctx: ctx, key: sendKey{p.UID(ctx), r.ClientMsgId}, req: r, digest: p.Digest(r), body: body}, nil
}

func (s *Service) Append(ctx context.Context, r *messagepb.Send) (*messagepb.Commit, error) {
	call, err := prepareAppend(ctx, r)
	if err != nil {
		return nil, err
	}
	cid := r.ConversationId
	batch := []*appendCall{call}
	if s.AppendBatch > 1 {
		batch = s.writes.enter(cid, call)
		if batch == nil {
			return call.result, call.err
		}
		defer s.writes.leave(cid, s.AppendBatch)
	}
	// Publish results only after commit. A transaction failure (including an
	// unexpected panic) must not expose provisional IDs to any waiting caller.
	err = p.Unavailable
	defer func() {
		for _, follower := range batch[1:] {
			if err != nil {
				follower.result, follower.err = nil, err
			}
			close(follower.ready)
		}
	}()
	err = s.commitAppends(cid, batch)
	if err != nil {
		return nil, err
	}
	return call.result, call.err
}

// A single cancelled RPC must not roll back other active callers. Use the
// latest live deadline for a shared transaction, and skip cancelled callers
// before assigning sequences. An in-flight commit can outlive its reply.
func batchContext(batch []*appendCall) (context.Context, context.CancelFunc) {
	if len(batch) == 1 {
		return context.WithCancel(batch[0].ctx)
	}
	var last time.Time
	for _, call := range batch {
		if call.ctx.Err() != nil {
			continue
		}
		deadline, ok := call.ctx.Deadline()
		if !ok {
			deadline = time.Now().Add(5 * time.Second)
		}
		if deadline.After(last) {
			last = deadline
		}
	}
	return context.WithDeadline(context.Background(), last)
}

type original struct {
	digest string
	result *messagepb.Commit
}

// Look up both dimensions of the unique send key under the conversation lock.
// A second lookup in the in-memory map handles repeats within this transaction.
func (sh Shard) committed(tx *gorm.DB, cid string, batch []*appendCall) (map[sendKey]original, error) {
	// Keep each sender paired with only its own client IDs. A busy sender
	// contributes one indexed IN range instead of dozens of OR branches.
	clients := make(map[string][]string)
	var senders []string
	for _, call := range batch {
		sender := call.key.sender
		if clients[sender] == nil {
			senders = append(senders, sender)
		}
		clients[sender] = append(clients[sender], call.key.client)
	}
	keys := make([]clause.Expression, 0, len(senders))
	for _, sender := range senders {
		keys = append(keys, clause.And(p.Eq("sender", sender), p.Eq("client_id", clients[sender])))
	}
	var rows []Message
	err := sh.On(tx, Message{}).Select("sender", "client_id", "digest", "mid", "seq", "created_at").
		Where(p.Fields{"cid": cid}).Where(clause.Or(keys...)).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	seen := make(map[sendKey]original, len(batch))
	for _, row := range rows {
		seen[sendKey{row.Sender, row.ClientID}] = original{row.Digest, row.commit()}
	}
	var failed []SendFailure
	if err := sh.On(tx, SendFailure{}).Where(p.Fields{"cid": cid}).Where(clause.Or(keys...)).Find(&failed).Error; err != nil {
		return nil, err
	}
	for _, row := range failed {
		seen[sendKey{row.Sender, row.ClientID}] = original{row.Digest, row.result()}
	}
	return seen, nil
}

func (sh Shard) quoteTargets(tx *gorm.DB, cid string, batch []*appendCall) (map[string]bool, error) {
	var quotes, ids []string
	for _, call := range batch {
		if call.req.ReplyTo != "" {
			quotes = append(quotes, call.req.ReplyTo)
		}
		if call.req.ThreadRootId != "" {
			quotes = append(quotes, call.req.ThreadRootId)
		}
	}
	if len(quotes) == 0 {
		return nil, nil
	}
	if err := sh.On(tx, Message{}).Where(p.Fields{"cid": cid, "recalled": false, "mid": quotes}).Pluck("mid", &ids).Error; err != nil {
		return nil, err
	}
	targets := make(map[string]bool, len(ids))
	for _, id := range ids {
		targets[id] = true
	}
	return targets, nil
}

func (s *Service) commitAppends(cid string, batch []*appendCall) error {
	ctx, cancel := batchContext(batch)
	defer cancel()
	return s.persistAppends(ctx, cid, batch)
}

func (s *Service) persistAppends(ctx context.Context, cid string, batch []*appendCall) error {
	p.Count("append_transactions")
	p.Add("append_commands", len(batch))
	sh := s.Route(cid)
	return sh.write(ctx, "append", func(tx *gorm.DB) error {
		head, err := sh.lockHead(tx, cid)
		if err != nil {
			return err
		}
		seen, err := sh.committed(tx, cid, batch)
		if err != nil {
			return err
		}
		targets, err := sh.quoteTargets(tx, cid, batch)
		if err != nil {
			return err
		}
		var messages []Message
		var refs []ConversationEvent
		var failures []SendFailure
		var events []p.Event
		for _, call := range batch {
			if call.err = call.ctx.Err(); call.err != nil {
				if call.queued {
					return call.err
				}
				continue
			}
			if prev, ok := seen[call.key]; ok {
				if prev.digest != call.digest || !call.queued && prev.result.Status == "FAILED" {
					call.err = p.Duplicate
				} else {
					call.result = prev.result
					call.replay = true
					p.Count("idempotent_replay")
				}
				continue
			}
			if sh.overloaded.Load() {
				p.Count("outbox_backpressure")
				if call.queued {
					return p.Unavailable
				}
				call.err = p.Unavailable
				continue
			}
			if quote := call.req.ReplyTo; quote != "" && !targets[quote] && call.rejection == "" {
				if !call.queued {
					call.err = p.Missing
					continue
				}
				call.rejection = p.Code(p.Missing)
			}
			if call.rejection != "" {
				f := SendFailure{CID: cid, Sender: call.key.sender, ClientID: call.key.client, Digest: call.digest, Code: call.rejection, FailedAt: p.Now()}
				failures = append(failures, f)
				call.result = f.result()
				seen[call.key] = original{call.digest, call.result}
				events = append(events, p.TraceEvent(call.ctx, p.Event{Kind: "send.failed", CID: cid, Users: []string{call.key.sender}, Time: f.FailedAt}))
				continue
			}
			mid, now := p.ID("m"), p.Now()
			row := Message{CID: cid, Seq: head + 1, MID: mid, Sender: call.key.sender, ClientID: call.key.client, Digest: call.digest,
				CreatedAt: now, MsgType: call.req.Type, Body: call.body, StateSeq: head + 1}
			// Never assign a sequence to a rejected attachment or thread
			// reference. Storage errors still abort the whole transaction.
			switch {
			case call.req.UploadId != "":
				call.err = sh.bindUpload(tx, call, &row)
			case call.req.ThreadRootId != "":
				if !targets[call.req.ThreadRootId] {
					call.err = p.Missing
				} else {
					call.err = sh.recordReply(tx, call.req, &row)
				}
			}
			if call.err != nil {
				if call.err == p.Missing || call.err == p.Duplicate || call.err == p.Invalid || call.err == p.Conflict {
					continue
				}
				return call.err
			}
			head++
			if call.req.ThreadRootId != "" {
				events = append(events, p.TraceEvent(call.ctx, p.Event{Kind: "thread.replied", CID: cid, Key: call.req.ThreadRootId, Reference: mid, Actor: row.Sender, Seq: head, Version: head, Time: now}))
			}
			call.result = row.commit()
			seen[call.key] = original{call.digest, call.result}
			messages = append(messages, row)
			refs = append(refs, ConversationEvent{CID: cid, Seq: head, EventType: "message", MID: mid, CreatedAt: now})
			events = append(events, p.TraceEvent(call.ctx, p.Event{Kind: "conversation.changed", CID: cid, Version: head, Seq: head, Time: now, Reference: mid, Change: "message"}))
		}
		if len(events) == 0 {
			return nil
		}
		if len(failures) > 0 {
			if err := sh.On(tx, SendFailure{}).Create(&failures).Error; err != nil {
				return err
			}
		}
		if n := len(messages); n > 0 {
			if err := sh.On(tx, Message{}).Create(&messages).Error; err != nil {
				return err
			}
			if err := sh.On(tx, ConversationEvent{}).Create(&refs).Error; err != nil {
				return err
			}
			if err := sh.updateHead(tx, cid, head, messages[n-1].CreatedAt, false); err != nil {
				return err
			}
		}
		return p.EmitBatch(ctx, tx, events)
	})
}
