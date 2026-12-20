package messagestore

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"gorm.io/gen/field"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"qingbook/internal/cache"
	p "qingbook/internal/platform"
	"qingbook/internal/platform/media"
	messagestorepb "qingbook/internal/services/message-store/proto"
	messagepb "qingbook/internal/services/message/proto"
)

type Service struct {
	messagestorepb.UnimplementedMessageStoreServer
	DB      *p.DB
	Shards  *Shards
	Objects media.Objects
	// Only an explicitly configured scanner can authorize a PDF.
	ScanPDF     func(context.Context, []byte) error
	mediaCalls  mediaBudget
	IndexToken  string
	Cache       *cache.Store
	reads       singleflight.Group
	RecallTTL   time.Duration
	AppendBatch int
	writes      appendQueue
	overloaded  atomic.Bool
	archiveNext atomic.Uint64
}

func (sh Shard) lockHead(tx *gorm.DB, cid string) (int64, error) {
	start := time.Now()
	defer func() { p.Observe("head_lock", time.Since(start)) }()
	// Existing conversations need only one locking read. On the first
	// append, concurrent creators race through an idempotent insert and
	// then read the winning row under the same transaction's lock.
	read := func() (int64, error) {
		var head TimelineHead
		err := p.Lock(sh.On(tx, TimelineHead{})).Select("seq").Where(p.Fields{"cid": cid}).Take(&head).Error
		return head.Seq, err
	}
	if seq, err := read(); !errors.Is(err, gorm.ErrRecordNotFound) {
		return seq, err
	}
	if err := p.InsertOnce(sh.On(tx, TimelineHead{}), &TimelineHead{CID: cid}); err != nil {
		return 0, err
	}
	return read()
}

func (sh Shard) updateHead(tx *gorm.DB, cid string, seq, now int64, mutation bool) error {
	fields := p.Fields{"seq": seq, "updated_at": now}
	if mutation {
		// Reactions and recalls change an existing message's state_seq.
		// Append-only batches preserve this cursor in the same locked row.
		fields["last_mutation_seq"] = seq
	}
	return sh.On(tx, TimelineHead{}).Where(p.Fields{"cid": cid}).Updates(fields).Error
}

func (sh Shard) advance(ctx context.Context, tx *gorm.DB, cid, mid, kind string, seq, now int64) error {
	if err := sh.On(tx, ConversationEvent{}).Create(&ConversationEvent{CID: cid, Seq: seq, EventType: kind, MID: mid, CreatedAt: now}).Error; err != nil {
		return err
	}
	if err := sh.updateHead(tx, cid, seq, now, true); err != nil {
		return err
	}
	return p.Emit(ctx, tx, p.Event{Kind: "conversation.changed", CID: cid, Version: seq, Seq: seq, Time: now, Reference: mid, Change: kind})
}

func (m Message) commit() *messagepb.Commit {
	return &messagepb.Commit{ClientMsgId: m.ClientID, MessageId: m.MID, Seq: m.Seq, ServerTime: m.CreatedAt, Status: "COMMITTED"}
}

func (s *Service) lookup(ctx context.Context, cid, client, digest string) (*messagepb.Commit, error) {
	if !p.ValidID(cid) || !p.ValidID(client) {
		return nil, p.Invalid
	}
	var row Message
	sh := s.Route(cid)
	e := sh.On(sh.DB.WithContext(ctx), Message{}).Select("mid", "seq", "created_at", "digest", "client_id").
		Where(p.Fields{"cid": cid, "sender": p.UID(ctx), "client_id": client}).Take(&row).Error
	if errors.Is(e, gorm.ErrRecordNotFound) {
		var f SendFailure
		e = sh.On(sh.DB.WithContext(ctx), SendFailure{}).
			Where(p.Fields{"cid": cid, "sender": p.UID(ctx), "client_id": client}).Take(&f).Error
		sh.observe("lookup", e)
		if errors.Is(e, gorm.ErrRecordNotFound) {
			return nil, p.Missing
		}
		if e != nil {
			return nil, e
		}
		if digest != "" && digest != f.Digest {
			return nil, p.Duplicate
		}
		return f.result(), nil
	}
	sh.observe("lookup", e)
	if e != nil {
		return nil, e
	}
	if digest != "" && digest != row.Digest {
		return nil, p.Duplicate
	}
	return row.commit(), nil
}

func (s *Service) LookupCommit(ctx context.Context, r *messagepb.Lookup) (*messagepb.Commit, error) {
	return s.lookup(ctx, r.ConversationId, r.ClientMsgId, "")
}

func (s *Service) InspectReceipt(ctx context.Context, r *messagestorepb.ReceiptLookup) (*messagepb.Commit, error) {
	if len(r.Digest) != 64 {
		return nil, p.Invalid
	}
	return s.lookup(ctx, r.ConversationId, r.ClientMsgId, r.Digest)
}

func (s *Service) InspectSend(ctx context.Context, r *messagepb.Send) (*messagepb.Commit, error) {
	return s.lookup(ctx, r.ConversationId, r.ClientMsgId, p.Digest(r))
}

func (s *Service) ApplyMutation(ctx context.Context, r *messagestorepb.MutationRequest) (*messagepb.MutationResult, error) {
	m := r.Mutation
	if m == nil || !p.ValidID(m.ConversationId) || !p.ValidID(m.MessageId) || !p.ValidID(m.OperationId) {
		return nil, p.Invalid
	}
	cid, mid := m.ConversationId, m.MessageId
	sh := s.Route(cid)
	result := new(messagepb.MutationResult)
	// The same (account, operation) cannot be reused in another database.
	// Bind its digest first, without holding a lock across primaries. A crash
	// here leaves a retryable claim, never a successful mutation receipt.
	owner := s.Route(p.CommandKey(p.UID(ctx), "mutation", m.OperationId))
	if owner.DB != sh.DB {
		var claim *p.CommandResult
		if err := owner.write(ctx, "bind_mutation", func(tx *gorm.DB) error {
			var err error
			claim, err = owner.DB.ReserveCommand(ctx, tx, "mutation", m.OperationId, r)
			return err
		}); err != nil {
			return nil, err
		}
		// Offline resharding places existing receipts with their binding.
		if claim.Result != nil {
			p.Count("idempotent_replay")
			return result, proto.Unmarshal(claim.Result, result)
		}
	}
	err := sh.write(ctx, "mutation", func(tx *gorm.DB) error {
		head, e := sh.lockHead(tx, cid)
		if e != nil {
			return e
		}
		return sh.DB.Command(ctx, tx, "mutation", m.OperationId, r, result, func() error {
			var row Message
			e := sh.On(tx, Message{}).Select("sender", "created_at", "recalled", "msg_type").Where(p.Fields{"cid": cid, "mid": mid}).Take(&row).Error
			if errors.Is(e, gorm.ErrRecordNotFound) || row.Recalled {
				return p.Missing
			}
			if e != nil {
				return e
			}
			now := p.Now()
			kind := "reaction"
			result.Seq = head + 1
			if r.Recall {
				if row.Sender != p.UID(ctx) {
					return p.Forbidden
				}
				if s.RecallTTL > 0 && now-row.CreatedAt > s.RecallTTL.Milliseconds() {
					return status.Error(codes.FailedPrecondition, "RECALL_EXPIRED")
				}
				kind = "recall"
				if row.MsgType == "pdf" || row.MsgType == "image" {
					if e = sh.On(tx, ChatUpload{}).Where(p.Fields{"cid": cid, "mid": mid, "state": "bound"}).Updates(p.Fields{"state": "revoked", "file_name": ""}).Error; e != nil {
						return e
					}
				}
				if e = sh.On(tx, Reaction{}).Where(p.Fields{"mid": mid}).Delete(&Reaction{}).Error; e != nil {
					return e
				}
				e = sh.On(tx, Message{}).Where(p.Fields{"cid": cid, "mid": mid}).Updates(p.Fields{"recalled": true, "body": nil, "state_seq": result.Seq}).Error
			} else {
				if sh.overloaded.Load() {
					return p.Unavailable
				}
				if e = sh.replace(ctx, tx, m, result); e != nil {
					return e
				}
				e = sh.On(tx, Message{}).Where(p.Fields{"cid": cid, "mid": mid}).Update("state_seq", result.Seq).Error
			}
			if e != nil {
				return e
			}
			return sh.advance(ctx, tx, cid, mid, kind, result.Seq, now)
		})
	})
	return result, err
}

func (sh Shard) replace(ctx context.Context, tx *gorm.DB, m *messagepb.Mutation, result *messagepb.MutationResult) error {
	mid, uid := m.MessageId, p.UID(ctx)
	var row Reaction
	key := p.Fields{"mid": mid, "uid": uid}
	e := sh.On(tx, Reaction{}).Where(key).Limit(1).Find(&row).Error
	if e != nil {
		return e
	}
	if m.ExpectedVersion != row.Version {
		return p.Conflict
	}
	result.Version = row.Version + 1
	result.Emoji = m.Emoji
	if row.Version == 0 {
		e = sh.On(tx, Reaction{}).Create(&Reaction{MID: mid, UID: uid, Emoji: m.Emoji, Version: result.Version}).Error
	} else {
		e = sh.On(tx, Reaction{}).Where(key).Updates(p.Fields{"emoji": m.Emoji, "version": result.Version}).Error
	}
	if e != nil {
		return e
	}
	item := new(messagepb.Item)
	if e = fillReactions(ctx, sh.On(tx, Reaction{}), map[string]*messagepb.Item{mid: item}); e != nil {
		return e
	}
	result.Reactions = item.Reactions
	return nil
}

func fillReactions(ctx context.Context, q *gorm.DB, items map[string]*messagepb.Item) error {
	if len(items) == 0 {
		return nil
	}
	ids := make([]string, 0, len(items))
	for id := range items {
		ids = append(ids, id)
	}
	// Separate the viewer's row in the same aggregate query. An empty emoji
	// retains the viewer's version but contributes no public reaction.
	var rows []struct {
		MID     string `gorm:"column:mid"`
		Emoji   string
		Mine    bool
		Total   int32
		Version int64
	}
	uid := p.UID(ctx)
	err := q.Model(&Reaction{}).Clauses(p.Project(
		field.NewString("", "mid"), field.NewString("", "emoji"),
		field.NewString("", "uid").Eq(uid).As("mine"),
		field.NewString("", "uid").Count().As("total"), field.NewInt64("", "version").Max().As("version"),
	)).Where(p.Fields{"mid": ids}).Where(clause.Or(p.Ne("emoji", ""), p.Eq("uid", uid))).
		Group("mid").Group("emoji").Group("mine").Find(&rows).Error
	if err != nil {
		return err
	}
	for _, row := range rows {
		it := items[row.MID]
		if it == nil || it.Recalled {
			continue
		}
		if row.Mine {
			it.MyReaction, it.ReactionVersion = row.Emoji, row.Version
		}
		if row.Emoji != "" {
			if it.Reactions == nil {
				it.Reactions = map[string]int32{}
			}
			it.Reactions[row.Emoji] += row.Total
		}
	}
	return nil
}

// RefreshBudget is a soft circuit breaker, sampled off the write path. The
// threshold must leave headroom for the interval, in-flight work and recalls.
// Lookup, replay, reads and recall stay available when the relay is down.
func (s *Service) RefreshBudget(ctx context.Context, threshold int) error {
	var total int64
	var errs []error
	for _, sh := range s.all() {
		if sh.Table != 0 { // One Outbox and one admission budget per database.
			continue
		}
		n, err := sh.pending(ctx, threshold)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		sh.overloaded.Store(n >= int64(threshold))
		shardPending.WithLabelValues(sh.label()).Set(float64(n))
		total += n
	}
	if len(errs) == 0 {
		p.Gauges.WithLabelValues("write_outbox_pending").Set(float64(total))
	}
	return errors.Join(errs...)
}

func (sh Shard) pending(ctx context.Context, threshold int) (int64, error) {
	pending := sh.DB.WithContext(ctx).Model(&p.Outbox{}).Where(p.Fields{"published_at": 0}).Session(&gorm.Session{})
	// Cap the work when the relay is down. Only count the entire queue
	// when the indexed probe did not find the threshold row.
	var n int64
	if threshold > 0 {
		probe := pending.Select("event_id").Offset(threshold - 1).Limit(1).Find(&p.Outbox{})
		if probe.Error != nil {
			return 0, probe.Error
		}
		if probe.RowsAffected > 0 {
			n = int64(threshold)
		} else if err := pending.Count(&n).Error; err != nil {
			return 0, err
		}
	}
	return n, nil
}
