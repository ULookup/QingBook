package messagestore

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	messagestorepb "qingbook/internal/services/message-store/proto"
	messagepb "qingbook/internal/services/message/proto"
)

func (s *Service) GetHeads(ctx context.Context, r *messagestorepb.Conversations) (*messagestorepb.Heads, error) {
	if len(r.ConversationIds) < 1 || len(r.ConversationIds) > 2000 {
		return nil, p.Invalid
	}
	// Bound the number of simultaneous SQL calls. A failed primary must not
	// turn a known conversation into a zero head on another shard.
	type batch struct {
		ids  []string
		rows []TimelineHead
	}
	batches := make(map[Shard]*batch)
	for _, cid := range r.ConversationIds {
		sh := s.Route(cid)
		if batches[sh] == nil {
			batches[sh] = new(batch)
		}
		batches[sh].ids = append(batches[sh].ids, cid)
	}
	group, sub := errgroup.WithContext(ctx)
	group.SetLimit(8)
	for sh, b := range batches {
		group.Go(func() error {
			err := sh.On(sh.DB.WithContext(sub), TimelineHead{}).Where(p.Fields{"cid": b.ids}).Find(&b.rows).Error
			sh.observe("heads", err)
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	heads := make(map[string]TimelineHead, len(r.ConversationIds))
	for _, b := range batches {
		for _, row := range b.rows {
			heads[row.CID] = row
		}
	}
	out := new(messagestorepb.Heads)
	for _, id := range r.ConversationIds {
		row := heads[id]
		out.Heads = append(out.Heads, &messagestorepb.Head{ConversationId: id, Seq: row.Seq, UpdatedAt: row.UpdatedAt, MinAfterSeq: row.MinAfter})
		out.ArchivedThrough = append(out.ArchivedThrough, row.ArchivedThrough)
		out.LastMutationSeq = append(out.LastMutationSeq, row.LastMutationSeq)
	}
	return out, nil
}

type record struct {
	item *messagepb.Item
	body []byte
	key  string
}

func selectRecords(ctx context.Context, q *gorm.DB) ([]record, error) {
	var rows []Message
	if err := q.Omit("digest").Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]record, 0, len(rows))
	for _, row := range rows {
		out = append(out, makeRecord(ctx, row))
	}
	return out, nil
}

func makeRecord(ctx context.Context, row Message) record {
	it := &messagepb.Item{MessageId: row.MID, Seq: row.Seq, SenderId: row.Sender, ServerTime: row.CreatedAt,
		Type: row.MsgType, Recalled: row.Recalled, StateSeq: row.StateSeq}
	if row.Sender == p.UID(ctx) {
		it.ClientMsgId = row.ClientID
	}
	return record{item: it, body: row.Body, key: row.SegmentKey}
}

func (s *Service) hydrate(ctx context.Context, cid string, records []record) ([]*messagepb.Item, error) {
	items, err := s.hydrateBodies(ctx, cid, records)
	if err != nil {
		return nil, err
	}
	if err := s.reactions(ctx, cid, items); err != nil {
		return nil, err
	}
	return items, nil
}

func (s *Service) reactions(ctx context.Context, cid string, items []*messagepb.Item) error {
	byID := map[string]*messagepb.Item{}
	for _, it := range items {
		// Every reaction advances state_seq. Freshly appended messages
		// cannot yet have reactions, and a recall deletes all of them.
		if !it.Recalled && it.StateSeq != it.Seq {
			byID[it.MessageId] = it
		}
	}
	if len(byID) == 0 {
		return nil
	}
	sh := s.Route(cid)
	return fillReactions(ctx, sh.On(sh.DB.WithContext(ctx), Reaction{}), byID)
}

func (s *Service) hydrateBodies(ctx context.Context, cid string, records []record) ([]*messagepb.Item, error) {
	// No SQL locks are held while accessing the private object store. Materialize
	// mutable metadata from SQL only. Archived bytes supply immutable content.
	var result []*messagepb.Item
	var cachedKey string
	var cached segment
	for _, rec := range records {
		it := rec.item
		result = append(result, it)
		if it.Recalled {
			continue
		}
		if rec.key != "" {
			if rec.key != cachedKey {
				budget := 2 * time.Second
				if until, ok := ctx.Deadline(); ok {
					budget = min(budget, time.Until(until)/2)
				}
				fetch, stop := context.WithTimeout(ctx, budget)
				data, err := s.Objects.Get(fetch, rec.key)
				stop()
				cached = segment{}
				if err != nil || json.Unmarshal(data, &cached) != nil || cached.CID != cid {
					p.Count("archive_read_failure")
					return nil, p.ArchiveUnavailable
				}
				cachedKey = rec.key
			}
			rec.body = cached.Bodies[it.MessageId]
		}
		content := new(messagepb.Item)
		if len(rec.body) == 0 || proto.Unmarshal(rec.body, content) != nil {
			return nil, p.ArchiveUnavailable
		}
		it.Text = content.Text
		it.Activity = content.Activity
		it.MeetupId = content.MeetupId
		it.ThreadRootId = content.ThreadRootId
		it.Width, it.Height = content.Width, content.Height
		it.FileName, it.FileSize = content.FileName, content.FileSize
		it.MentionIds = content.MentionIds
		it.ReplyTo = content.ReplyTo
	}
	return result, nil
}

func (s *Service) ReadTargets(ctx context.Context, r *messagepb.Targets) (*messagepb.Visible, error) {
	if len(r.MessageIds) < 1 || len(r.MessageIds) > 200 {
		return nil, p.Invalid
	}
	records, err := s.Route(r.ConversationId).targets(ctx, r.ConversationId, r.MessageIds)
	if err != nil {
		return nil, err
	}
	items, err := s.hydrate(ctx, r.ConversationId, records)
	return &messagepb.Visible{Messages: items}, err
}

func (sh Shard) targets(ctx context.Context, cid string, ids []string) ([]record, error) {
	records, err := selectRecords(ctx, sh.On(sh.DB.WithContext(ctx), Message{}).Where(p.Fields{"cid": cid, "mid": ids}).Order(p.Asc("seq")))
	sh.observe("targets", err)
	return records, err
}

var snapshotRequired = status.Error(codes.FailedPrecondition, "SNAPSHOT_REQUIRED")

func (s *Service) ReadRange(ctx context.Context, r *messagestorepb.RangeRequest) (*messagepb.Timeline, error) {
	page := r.Page
	if page == nil || page.AfterSeq < 0 || page.BeforeSeq < 0 || page.ThroughSeq < 0 {
		return nil, p.Invalid
	}
	cid := page.ConversationId
	h, e := s.GetHeads(ctx, &messagestorepb.Conversations{ConversationIds: []string{cid}})
	if e != nil {
		return nil, e
	}
	head := h.Heads[0]
	through := page.ThroughSeq
	if through == 0 {
		through = head.Seq
	}
	if through > head.Seq || page.AfterSeq > through {
		return nil, p.Invalid
	}
	if !r.Backwards {
		if page.AfterSeq < head.MinAfterSeq {
			return nil, snapshotRequired
		}
		if through == page.AfterSeq {
			return &messagepb.Timeline{ThroughSeq: through, ScannedThrough: through, MembershipEpoch: page.MembershipEpoch}, nil
		}
	}
	// Normalize the shared storage query. Epochs, untrusted search text and
	// all personal fields stay outside of the hot-page cache.
	window := &messagepb.Page{ConversationId: cid, ThroughSeq: through, Limit: int32(p.Limit(page.Limit))}
	if r.Backwards {
		window.BeforeSeq = page.BeforeSeq
		// Search may restrict the SQL scan to the unindexed tail. Public
		// backward requests cannot supply this internal lower bound.
		if page.Query != "" {
			window.AfterSeq = page.AfterSeq
		}
		window.FromTime, window.ToTime = page.FromTime, page.ToTime
		if window.BeforeSeq == 0 || window.BeforeSeq > through+1 {
			window.BeforeSeq = through + 1
		}
	} else {
		window.AfterSeq = page.AfterSeq
	}
	request := &messagestorepb.RangeRequest{Page: window, Backwards: r.Backwards}
	var out *messagepb.Timeline
	if s.Cache != nil && page.Query == "" && page.FromTime == 0 && page.ToTime == 0 {
		out, e = s.hotWindow(ctx, request, head, h.ArchivedThrough[0])
	} else {
		out, e = s.readWindow(ctx, request)
	}
	if e != nil {
		return nil, e
	}
	out.MembershipEpoch = page.MembershipEpoch
	if err := s.reactions(ctx, cid, out.Messages); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Service) readWindow(ctx context.Context, r *messagestorepb.RangeRequest) (*messagepb.Timeline, error) {
	page := r.Page
	cid, through, limit := page.ConversationId, page.ThroughSeq, int(page.Limit)
	out := &messagepb.Timeline{ThroughSeq: through}
	sh := s.Route(cid)
	if r.Backwards {
		q := sh.On(sh.DB.WithContext(ctx), Message{}).Where(p.Fields{"cid": cid}).Where(p.Lt("seq", page.BeforeSeq))
		if page.AfterSeq > 0 {
			q = q.Where(p.Gt("seq", page.AfterSeq))
		}
		if page.FromTime > 0 {
			q = q.Where(p.Gte("created_at", page.FromTime))
		}
		if page.ToTime > 0 {
			q = q.Where(p.Lte("created_at", page.ToTime))
		}
		records, e := selectRecords(ctx, q.Order(p.Desc("seq")).Limit(limit+1))
		sh.observe("history", e)
		if e != nil {
			return nil, e
		}
		if len(records) > limit {
			records = records[:limit]
			out.HasMore = true
			out.NextBefore = records[limit-1].item.Seq
		}
		slices.Reverse(records)
		out.Messages, e = s.hydrateBodies(ctx, cid, records)
		return out, e
	}
	out.ScannedThrough = page.AfterSeq
	var rows []ConversationEvent
	e := sh.On(sh.DB.WithContext(ctx), ConversationEvent{}).Select("seq", "event_type", "mid").Where(p.Fields{"cid": cid}).
		Where(p.Gt("seq", page.AfterSeq)).Where(p.Lte("seq", through)).Order(p.Asc("seq")).Limit(limit).Find(&rows).Error
	sh.observe("timeline", e)
	if e != nil {
		return nil, e
	}
	var ids []string
	for _, row := range rows {
		v := &messagepb.EventRef{Seq: row.Seq, Kind: row.EventType, MessageId: row.MID}
		if v.Seq != out.ScannedThrough+1 {
			return nil, snapshotRequired
		}
		out.ScannedThrough = v.Seq
		out.Events = append(out.Events, v)
		ids = append(ids, v.MessageId)
	}
	// Concurrent compaction may have removed the first event after reading
	// the head. Never acknowledge a gap as a successful catch-up.
	if len(ids) == 0 {
		return nil, snapshotRequired
	}
	out.HasMore = out.ScannedThrough < through
	records, e := sh.targets(ctx, cid, ids)
	if e != nil {
		return nil, e
	}
	out.Messages, e = s.hydrateBodies(ctx, cid, records)
	return out, e
}

// ReadMetadata authorizes target-based operations without moving any body,
// quote or reaction data out of storage or hydrating archived objects.
func (s *Service) ReadMetadata(ctx context.Context, r *messagepb.Targets) (*messagepb.Visible, error) {
	if len(r.MessageIds) < 1 || len(r.MessageIds) > 100 {
		return nil, p.Invalid
	}
	var rows []Message
	sh := s.Route(r.ConversationId)
	err := sh.On(sh.DB.WithContext(ctx), Message{}).Select("mid", "seq", "sender", "recalled", "msg_type", "created_at").
		Where(p.Fields{"cid": r.ConversationId, "mid": r.MessageIds}).Order(p.Asc("seq")).Find(&rows).Error
	sh.observe("metadata", err)
	if err != nil {
		return nil, err
	}
	out := new(messagepb.Visible)
	for _, row := range rows {
		out.Messages = append(out.Messages, &messagepb.Item{MessageId: row.MID, Seq: row.Seq, SenderId: row.Sender, Recalled: row.Recalled, Type: row.MsgType, ServerTime: row.CreatedAt})
	}
	return out, nil
}
