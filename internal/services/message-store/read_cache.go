package messagestore

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	"qingbook/internal/cache"
	p "qingbook/internal/platform"
	storepb "qingbook/internal/services/message-store/proto"
	messagepb "qingbook/internal/services/message/proto"
)

// A fixed through_seq does not freeze the contents of older messages. Even
// for an old page, read the live head first and include its current sequence
// (recalls and reactions), compaction cursor and archive generation in the key.
func (s *Service) hotWindow(ctx context.Context, req *storepb.RangeRequest, head *storepb.Head, archived int64) (*messagepb.Timeline, error) {
	key := fmt.Sprintf("qs:timeline:v1:%s:%d:%d:%d", p.Digest(req), head.Seq, head.MinAfterSeq, archived)
	flight := s.reads.DoChan(key, func() (any, error) {
		load, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if data := cache.Get(load, s.Cache, key); len(data) > 0 {
			page := new(messagepb.Timeline)
			if proto.Unmarshal(data, page) == nil && page.ThroughSeq == req.Page.ThroughSeq {
				p.Count("timeline_cache_hit")
				return page, nil
			}
		}
		page, err := s.readWindow(load, req)
		if err != nil {
			return nil, err
		}
		hot := len(page.Messages) > 0
		for _, it := range page.Messages {
			// Never put a sender's idempotency key in shared storage.
			it.ClientMsgId = ""
			// Re-read cold objects on each request to preserve archive failures.
			if it.Seq <= archived || it.StateSeq > head.Seq {
				hot = false
			}
		}
		if hot {
			if data, err := proto.Marshal(page); err == nil {
				cache.Set(load, s.Cache, key, data, time.Minute)
			}
		}
		return page, nil
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-flight:
		if res.Err != nil {
			return nil, res.Err
		}
		page := res.Val.(*messagepb.Timeline)
		if res.Shared {
			p.Count("timeline_shared_read")
			page = proto.CloneOf(page)
		}
		// Each caller now owns a distinct response. Membership, reactions,
		// hidden messages and reply/mention visibility are applied per viewer.
		if err := s.Route(head.ConversationId).senderKeys(ctx, head.ConversationId, page.Messages); err != nil {
			return nil, err
		}
		return page, nil
	}
}

func (sh Shard) senderKeys(ctx context.Context, cid string, items []*messagepb.Item) error {
	uid := p.UID(ctx)
	own := map[string]*messagepb.Item{}
	var ids []string
	for _, it := range items {
		if it.SenderId == uid {
			own[it.MessageId] = it
			ids = append(ids, it.MessageId)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	var rows []Message
	err := sh.On(sh.DB.WithContext(ctx), Message{}).Select("mid", "client_id").
		Where(p.Fields{"cid": cid, "mid": ids, "sender": uid}).Find(&rows).Error
	if err != nil {
		return err
	}
	if len(rows) != len(ids) {
		return p.Unavailable
	}
	for _, row := range rows {
		own[row.MID].ClientMsgId = row.ClientID
	}
	return nil
}
