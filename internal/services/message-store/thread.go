package messagestore

import (
	"context"
	"errors"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	pb "qingbook/internal/services/message/proto"
)

// A normal message roots its own discussion. A thread reply always points
// to the first message, even when its direct parent is a different reply.
func (sh Shard) rootFor(q *gorm.DB, cid, mid string) (string, error) {
	var r ThreadReply
	err := sh.On(q, ThreadReply{}).Where(p.Fields{"cid": cid, "mid": mid}).Take(&r).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return mid, nil
	}
	return r.Root, err
}

func (sh Shard) recordReply(tx *gorm.DB, r *pb.Send, row *Message) error {
	root, err := sh.rootFor(tx, row.CID, r.ReplyTo)
	if err != nil {
		return err
	}
	if root != r.ThreadRootId {
		return p.Invalid
	}
	return sh.On(tx, ThreadReply{}).Create(&ThreadReply{CID: row.CID, MID: row.MID, Root: root, Seq: row.Seq}).Error
}

// Conversation has already checked membership and visibility. Resolve
// the root from the index without returning message bodies or opening archives.
func (s *Service) CheckThreadRoot(ctx context.Context, r *pb.ThreadQuery) (*commonpb.Empty, error) {
	sh := s.Route(r.ConversationId)
	root, err := sh.rootFor(sh.DB.WithContext(ctx), r.ConversationId, r.AnchorMessageId)
	if err != nil {
		return nil, err
	}
	if root != r.AnchorMessageId {
		return nil, p.Invalid
	}
	return &commonpb.Empty{}, nil
}

func (s *Service) StoreListThread(ctx context.Context, r *pb.ThreadQuery) (*pb.ThreadPage, error) {
	sh := s.Route(r.ConversationId)
	q := sh.DB.WithContext(ctx)
	root, err := sh.rootFor(q, r.ConversationId, r.AnchorMessageId)
	if err != nil {
		return nil, err
	}
	scope := pageScope(p.UID(ctx), r.ConversationId, r.MembershipEpoch, root)
	after, binding, err := p.ParseCursor(r.Cursor)
	if err != nil || r.Limit < 0 || after > 0 && binding != scope {
		return nil, p.Invalid
	}
	limit := p.Limit(r.Limit)
	var rows []ThreadReply
	err = sh.On(q, ThreadReply{}).Where(p.Fields{"cid": r.ConversationId, "root": root}).Where(p.Gt("seq", after)).Order(p.Asc("seq")).Limit(limit + 1).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	out := new(pb.ThreadPage)
	if len(rows) > limit {
		rows = rows[:limit]
		out.Next = p.Cursor(rows[limit-1].Seq, scope)
	}
	ids := []string{root}
	for _, x := range rows {
		ids = append(ids, x.MID)
	}
	page, err := s.ReadTargets(ctx, &pb.Targets{ConversationId: r.ConversationId, MessageIds: ids})
	if err != nil {
		return nil, err
	}
	if len(page.Messages) != len(ids) || page.Messages[0].MessageId != root {
		return nil, p.Missing
	}
	out.Root, out.Replies = page.Messages[0], page.Messages[1:]
	return out, nil
}
