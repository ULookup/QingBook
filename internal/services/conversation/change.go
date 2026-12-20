package conversation

import (
	"context"

	"golang.org/x/sync/singleflight"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	"qingbook/internal/cache"
	p "qingbook/internal/platform"
	"qingbook/internal/rpc/access"
	"qingbook/internal/rpc/history"
	commonpb "qingbook/internal/rpc/proto"
	conversationpb "qingbook/internal/services/conversation/proto"
	friendpb "qingbook/internal/services/friend/proto"
	grouppb "qingbook/internal/services/group/proto"
	messagestorepb "qingbook/internal/services/message-store/proto"
	messagepb "qingbook/internal/services/message/proto"
	receiptpb "qingbook/internal/services/receipt/proto"
)

type Service struct {
	conversationpb.UnimplementedConversationServer
	DB      *p.DB
	Cache   *cache.Store
	loads   singleflight.Group
	Friend  friendpb.FriendClient
	Group   grouppb.GroupClient
	Store   messagestorepb.MessageStoreClient
	Receipt receiptpb.ReceiptClient
}

func revision(q *gorm.DB, uid string) (int64, error) {
	var head UserHead
	err := q.Where(p.Fields{"uid": uid}).Limit(1).Find(&head).Error
	return head.Revision, err
}

func lockRevision(tx *gorm.DB, uid string) (int64, error) {
	if err := p.InsertOnce(tx, &UserHead{UID: uid}); err != nil {
		return 0, err
	}
	return revision(p.Lock(tx), uid)
}

func publish(ctx context.Context, tx *gorm.DB, uid string, c *conversationpb.Change) error {
	data, err := proto.Marshal(c)
	if err != nil {
		return err
	}
	if err = tx.Model(&UserHead{}).Where(p.Fields{"uid": uid}).Update("revision", c.Revision).Error; err != nil {
		return err
	}
	if err = tx.Create(&UserChange{UID: uid, Revision: c.Revision, Payload: data}).Error; err != nil {
		return err
	}
	return p.Emit(ctx, tx, p.Event{Kind: "user.changed", Key: uid, Version: c.Revision, Revision: c.Revision, Users: []string{uid}})
}

// Project treats relation and membership changes as invalidations. Client
// grants always come from their current owners, never from stale events.
func (s *Service) Project(ctx context.Context, e p.Event) error {
	if e.Kind == "thread.replied" {
		return s.projectReply(ctx, e)
	}
	if e.Kind == "conversation.changed" {
		return s.ProjectHeads(ctx, map[string]int64{e.CID: e.Seq})
	}
	switch e.Kind {
	case "receipt.changed", "contact.changed", "member.changed", "profile.changed":
	default:
		return nil
	}
	for _, uid := range e.Users {
		err := s.DB.Write(ctx, func(tx *gorm.DB) error {
			err := tx.Create(&ProcessedEvent{EventID: e.ID, UID: uid}).Error
			if p.Unique(err) {
				return nil
			}
			if err != nil {
				return err
			}
			rev, err := lockRevision(tx, uid)
			if err != nil {
				return err
			}
			// A late departure must never touch a subsequent membership.
			if e.Kind == "member.changed" && (e.Dissolved || e.Departed == uid && e.Epoch > 0) {
				key := p.Fields{"owner": uid, "cid": e.CID}
				if !e.Dissolved {
					key["epoch"] = e.Epoch
				}
				if err := expireLater(tx, key); err != nil {
					return err
				}
				if err := tx.Where(key).Delete(&Subscription{}).Error; err != nil {
					return err
				}
			}
			return publish(ctx, tx, uid, &conversationpb.Change{Kind: e.Kind, ConversationId: e.CID, Revision: rev + 1, MembershipEpoch: e.Epoch, Viewed: e.Ranges})
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) PullChanges(ctx context.Context, r *commonpb.Cursor) (*conversationpb.Changes, error) {
	if r.AfterRevision < 0 || r.Limit < 0 {
		return nil, p.Invalid
	}
	uid := p.UID(ctx)
	rev, err := revision(s.DB.WithContext(ctx), uid)
	if err != nil {
		return nil, err
	}
	if r.AfterRevision > rev {
		return nil, p.Invalid
	}
	var rows []UserChange
	err = s.DB.WithContext(ctx).Select("payload").Where(p.Fields{"uid": uid}).
		Where(p.Gt("revision", r.AfterRevision)).Where(p.Lte("revision", rev)).
		Order(p.Asc("revision")).Limit(p.Limit(r.Limit)).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	out := &conversationpb.Changes{Revision: rev}
	after := r.AfterRevision
	for _, row := range rows {
		v := new(conversationpb.Change)
		if err = proto.Unmarshal(row.Payload, v); err != nil {
			return nil, err
		}
		if v.Revision != after+1 {
			return nil, p.Unavailable
		}
		after = v.Revision
		out.Changes = append(out.Changes, v)
	}
	out.HasMore = after < rev
	return out, nil
}

func (s *Service) BatchHidden(ctx context.Context, r *messagepb.Targets) (*conversationpb.Hidden, error) {
	if len(r.MessageIds) == 0 || len(r.MessageIds) > 200 {
		return nil, p.Invalid
	}
	var ids []string
	err := s.DB.WithContext(ctx).Model(&HiddenMessage{}).Where(p.Fields{"uid": p.UID(ctx), "cid": r.ConversationId, "mid": r.MessageIds}).Pluck("mid", &ids).Error
	return &conversationpb.Hidden{MessageIds: ids}, err
}

func (s *Service) DeleteForMe(ctx context.Context, r *conversationpb.PersonalCommand) (*conversationpb.Change, error) {
	return s.change(ctx, r, "delete")
}

func (s *Service) SetConversation(ctx context.Context, r *conversationpb.PersonalCommand) (*conversationpb.Change, error) {
	return s.change(ctx, r, "settings")
}

func (s *Service) ClearBadge(ctx context.Context, r *conversationpb.PersonalCommand) (*conversationpb.Change, error) {
	return s.change(ctx, r, "clear")
}

func (s *Service) change(ctx context.Context, r *conversationpb.PersonalCommand, kind string) (*conversationpb.Change, error) {
	cid, uid, epoch := r.ConversationId, p.UID(ctx), r.MembershipEpoch
	if !p.ValidID(r.OperationId) {
		return nil, p.Invalid
	}
	if _, err := access.Check(ctx, s.Friend, s.Group, cid, epoch, "read"); err != nil {
		return nil, err
	}
	var hiddenSeq int64
	if kind == "delete" {
		if !p.ValidID(r.MessageId) {
			return nil, p.Invalid
		}
		targets := &messagepb.Targets{ConversationId: cid, MessageIds: []string{r.MessageId}}
		// Validate existence without returning content. A recalled placeholder can
		// also be hidden. The transaction below enforces per-account uniqueness.
		v, err := s.Store.ReadMetadata(ctx, targets)
		if err != nil {
			return nil, err
		}
		if len(v.GetMessages()) != 1 {
			return nil, p.Missing
		}
		// Sequence numbers are immutable for a committed message. Record
		// the verified sequence so overview reads never have to remap IDs.
		if v.Messages[0].GetMessageId() != r.MessageId || v.Messages[0].Seq < 1 {
			return nil, p.Unavailable
		}
		hiddenSeq = v.Messages[0].Seq
	}
	if kind == "clear" {
		h, e := history.Head(ctx, s.Store, cid)
		if e != nil {
			return nil, e
		}
		if r.ThroughSeq < 0 || r.ThroughSeq > h.Seq {
			return nil, p.Invalid
		}
	}
	c := &conversationpb.Change{Kind: kind, ConversationId: cid, MembershipEpoch: epoch}
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		rev, e := lockRevision(tx, uid)
		if e != nil {
			return e
		}
		return s.DB.Command(ctx, tx, kind, r.OperationId, r, c, func() error {
			c.Revision = rev + 1
			switch kind {
			case "delete":
				c.MessageId = r.MessageId
				if e := invalidateLater(tx, uid, cid, r.MessageId); e != nil {
					return e
				}
				e = tx.Create(&HiddenMessage{UID: uid, MID: r.MessageId, CID: cid, Seq: hiddenSeq, Revision: c.Revision}).Error
				if p.Unique(e) {
					var hidden HiddenMessage
					err := tx.Select("revision").Where(p.Fields{"uid": uid, "mid": r.MessageId}).Take(&hidden).Error
					c.Revision = hidden.Revision
					return err
				}
				if e != nil {
					return e
				}
			default:
				if err := p.InsertOnce(tx, &Setting{UID: uid, CID: cid, Epoch: epoch}); err != nil {
					return err
				}
				key := p.Fields{"uid": uid, "cid": cid, "epoch": epoch}
				q := tx.Model(&Setting{}).Where(key)
				if kind == "clear" {
					e = q.Where(p.Lt("cleared", r.ThroughSeq)).Update("cleared", r.ThroughSeq).Error
				} else {
					e = q.Updates(p.Fields{"pinned": r.Pinned, "muted": r.Muted, "hidden": r.Hidden}).Error
				}
				if e != nil {
					return e
				}
				var v Setting
				if err := tx.Where(key).Take(&v).Error; err != nil {
					return err
				}
				c.ThroughSeq, c.Pinned, c.Muted, c.Hidden = v.Cleared, v.Pinned, v.Muted, v.Hidden
			}
			return publish(ctx, tx, uid, c)
		})
	})
	return c, err
}
