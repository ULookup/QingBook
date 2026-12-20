package conversation

import (
	"context"
	"errors"
	"strings"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	pb "qingbook/internal/services/conversation/proto"
	msg "qingbook/internal/services/message/proto"
)

type Subscription struct {
	Owner          string `gorm:"type:varchar(80);primaryKey"`
	CID            string `gorm:"column:cid;type:varchar(80);primaryKey;index:ix_subscription"`
	Epoch          int64  `gorm:"primaryKey;autoIncrement:false"`
	Root           string `gorm:"type:varchar(80);primaryKey;index:ix_subscription"`
	Mode           string `gorm:"type:varchar(16)"`
	Since, Version int64
}

type ThreadAlert struct {
	ItemID           string `gorm:"type:varchar(80);primaryKey"`
	Owner            string `gorm:"type:varchar(80);uniqueIndex:ux_thread_delivery"`
	MID              string `gorm:"column:mid;type:varchar(80);uniqueIndex:ux_thread_delivery"`
	CID, Root, Actor string `gorm:"type:varchar(80)"`
	Epoch, Version   int64
	State            string `gorm:"type:varchar(16);index:ix_alert_state"`
}

func (s *Service) threadPreference(ctx context.Context, r *pb.ThreadSetting, write bool) (*pb.ThreadPreference, error) {
	if !strings.HasPrefix(r.ConversationId, "g-") {
		return nil, p.Invalid
	}
	if _, err := s.visibleSource(ctx, r.ConversationId, r.MembershipEpoch, r.RootMid); err != nil {
		return nil, err
	}
	if _, err := s.Store.CheckThreadRoot(ctx, &msg.ThreadQuery{ConversationId: r.ConversationId, AnchorMessageId: r.RootMid}); err != nil {
		return nil, err
	}
	uid := p.UID(ctx)
	key := p.Fields{"owner": uid, "cid": r.ConversationId, "epoch": r.MembershipEpoch, "root": r.RootMid}
	if write {
		if r.Mode != "default" && r.Mode != "subscribed" && r.Mode != "muted" {
			return nil, p.Invalid
		}
		err := s.DB.Write(ctx, func(tx *gorm.DB) error {
			rev, e := lockRevision(tx, uid)
			if e != nil {
				return e
			}
			return s.DB.Command(ctx, tx, "thread_pref", r.OperationId, r, &commonpb.Empty{}, func() error {
				var old Subscription
				if e := p.Lock(tx).Where(key).Limit(1).Find(&old).Error; e != nil {
					return e
				}
				if old.Version != r.ExpectedVersion {
					return p.Conflict
				}
				sub := Subscription{Owner: uid, CID: r.ConversationId, Root: r.RootMid, Epoch: r.MembershipEpoch, Mode: r.Mode, Version: old.Version + 1, Since: p.Now()}
				if e := tx.Save(&sub).Error; e != nil {
					return e
				}
				return publish(ctx, tx, uid, &pb.Change{Revision: rev + 1, ConversationId: sub.CID, Kind: "thread.preference_changed", MembershipEpoch: sub.Epoch})
			})
		})
		if err != nil {
			return nil, err
		}
	}
	var x Subscription
	if err := s.DB.WithContext(ctx).Where(key).Limit(1).Find(&x).Error; err != nil {
		return nil, err
	}
	if x.Mode == "" {
		x.Mode = "default"
	}
	return &pb.ThreadPreference{Mode: x.Mode, Version: x.Version}, nil
}

func (s *Service) SetThreadPreference(ctx context.Context, r *pb.ThreadSetting) (*pb.ThreadPreference, error) {
	return s.threadPreference(ctx, r, true)
}

func (s *Service) GetThreadPreference(ctx context.Context, r *pb.ThreadSetting) (*pb.ThreadPreference, error) {
	return s.threadPreference(ctx, r, false)
}

// Projection is database-only. Authorization and delivery run on Conversation,
// outside the shared Kafka consumer so one slow group cannot stall the topic.
func (s *Service) projectReply(ctx context.Context, e p.Event) error {
	if e.Reference == "" || e.Key == "" || e.Actor == "" {
		return p.Invalid
	}
	return s.DB.Write(ctx, func(tx *gorm.DB) error {
		var subs []Subscription
		if err := tx.Where(p.Fields{"cid": e.CID, "root": e.Key, "mode": "subscribed"}).Where(p.Lte("since", e.Time)).Where(p.Ne("owner", e.Actor)).Order(p.Desc("epoch")).Find(&subs).Error; err != nil {
			return err
		}
		if len(subs) == 0 {
			return nil
		}
		batch := make([]ThreadAlert, 0, len(subs))
		seen := map[string]bool{}
		for _, v := range subs {
			if seen[v.Owner] {
				continue
			}
			seen[v.Owner] = true
			batch = append(batch, ThreadAlert{ItemID: p.ID("alert"), Owner: v.Owner, MID: e.Reference, Actor: e.Actor, CID: e.CID, Root: e.Key, Epoch: v.Epoch, Version: v.Version, State: "queued"})
		}
		for len(batch) > 0 {
			n := min(len(batch), 100)
			if err := p.InsertOnce(tx, batch[:n]); err != nil {
				return err
			}
			batch = batch[n:]
		}
		return nil
	})
}

func (s *Service) alertAccess(ctx context.Context, x ThreadAlert) error {
	key := p.Fields{"owner": x.Owner, "cid": x.CID, "epoch": x.Epoch, "root": x.Root, "version": x.Version, "mode": "subscribed"}
	var n int64
	db := s.DB.WithContext(ctx)
	if err := db.Model(&Subscription{}).Where(key).Count(&n).Error; err != nil {
		return err
	}
	if n == 0 {
		return p.Missing
	}
	if err := db.Model(&Setting{}).Where(p.Fields{"uid": x.Owner, "cid": x.CID, "epoch": x.Epoch, "muted": true}).Count(&n).Error; err != nil {
		return err
	}
	if n > 0 {
		return p.Missing
	}
	rel, err := s.Friend.BatchRelations(ctx, &commonpb.IDs{UserIds: []string{x.Actor}})
	if err != nil {
		return err
	}
	if len(rel.Restricted) != 0 {
		return p.Missing
	}
	if _, err = s.visibleSource(ctx, x.CID, x.Epoch, x.Root); err != nil {
		return err
	}
	_, err = s.visibleSource(ctx, x.CID, x.Epoch, x.MID)
	return err
}

func (s *Service) sendThreadAlerts(ctx context.Context) error {
	var rows []ThreadAlert
	if err := s.DB.WithContext(ctx).Where(p.Fields{"state": "queued"}).Limit(100).Find(&rows).Error; err != nil {
		return err
	}
	var failed error
	for _, x := range rows {
		task := p.WithIdentity(ctx, p.Identity{UID: x.Owner, Trace: p.Random(16)})
		status := "sent"
		if err := s.alertAccess(task, x); err != nil {
			if !deniedSource(err) {
				failed = err
				continue
			}
			status = "suppressed"
		}
		err := s.DB.Write(task, func(tx *gorm.DB) error {
			res := tx.Model(&ThreadAlert{}).Where(p.Fields{"item_id": x.ItemID, "state": "queued"}).Update("state", status)
			if res.Error != nil || res.RowsAffected != 1 || status != "sent" {
				return res.Error
			}
			return p.Emit(task, tx, p.Event{Kind: "notification.requested", Notice: "thread_reply", Reference: x.ItemID, Users: []string{x.Owner}, Key: x.ItemID, Version: x.Version})
		})
		if err != nil {
			failed = err
		}
	}
	return failed
}

func (s *Service) CheckReminderLinks(ctx context.Context, r *pb.ReminderRefs) (*pb.ReminderLinks, error) {
	if len(r.Items) > 100 {
		return nil, p.Invalid
	}
	out := new(pb.ReminderLinks)
	for _, ref := range r.Items {
		if ref == nil || !p.ValidID(ref.ItemId) {
			return nil, p.Invalid
		}
		link := &pb.ReminderLink{NotificationId: ref.NotificationId}
		if strings.HasPrefix(ref.ItemId, "alert-") {
			var x ThreadAlert
			err := s.DB.WithContext(ctx).Where(p.Fields{"item_id": ref.ItemId, "owner": p.UID(ctx), "state": "sent", "version": ref.Version}).Take(&x).Error
			if errors.Is(err, gorm.ErrRecordNotFound) {
				continue
			}
			if err != nil {
				return nil, err
			}
			if err = s.alertAccess(ctx, x); deniedSource(err) {
				continue
			} else if err != nil {
				return nil, err
			}
			link.ConversationId, link.MembershipEpoch, link.MessageId = x.CID, x.Epoch, x.MID
		} else {
			x, err := s.LocateLaterItem(ctx, &pb.LaterID{ItemId: ref.ItemId})
			if deniedSource(err) {
				continue
			}
			if err != nil {
				return nil, err
			}
			if x.Version != ref.Version || x.State != "pending" {
				continue
			}
			link.ItemId, link.ConversationId, link.MembershipEpoch, link.MessageId = x.ItemId, x.ConversationId, x.MembershipEpoch, x.MessageId
		}
		out.Links = append(out.Links, link)
	}
	return out, nil
}
