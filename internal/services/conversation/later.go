package conversation

import (
	"context"
	"errors"
	"slices"
	"strings"

	"gorm.io/gen/field"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	"qingbook/internal/rpc/access"
	pb "qingbook/internal/services/conversation/proto"
	msg "qingbook/internal/services/message/proto"
)

type Later struct {
	ItemID       string `gorm:"type:varchar(80);primaryKey"`
	Owner        string `gorm:"type:varchar(80);uniqueIndex:ux_saved_source;index:ix_later_list"`
	CID          string `gorm:"column:cid;type:varchar(80);uniqueIndex:ux_saved_source"`
	Epoch        int64  `gorm:"uniqueIndex:ux_saved_source"`
	MID          string `gorm:"column:mid;type:varchar(80);uniqueIndex:ux_saved_source"`
	Seq, Version int64
	State        string `gorm:"type:varchar(16)"`
	Notified     bool   `gorm:"index:ix_later_list"`
	SavedAt      int64  `gorm:"index:ix_later_list"`
	DueAt        int64  `gorm:"index:ix_later_due"`
}

func invalidateLater(tx *gorm.DB, uid, cid, mid string) error {
	return expireLater(tx, p.Fields{"owner": uid, "cid": cid, "mid": mid})
}

func expireLater(tx *gorm.DB, key p.Fields) error {
	return tx.Model(&Later{}).Where(key).Where(p.Eq("state", []string{"pending", "done"})).Updates(p.Fields{
		"state": "unavailable", "due_at": 0, "notified": false, "version": field.NewInt64("", "version").Add(1),
	}).Error
}

func (s *Service) visibleSource(ctx context.Context, cid string, epoch int64, mid string) (*msg.Item, error) {
	if !p.ValidID(mid) {
		return nil, p.Invalid
	}
	items, err := s.visibleSources(ctx, cid, epoch, []string{mid})
	if err != nil {
		return nil, err
	}
	if items[mid] == nil {
		return nil, p.Missing
	}
	return items[mid], nil
}

// visibleSources reads metadata only. Read counts and download cursors
// belong to the timeline and must not advance on a private list refresh.
func (s *Service) visibleSources(ctx context.Context, cid string, epoch int64, ids []string) (map[string]*msg.Item, error) {
	if _, err := access.Check(ctx, s.Friend, s.Group, cid, epoch, "read"); err != nil {
		return nil, err
	}
	targets := &msg.Targets{ConversationId: cid, MessageIds: ids, MembershipEpoch: epoch}
	hidden, err := s.BatchHidden(ctx, targets)
	if err != nil {
		return nil, err
	}
	v, err := s.Store.ReadMetadata(ctx, targets)
	if err != nil {
		return nil, err
	}
	found := make(map[string]*msg.Item, len(v.Messages))
	for _, item := range v.Messages {
		if !item.Recalled && !slices.Contains(hidden.MessageIds, item.MessageId) {
			found[item.MessageId] = item
		}
	}
	return found, nil
}

func deniedSource(err error) bool {
	switch p.Code(err) {
	case "NOT_MEMBER", "EPOCH_STALE", "NOT_FOUND", "CONTACT_RESTRICTED", "FORBIDDEN":
		return true
	}
	return false
}

func (s *Service) laterView(ctx context.Context, x Later) (*pb.LaterItem, error) {
	if x.State == "removed" || x.State == "unavailable" {
		return laterItem(x, false), nil
	}
	_, err := s.visibleSource(ctx, x.CID, x.Epoch, x.MID)
	if err != nil && !deniedSource(err) {
		return nil, err
	}
	return laterItem(x, err == nil), nil
}

func laterItem(x Later, visible bool) *pb.LaterItem {
	v := &pb.LaterItem{ItemId: x.ItemID, Version: x.Version, State: x.State}
	if !visible {
		if x.State != "removed" {
			v.State = "unavailable"
		}
		return v
	}
	v.ConversationId, v.MembershipEpoch, v.MessageId, v.Seq, v.RemindAt, v.SavedAt = x.CID, x.Epoch, x.MID, x.Seq, x.DueAt, x.SavedAt
	return v
}

func (s *Service) LocateLaterItem(ctx context.Context, r *pb.LaterID) (*pb.LaterItem, error) {
	if !p.ValidID(r.ItemId) {
		return nil, p.Invalid
	}
	var x Later
	err := s.DB.WithContext(ctx).Where(p.Fields{"owner": p.UID(ctx), "item_id": r.ItemId}).Take(&x).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, p.Missing
	}
	if err != nil {
		return nil, err
	}
	return s.laterView(ctx, x)
}

func (s *Service) SaveForLater(ctx context.Context, r *pb.LaterWrite) (*pb.LaterItem, error) {
	item, err := s.visibleSource(ctx, r.ConversationId, r.MembershipEpoch, r.MessageId)
	if err != nil {
		return nil, err
	}
	switch item.Type {
	case "text", "emoji", "image", "pdf":
	default:
		return nil, p.Invalid
	}
	uid := p.UID(ctx)
	ref := new(pb.LaterID)
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		rev, e := lockRevision(tx, uid)
		if e != nil {
			return e
		}
		return s.DB.Command(ctx, tx, "save_later", r.OperationId, r, ref, func() error {
			if r.RemindAt != 0 && r.RemindAt <= p.Now() {
				return p.Invalid
			}
			var hidden int64
			if e := tx.Model(&HiddenMessage{}).Where(p.Fields{"uid": uid, "mid": item.MessageId}).Count(&hidden).Error; e != nil {
				return e
			}
			if hidden > 0 {
				return p.Missing
			}
			row := Later{Owner: uid, MID: item.MessageId, CID: r.ConversationId, Epoch: r.MembershipEpoch}
			if e := tx.Where(p.Fields{"owner": uid, "mid": row.MID, "cid": row.CID, "epoch": row.Epoch}).Limit(1).Find(&row).Error; e != nil {
				return e
			}
			ref.ItemId = row.ItemID
			if row.Version > 0 && row.State != "removed" {
				return nil
			}
			if row.Version == 0 {
				row.ItemID = p.ID("later")
				ref.ItemId = row.ItemID
			}
			row.Notified = false
			row.SavedAt, row.DueAt, row.Version, row.Seq, row.State = p.Now(), r.RemindAt, row.Version+1, item.Seq, "pending"
			if e := tx.Save(&row).Error; e != nil {
				return e
			}
			return publish(ctx, tx, uid, &pb.Change{Revision: rev + 1, Kind: "later.changed"})
		})
	})
	if err != nil {
		return nil, err
	}
	return s.LocateLaterItem(ctx, ref)
}

func (s *Service) SetLaterItem(ctx context.Context, r *pb.LaterChange) (*pb.LaterItem, error) {
	ref := &pb.LaterID{ItemId: r.ItemId}
	v, err := s.LocateLaterItem(ctx, ref)
	if err != nil {
		return nil, err
	}
	if v.State == "unavailable" && r.Action != "remove" {
		return nil, p.Missing
	}
	if r.ExpectedVersion < 1 || r.Action != "remind" && r.RemindAt != 0 {
		return nil, p.Invalid
	}
	uid := p.UID(ctx)
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		rev, e := lockRevision(tx, uid)
		if e != nil {
			return e
		}
		return s.DB.Command(ctx, tx, "edit_later", r.OperationId, r, ref, func() error {
			var x Later
			if e := p.Lock(tx).Where(p.Fields{"owner": uid, "item_id": r.ItemId}).Take(&x).Error; e != nil {
				return e
			}
			if x.Version != r.ExpectedVersion || x.State == "removed" {
				return p.Conflict
			}
			switch r.Action {
			case "complete":
				x.State = "done"
			case "reopen":
				x.State = "pending"
			case "remove":
				x.State = "removed"
			case "remind":
				if x.State != "pending" || r.RemindAt != 0 && r.RemindAt <= p.Now() {
					return p.Invalid
				}
			default:
				return p.Invalid
			}
			x.Version++
			x.Notified = false
			x.DueAt = r.RemindAt
			if e := tx.Save(&x).Error; e != nil {
				return e
			}
			return publish(ctx, tx, uid, &pb.Change{Revision: rev + 1, Kind: "later.changed"})
		})
	})
	if err != nil {
		return nil, err
	}
	return s.LocateLaterItem(ctx, ref)
}

func (s *Service) ListLaterItems(ctx context.Context, r *pb.LaterQuery) (*pb.LaterItems, error) {
	// Fix the cursor to its user, filter and notification bucket.
	scope := p.CommandKey(p.UID(ctx), "later_list", r.State) + "."
	var notified bool
	raw := ""
	if r.Cursor != "" {
		part, position, ok := strings.Cut(strings.TrimPrefix(r.Cursor, scope), ".")
		if !strings.HasPrefix(r.Cursor, scope) || !ok || position == "" || (part != "due" && part != "other") {
			return nil, p.Invalid
		}
		notified = part == "due"
		raw = position
	}
	at, id, err := p.ParseCursor(raw)
	if err != nil || r.Limit < 0 {
		return nil, p.Invalid
	}
	q := s.DB.WithContext(ctx).Where(p.Fields{"owner": p.UID(ctx)})
	switch r.State {
	case "":
		q = q.Where(p.Ne("state", "removed"))
	case "pending":
		q = q.Where(p.Fields{"state": []string{"pending", "unavailable"}})
	case "done":
		q = q.Where(p.Fields{"state": "done"})
	default:
		return nil, p.Invalid
	}
	if at > 0 {
		before := p.Before("saved_at", at, "item_id", id)
		if notified {
			q = q.Where(clause.Or(p.Eq("notified", false), before))
		} else {
			q = q.Where(p.Eq("notified", false)).Where(before)
		}
	}
	var rows []Later
	limit := p.Limit(r.Limit)
	if err = q.Order(p.Desc("notified")).Order(p.Desc("saved_at")).Order(p.Desc("item_id")).Limit(limit + 1).Find(&rows).Error; err != nil {
		return nil, err
	}
	out := new(pb.LaterItems)
	if len(rows) > limit {
		bucket := "other."
		if rows[limit-1].Notified {
			bucket = "due."
		}
		out.Next = scope + bucket + p.Cursor(rows[limit-1].SavedAt, rows[limit-1].ItemID)
		rows = rows[:limit]
	}
	type grant struct {
		cid   string
		epoch int64
	}
	groups := make(map[grant][]string)
	for _, x := range rows {
		if x.State != "unavailable" {
			key := grant{x.CID, x.Epoch}
			groups[key] = append(groups[key], x.MID)
		}
	}
	visible := make(map[grant]map[string]*msg.Item)
	for key, ids := range groups {
		allowed, err := s.visibleSources(ctx, key.cid, key.epoch, ids)
		if err != nil && !deniedSource(err) {
			return nil, err
		}
		visible[key] = allowed
	}
	for _, x := range rows {
		out.Items = append(out.Items, laterItem(x, x.State != "unavailable" && visible[grant{x.CID, x.Epoch}][x.MID] != nil))
	}
	return out, nil
}

func (s *Service) RunLaterReminders(ctx context.Context, now int64) error {
	var rows []Later
	if err := s.DB.WithContext(ctx).Where(p.Gt("due_at", 0)).Where(p.Lte("due_at", now)).Order(p.Asc("due_at")).Limit(100).Find(&rows).Error; err != nil {
		return err
	}
	var failed error
	for _, x := range rows {
		task := p.WithIdentity(ctx, p.Identity{UID: x.Owner, Trace: p.Random(16)})
		v, err := s.laterView(task, x)
		if err != nil {
			failed = err
			continue
		}
		err = s.DB.Write(task, func(tx *gorm.DB) error {
			rev, err := lockRevision(tx, x.Owner)
			if err != nil {
				return err
			}
			res := tx.Model(&Later{}).Where(p.Fields{"item_id": x.ItemID, "version": x.Version, "state": "pending", "due_at": x.DueAt}).Updates(p.Fields{"due_at": 0, "notified": v.State == "pending", "state": v.State})
			if res.Error != nil || res.RowsAffected == 0 {
				return res.Error
			}
			if err := publish(task, tx, x.Owner, &pb.Change{Revision: rev + 1, Kind: "later.changed"}); err != nil || v.State == "unavailable" {
				return err
			}
			return p.Emit(task, tx, p.Event{Kind: "notification.requested", Notice: "later_reminder", Users: []string{x.Owner}, Reference: x.ItemID, Key: x.ItemID, Version: x.Version})
		})
		if err != nil {
			failed = err
		}
	}
	return errors.Join(failed, s.sendThreadAlerts(ctx))
}
