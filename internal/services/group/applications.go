package group

import (
	"context"
	"errors"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"
	"gorm.io/gen/field"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	pb "qingbook/internal/services/group/proto"
)

// A retry of an accepted application can read its current status even
// when the original QR code or preview has expired. The journal only holds
// the applicant's opaque request ID, never a group ID or public credentials.
func (s *Service) ApplyFromEntry(ctx context.Context, r *pb.EntryApply) (*pb.EntryRequest, error) {
	if !p.ValidID(r.OperationId) || !p.ValidID(r.EntryRef) || r.SourceVersion < 1 || !r.AcknowledgeHistory {
		return nil, p.Invalid
	}
	uid := p.UID(ctx)
	result := new(pb.EntryRequestID)
	db := s.DB.WithContext(ctx)
	var receipt p.CommandResult
	if err := db.Where(p.Fields{"cmd_key": p.CommandKey(uid, "entry_apply", r.OperationId)}).Limit(1).Find(&receipt).Error; err != nil {
		return nil, err
	}
	if receipt.Result != nil {
		if receipt.Digest != p.Digest(r) {
			return nil, p.Duplicate
		}
		if err := proto.Unmarshal(receipt.Result, result); err != nil {
			return nil, p.Unavailable
		}
		return s.GetEntryRequest(ctx, result)
	}
	var grant EntryGrant
	if err := db.Where(p.Fields{"digest": p.Hash([]byte(r.EntryRef)), "uid": uid, "version": r.SourceVersion}).Limit(1).Find(&grant).Error; err != nil {
		return nil, err
	}
	if grant.Expiry <= p.Now() {
		return nil, p.Missing
	}
	src, err := s.checkSource(ctx, grant.Kind, grant.Source, uid, "")
	if err != nil {
		return nil, err
	}
	if src.Version != r.SourceVersion {
		return nil, p.Missing
	}
	if err = s.refreshPending(ctx, src.CID, uid); err != nil {
		return nil, err
	}
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "entry_apply", r.OperationId, r, result, func() error {
			g, err := activeGroup(p.Lock(tx), src.CID)
			if err != nil {
				return err
			}
			if err = src.current(tx); err != nil {
				return err
			}
			// Remember the first result even if two devices use different
			// operation IDs. A replay cannot undo a later withdrawal.
			var fresh EntryGrant
			if err = p.Lock(tx).Where(p.Fields{"digest": grant.Digest, "uid": uid}).Limit(1).Find(&fresh).Error; err != nil {
				return err
			}
			now := p.Now()
			if now >= fresh.Expiry {
				return p.Missing
			}
			if fresh.Applied != "" {
				result.JoinRequestId = fresh.Applied
				return nil
			}
			m, err := member(tx, g.CID, uid)
			if err != nil {
				return err
			}
			legacy, err := request(tx, g.CID, uid)
			if err != nil {
				return err
			}
			if m != nil || legacy != "" {
				return p.Conflict
			}
			var pending EntryApplication
			if err = tx.Where(p.Fields{"cid": g.CID, "uid": uid, "application_status": "pending"}).Where(p.Gt("expiry", now)).Limit(1).Find(&pending).Error; err != nil {
				return err
			}
			if pending.ID != "" {
				result.JoinRequestId = pending.ID
				return tx.Model(&fresh).Update("application_id", pending.ID).Error
			}
			if int(g.MemberCount) >= s.MaxMembers {
				return full
			}
			if err = p.TakeQuota(tx, "entry_apply:"+uid, time.Minute, 15); err != nil {
				return err
			}
			if err = p.TakeQuota(tx, "entry_apply_group:"+g.CID, time.Minute, 300); err != nil {
				return err
			}
			if err = p.TakeQuota(tx, "entry_submit:"+src.ID, time.Minute, 180); err != nil {
				return err
			}
			result.JoinRequestId = p.ID("jr")
			app := EntryApplication{ID: result.JoinRequestId, CID: g.CID, UID: uid, Source: src.ID, Kind: src.Kind, Version: src.Version, Activity: src.Activity, Created: now, Status: "pending", Expiry: src.Expiry}
			if err = tx.Create(&app).Error; err != nil {
				return err
			}
			if src.Kind == "link" {
				if err = tx.Model(&JoinLink{}).Where(p.Fields{"cid": g.CID, "link_id": src.ID}).Update("requests", field.NewInt32("", "requests").Add(1)).Error; err != nil {
					return err
				}
			}
			if err = tx.Model(&fresh).Update("application_id", result.JoinRequestId).Error; err != nil {
				return err
			}
			if err = applicationHint(ctx, tx, app); err != nil {
				return err
			}
			return advanceGroup(ctx, tx, g, "entry_apply", uid)
		})
	})
	if err != nil {
		return nil, err
	}
	return s.GetEntryRequest(ctx, result)
}

func applicationHint(ctx context.Context, tx *gorm.DB, row EntryApplication) error {
	return p.Emit(ctx, tx, p.Event{Kind: "entry.changed", Key: row.ID, Users: []string{row.UID}})
}

func application(tx *gorm.DB, id, uid string) (EntryApplication, error) {
	var row EntryApplication
	err := tx.Where(p.Fields{"application_id": id, "uid": uid}).Limit(1).Find(&row).Error
	if err == nil && row.ID == "" {
		err = p.Missing
	}
	return row, err
}

// Never authorize an approval based on the cached application alone.
func (s *Service) reviewSource(ctx context.Context, r *pb.MemberChange) (*entrySource, error) {
	if r.JoinRequestId == "" || r.Action != "approve" {
		return nil, nil
	}
	db := s.DB.WithContext(ctx)
	if _, err := requireMember(db, r.ConversationId, p.UID(ctx), r.MembershipEpoch, true); err != nil {
		return nil, err
	}
	row, err := application(db, r.JoinRequestId, r.UserId)
	if err != nil {
		return nil, err
	}
	if row.CID != r.ConversationId {
		return nil, p.Missing
	}
	if row.Status != "pending" || row.Expiry <= p.Now() {
		return nil, nil
	} // allow original operation replay only
	src, err := s.checkSource(ctx, row.Kind, row.Source, row.UID, p.UID(ctx))
	if errors.Is(err, p.Missing) {
		return nil, p.Conflict
	}
	return src, err
}

func decideEntry(ctx context.Context, tx *gorm.DB, r *pb.MemberChange, src *entrySource, epoch int64) error {
	row, err := application(tx, r.JoinRequestId, r.UserId)
	if err != nil {
		return err
	}
	if row.CID != r.ConversationId {
		return p.Missing
	}
	if row.Status != "pending" || row.Expiry <= p.Now() {
		return p.Conflict
	}
	changes := p.Fields{"application_status": "rejected"}
	if r.Action == "approve" {
		if src == nil || src.CID != row.CID || src.ID != row.Source || src.Kind != row.Kind || src.Version != row.Version {
			return p.Conflict
		}
		if err = src.current(tx); err != nil {
			return err
		}
		changes = p.Fields{"application_status": "approved", "approved_epoch": epoch}
	}
	return finishApplication(ctx, tx, row, changes)
}

func finishApplication(ctx context.Context, tx *gorm.DB, row EntryApplication, changes p.Fields) error {
	// A remote closure can invalidate pending applications independently of
	// the group lock. In that case roll back the entire approval or withdrawal.
	res := tx.Model(&row).Where(p.Fields{"application_status": "pending"}).Updates(changes)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected != 1 {
		return p.Conflict
	}
	return applicationHint(ctx, tx, row)
}

func (s *Service) WithdrawEntryRequest(ctx context.Context, r *pb.EntryWithdraw) (*pb.EntryRequest, error) {
	if !p.ValidID(r.JoinRequestId) {
		return nil, p.Invalid
	}
	uid := p.UID(ctx)
	snapshot, err := application(s.DB.WithContext(ctx), r.JoinRequestId, uid)
	if err != nil {
		return nil, err
	}
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "entry_withdraw", r.OperationId, r, &commonpb.Empty{}, func() error {
			g, err := activeGroup(p.Lock(tx), snapshot.CID)
			if err != nil {
				return err
			}
			row, err := application(tx, r.JoinRequestId, uid)
			if err != nil {
				return err
			}
			if row.Status != "pending" || row.Expiry <= p.Now() {
				return p.Conflict
			}
			if err = finishApplication(ctx, tx, row, p.Fields{"application_status": "withdrawn"}); err != nil {
				return err
			}
			return advanceGroup(ctx, tx, g, "entry_withdraw", uid)
		})
	})
	if err != nil {
		return nil, err
	}
	return s.GetEntryRequest(ctx, &pb.EntryRequestID{JoinRequestId: r.JoinRequestId})
}

// Revocation and role changes invalidate local entries in their transactions.
// Reconcile remote closures lazily before status reads and new applications.
// A dependency outage must never be mistaken for a permanent revocation.
func (s *Service) refreshPending(ctx context.Context, cid, uid string) error {
	var pending EntryApplication
	err := s.DB.WithContext(ctx).Where(p.Fields{"cid": cid, "uid": uid, "application_status": "pending", "kind": "recruitment"}).Where(p.Gt("expiry", p.Now())).Limit(1).Find(&pending).Error
	if err != nil || pending.ID == "" {
		return err
	}
	return s.refreshApplication(ctx, &pending)
}

func (s *Service) refreshApplication(ctx context.Context, row *EntryApplication) error {
	if row.Status != "pending" {
		return nil
	}
	if row.Expiry <= p.Now() {
		row.Status = "expired"
		return nil
	}
	if row.Kind != "recruitment" {
		return nil
	}
	src, err := s.checkSource(ctx, row.Kind, row.Source, row.UID, "")
	if err == nil && src.Version == row.Version {
		return nil
	}
	if err != nil && !errors.Is(err, p.Missing) {
		return err
	}
	return s.DB.Write(ctx, func(tx *gorm.DB) error {
		res := tx.Model(&EntryApplication{}).Where(p.Fields{"application_id": row.ID, "application_status": "pending"}).Update("application_status", "invalid")
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			current, err := application(tx, row.ID, row.UID)
			*row = current
			return err
		}
		row.Status = "invalid"
		return applicationHint(ctx, tx, *row)
	})
}

func (s *Service) requestView(ctx context.Context, row EntryApplication, manager bool) (*pb.EntryRequest, error) {
	if err := s.refreshApplication(ctx, &row); err != nil {
		return nil, err
	}
	out := &pb.EntryRequest{JoinRequestId: row.ID, MyState: row.Status, SourceType: row.Kind, CreatedAt: row.Created, ExpiresAt: row.Expiry}
	if manager {
		out.ApplicantId, out.SourceId = row.UID, row.Source
	} else if row.Status == "approved" {
		m, err := member(s.DB.WithContext(ctx), row.CID, row.UID)
		if err != nil {
			return nil, err
		}
		if m != nil && m.MembershipEpoch == row.Epoch {
			out.ConversationId, out.ActivityId = row.CID, row.Activity
		}
	}
	return out, nil
}

func (s *Service) GetEntryRequest(ctx context.Context, r *pb.EntryRequestID) (*pb.EntryRequest, error) {
	if !p.ValidID(r.JoinRequestId) {
		return nil, p.Invalid
	}
	row, err := application(s.DB.WithContext(ctx), r.JoinRequestId, p.UID(ctx))
	if err != nil {
		return nil, err
	}
	return s.requestView(ctx, row, false)
}

func (s *Service) ListMyEntryRequests(ctx context.Context, r *commonpb.Cursor) (*pb.EntryRequests, error) {
	if r.AfterRevision != 0 {
		return nil, p.Invalid
	}
	return s.listEntries(ctx, &pb.EntryPage{Cursor: r.Cursor, Limit: r.Limit}, false)
}
func (s *Service) ListEntryRequests(ctx context.Context, r *pb.EntryPage) (*pb.EntryRequests, error) {
	if !validGroupID(r.ConversationId) || r.MembershipEpoch < 1 {
		return nil, p.Invalid
	}
	return s.listEntries(ctx, r, true)
}
func (s *Service) listEntries(ctx context.Context, r *pb.EntryPage, manager bool) (*pb.EntryRequests, error) {
	if r.Limit < 0 {
		return nil, p.Invalid
	}
	uid, cid := p.UID(ctx), r.ConversationId
	prefix := pagePrefix(uid, cid, r.MembershipEpoch, "applications")
	at, id, err := position(r.Cursor, prefix)
	if err != nil {
		return nil, err
	}
	out := new(pb.EntryRequests)
	var rows []EntryApplication
	n := p.Limit(r.Limit)
	err = s.DB.Snapshot(ctx, func(tx *gorm.DB) error {
		filter := p.Fields{"uid": uid}
		if manager {
			if _, err := requireMember(tx, cid, uid, r.MembershipEpoch, true); err != nil {
				return err
			}
			g, err := activeGroup(tx, cid)
			if err != nil {
				return err
			}
			out.MemberVersion = g.Version
			filter = p.Fields{"cid": cid, "application_status": "pending"}
		}
		q := tx.Where(filter)
		if manager {
			q = q.Where(p.Gt("expiry", p.Now()))
		}
		if id != "" {
			q = q.Where(p.Before("created_ms", at, "application_id", id))
		}
		return q.Order(p.Desc("created_ms")).Order(p.Desc("application_id")).Limit(n + 1).Find(&rows).Error
	})
	if err != nil {
		return nil, err
	}
	if len(rows) > n {
		last := rows[n-1]
		out.Next = prefix + p.Cursor(last.Created, last.ID)
		rows = rows[:n]
	}
	// A recruitment page may contain many distinct source checks. Limit
	// fan-out and keep the database order even when replies arrive out of order.
	views := make([]*pb.EntryRequest, len(rows))
	checks, checkCtx := errgroup.WithContext(ctx)
	checks.SetLimit(4)
	for i, row := range rows {
		checks.Go(func() error {
			item, err := s.requestView(checkCtx, row, manager)
			views[i] = item
			return err
		})
	}
	if err = checks.Wait(); err != nil {
		return nil, err
	}
	for _, item := range views {
		if !manager || item.MyState == "pending" {
			out.Items = append(out.Items, item)
		}
	}
	if manager {
		if _, err = requireMember(s.DB.WithContext(ctx), cid, uid, r.MembershipEpoch, true); err != nil {
			return nil, err
		}
	}
	return out, nil
}
