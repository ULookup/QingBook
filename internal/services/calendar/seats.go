package calendar

import (
	"context"
	"errors"
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	pb "qingbook/internal/services/calendar/proto"
	"qingbook/internal/services/calendar/schedule"
)

var fullActivity = status.Error(codes.FailedPrecondition, "CAPACITY_FULL")

const offerPeriod = 30 * time.Minute

func createWithPolicy(ctx context.Context, tx *gorm.DB, id string, r *pb.ActivityWrite) error {
	if r.Capacity < 0 || r.Capacity > 2000 || (r.Capacity == 0 && r.SignupDeadline != 0) ||
		r.Capacity > 0 && (r.SignupDeadline <= p.Now() || r.SignupDeadline > r.Appointment.StartTime) {
		return p.Invalid
	}
	if err := insertEntry(ctx, tx, id, r.ConversationId, r.MembershipEpoch, r.Appointment, "publishing"); err != nil {
		return err
	}
	return tx.Create(&ActivityPolicy{EntryID: id, Capacity: r.Capacity, Deadline: r.SignupDeadline, Round: 1, Feedback: r.EnableFeedback}).Error
}

func activityPolicy(tx *gorm.DB, id string) (*ActivityPolicy, error) {
	var policy ActivityPolicy
	err := tx.Where(p.Fields{"entry_id": id}).Take(&policy).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return &ActivityPolicy{EntryID: id, Round: 1}, nil
	}
	return &policy, err
}

// Called with the parent Entry locked. A location change invalidates offers
// even when the calendar start/end (and therefore reminders) did not move.
func changePolicy(ctx context.Context, tx *gorm.DB, x *entry, r *pb.ActivityWrite, cancel bool) error {
	key := p.Fields{"entry_id": x.ScheduleId}
	if cancel {
		if r.Capacity != 0 || r.EnableFeedback || r.SignupDeadline != 0 {
			return p.Invalid
		}
		if err := tx.Where(key).Delete(&Report{}).Error; err != nil {
			return err
		}
		return tx.Where(key).Delete(&Ticket{}).Error
	}
	policy, err := activityPolicy(tx, x.ScheduleId)
	if err != nil {
		return err
	}
	if r.Capacity != 0 && r.Capacity != policy.Capacity || r.EnableFeedback && !policy.Feedback {
		return p.Invalid
	}
	now := p.Now()
	if r.SignupDeadline != 0 && r.SignupDeadline != policy.Deadline {
		if policy.Capacity == 0 || policy.Deadline <= now || r.SignupDeadline <= now {
			return p.Invalid
		}
		policy.Deadline = r.SignupDeadline
	}
	if policy.Deadline > r.Appointment.StartTime {
		return p.Invalid
	}
	if policy.Capacity > 0 {
		// Do not bring expired positions back to life when reissuing offers.
		if err = tx.Where(key).Where(p.Lte("expires_at", now)).Delete(&Ticket{}).Error; err != nil {
			return err
		}
		if err = tx.Model(&Ticket{}).Where(key).Where(p.Eq("offer_id", "")).Where(p.Ne("expires_at", policy.Deadline)).Update("expires_at", policy.Deadline).Error; err != nil {
			return err
		}
	}
	a, b := x.Appointment, r.Appointment
	if a.StartTime != b.StartTime || a.EndTime != b.EndTime || a.Location != b.Location {
		policy.Round++
		if err = tx.Where(key).Delete(&Report{}).Error; err != nil {
			return err
		}
		if err = tx.Model(&Ticket{}).Where(key).Updates(p.Fields{"offer_id": "", "expires_at": policy.Deadline}).Error; err != nil {
			return err
		}
	}
	if err = tx.Save(policy).Error; err != nil {
		return err
	}
	if policy.Capacity == 0 {
		return nil
	}
	if err = tx.Model(&Ticket{}).Where(key).Where(p.Gt("expires_at", policy.Deadline)).Update("expires_at", policy.Deadline).Error; err != nil {
		return err
	}
	return promote(ctx, tx, policy, now)
}

// All callers acquire the activity row first, including expiry workers.
// This serializes direct registration, invitations and cancellations across replicas.
func promote(ctx context.Context, tx *gorm.DB, policy *ActivityPolicy, now int64) error {
	if policy.Capacity == 0 {
		return nil
	}
	key := p.Fields{"entry_id": policy.EntryID}
	if now >= policy.Deadline {
		return tx.Where(key).Delete(&Ticket{}).Error
	}
	if err := tx.Where(key).Where(p.Gt("expires_at", 0)).Where(p.Lte("expires_at", now)).Delete(&Ticket{}).Error; err != nil {
		return err
	}
	var tickets []Ticket
	if err := tx.Where(key).Order(p.Asc("ticket_no")).Find(&tickets).Error; err != nil || len(tickets) == 0 {
		return err
	}
	var total int64
	if err := tx.Model(&Participant{}).Where(p.Fields{"entry_id": policy.EntryID, "active": true}).Count(&total).Error; err != nil {
		return err
	}
	for _, t := range tickets {
		if t.OfferID != "" {
			total++
		}
	}
	for _, t := range tickets {
		if total >= int64(policy.Capacity) {
			break
		}
		if t.OfferID != "" {
			continue
		}
		t.OfferID = p.ID("offer")
		t.ExpiresAt = min(policy.Deadline, now+offerPeriod.Milliseconds())
		if err := tx.Model(&t).Updates(p.Fields{"offer_id": t.OfferID, "expires_at": t.ExpiresAt}).Error; err != nil {
			return err
		}
		if err := p.Emit(ctx, tx, p.Event{Kind: "notification.requested", Notice: "seat_offer", Reference: t.OfferID, Key: t.EntryID, Users: []string{t.UID}, Version: policy.Round}); err != nil {
			return err
		}
		total++
	}
	return nil
}

func canJoin(tx *gorm.DB, id, uid string, now int64) error {
	policy, err := activityPolicy(tx, id)
	if err != nil || policy.Capacity == 0 {
		return err
	}
	if policy.Deadline <= now {
		return closed
	}
	var joined, queued int64
	if err = tx.Model(&Participant{}).Where(p.Fields{"entry_id": id, "active": true}).Count(&joined).Error; err != nil {
		return err
	}
	if err = tx.Model(&Ticket{}).Where(p.Fields{"entry_id": id}).Count(&queued).Error; err != nil {
		return err
	}
	// An invited member must explicitly accept, even if additional seats
	// have opened in the meantime.
	if queued > 0 {
		var mine int64
		if err = tx.Model(&Ticket{}).Where(p.Fields{"entry_id": id, "uid": uid}).Count(&mine).Error; err != nil {
			return err
		}
		if mine != 0 {
			return fullActivity
		}
	}
	if joined+queued >= int64(policy.Capacity) {
		return fullActivity
	}
	return nil
}

// Reconcile membership before a seat mutation without making an RPC inside
// a SQL transaction. Never evict a new epoch missing from an earlier roster.
func (s *Service) refreshSeats(ctx context.Context, r *pb.ActivityQuery) error {
	db := s.DB.WithContext(ctx)
	policy, err := activityPolicy(db, r.ActivityId)
	if err != nil || policy.Capacity == 0 {
		return err
	}
	group, err := s.Group.ListMembers(ctx, &commonpb.Scope{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch})
	if err != nil {
		return err
	}
	members := map[string]int64{}
	for _, m := range group.Members {
		members[m.UserId] = m.MembershipEpoch
	}
	return s.DB.Write(ctx, func(tx *gorm.DB) error {
		x, e := get(ctx, p.Lock(tx), r.ActivityId)
		if e != nil {
			return e
		}
		if x.ConversationId != r.ConversationId {
			return p.Missing
		}
		if x.Status != "active" {
			return nil
		}
		policy, e = activityPolicy(tx, r.ActivityId)
		if e != nil {
			return e
		}
		var active []Participant
		if e = tx.Select("uid", "epoch").Where(p.Fields{"entry_id": r.ActivityId, "active": true}).Find(&active).Error; e != nil {
			return e
		}
		for _, a := range active {
			if a.Epoch <= group.MemberVersion && members[a.UID] != a.Epoch {
				if e = tx.Model(&Participant{}).Where(p.Fields{"entry_id": r.ActivityId, "uid": a.UID, "epoch": a.Epoch}).Updates(departure()).Error; e != nil {
					return e
				}
			}
		}
		var queue []Ticket
		if e = tx.Where(p.Fields{"entry_id": r.ActivityId}).Find(&queue).Error; e != nil {
			return e
		}
		for _, t := range queue {
			if t.Epoch <= group.MemberVersion && members[t.UID] != t.Epoch {
				if e = tx.Delete(&t).Error; e != nil {
					return e
				}
			}
		}
		return promote(ctx, tx, policy, p.Now())
	})
}

func seatInfo(ctx context.Context, db *gorm.DB, x *entry, r *pb.ActivityQuery, members map[string]int64) error {
	policy, err := activityPolicy(db, r.ActivityId)
	if err != nil {
		return err
	}
	x.Capacity, x.SignupDeadline, x.Round, x.EnableFeedback = policy.Capacity, policy.Deadline, policy.Round, policy.Feedback
	if x.Status != "active" {
		return nil
	}
	var active []Participant
	if err = db.Select("uid", "epoch").Where(p.Fields{"entry_id": r.ActivityId, "active": true}).Find(&active).Error; err != nil {
		return err
	}
	for _, a := range active {
		if members[a.UID] == a.Epoch {
			x.JoinedCount++
		}
	}
	if policy.Capacity == 0 || policy.Deadline <= p.Now() {
		return nil
	}
	var queue []Ticket
	if err = db.Where(p.Fields{"entry_id": r.ActivityId}).Order(p.Asc("ticket_no")).Find(&queue).Error; err != nil {
		return err
	}
	var preceding int32
	for _, t := range queue {
		if members[t.UID] != t.Epoch || t.OfferID != "" && t.ExpiresAt <= p.Now() {
			continue
		}
		if t.UID == p.UID(ctx) {
			x.MyQueue, x.Ahead, x.QueueVersion = "waiting", preceding, t.TicketNo
			if t.OfferID != "" {
				x.MyQueue, x.OfferId, x.ExpiresAt = "offered", t.OfferID, t.ExpiresAt
			}
		}
		if t.OfferID != "" {
			x.ReservedCount++
		} else {
			x.WaitingCount++
		}
		preceding++
	}
	if x.OrganizerId != p.UID(ctx) || x.organizerEpoch != r.MembershipEpoch {
		x.WaitingCount = 0
	}
	return nil
}

func scopedActivity(ctx context.Context, tx *gorm.DB, r *pb.ActivityQuery, version int64) (*entry, error) {
	x, err := get(ctx, tx, r.ActivityId)
	if err != nil {
		return nil, err
	}
	if x.ConversationId != r.ConversationId {
		return nil, p.Missing
	}
	if x.Status != "active" {
		return nil, closed
	}
	if version != 0 && x.Version != version {
		return nil, p.Conflict
	}
	return x, nil
}

func (s *Service) SetWaitlist(ctx context.Context, r *pb.WaitlistRequest) (*pb.Schedule, error) {
	q := &pb.ActivityQuery{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, ActivityId: r.ActivityId}
	if !p.ValidID(q.ActivityId) || r.ExpectedVersion <= 0 || r.Enabled && r.QueueVersion != 0 || !r.Enabled && r.QueueVersion <= 0 {
		return nil, p.Invalid
	}
	if _, err := s.access(ctx, q.ConversationId, q.MembershipEpoch, "read"); err != nil {
		return nil, err
	}
	if err := s.refreshSeats(ctx, q); err != nil {
		return nil, err
	}
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "waitlist", r.OperationId, r, &commonpb.Empty{}, func() error {
			x, e := scopedActivity(ctx, p.Lock(tx), q, r.ExpectedVersion)
			if e != nil {
				return e
			}
			policy, e := activityPolicy(tx, r.ActivityId)
			if e != nil {
				return e
			}
			if policy.Capacity == 0 || policy.Deadline <= p.Now() {
				return closed
			}
			if x.Joined || x.MembershipEpoch > r.MembershipEpoch {
				return p.Conflict
			}
			var t Ticket
			e = tx.Where(p.Fields{"entry_id": r.ActivityId, "uid": p.UID(ctx)}).Take(&t).Error
			if e == nil {
				if t.Epoch != r.MembershipEpoch {
					return p.Stale
				}
				if r.Enabled {
					return nil
				}
				if r.QueueVersion != t.TicketNo {
					return p.Conflict
				}
				if e = tx.Delete(&t).Error; e != nil {
					return e
				}
				if e = promote(ctx, tx, policy, p.Now()); e != nil {
					return e
				}
			} else if errors.Is(e, gorm.ErrRecordNotFound) {
				if !r.Enabled {
					return p.Conflict
				}
				if e = canJoin(tx, r.ActivityId, p.UID(ctx), p.Now()); e == nil {
					return p.Conflict
				} else if !errors.Is(e, fullActivity) {
					return e
				}
				policy.LastNo++
				if e = tx.Save(policy).Error; e != nil {
					return e
				}
				t = Ticket{CID: r.ConversationId, EntryID: r.ActivityId, UID: p.UID(ctx), Epoch: r.MembershipEpoch, TicketNo: policy.LastNo, ExpiresAt: policy.Deadline}
				if e = tx.Create(&t).Error; e != nil {
					return e
				}
			} else {
				return e
			}
			return p.Emit(ctx, tx, p.Event{Kind: "calendar.changed", Key: r.ActivityId, Users: []string{p.UID(ctx)}, Version: x.Version})
		})
	})
	if err != nil {
		return nil, err
	}
	return s.GetActivity(ctx, q)
}

func (s *Service) DecideSeatOffer(ctx context.Context, r *pb.OfferDecision) (*pb.ScheduleResult, error) {
	q := &pb.ActivityQuery{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, ActivityId: r.ActivityId}
	if !p.ValidID(q.ActivityId) || !p.ValidID(r.OfferId) || r.ExpectedVersion <= 0 || r.Round <= 0 || schedule.ValidatePreferences(r.Preferences) != nil || !r.Accept && (r.Preferences != nil || r.AllowConflicts) {
		return nil, p.Invalid
	}
	if _, err := s.access(ctx, q.ConversationId, q.MembershipEpoch, "read"); err != nil {
		return nil, err
	}
	if err := s.refreshSeats(ctx, q); err != nil {
		return nil, err
	}
	live, err := s.memberships(ctx)
	if err != nil {
		return nil, err
	}
	if live[q.ConversationId] != q.MembershipEpoch {
		return nil, p.Stale
	}
	out := new(pb.ScheduleResult)
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "seat", r.OperationId, r, &commonpb.Empty{}, func() error {
			if e := s.lockOwner(ctx, tx); e != nil {
				return e
			}
			x, e := scopedActivity(ctx, p.Lock(tx), q, r.ExpectedVersion)
			if e != nil {
				return e
			}
			policy, e := activityPolicy(tx, r.ActivityId)
			if e != nil {
				return e
			}
			if policy.Deadline <= p.Now() {
				return closed
			}
			if policy.Round != r.Round || x.Joined || x.MembershipEpoch > r.MembershipEpoch {
				return p.Conflict
			}
			res := tx.Where(p.Fields{"entry_id": q.ActivityId, "uid": p.UID(ctx), "epoch": q.MembershipEpoch, "offer_id": r.OfferId}).Where(p.Gt("expires_at", p.Now())).Delete(&Ticket{})
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return p.Conflict
			}
			if !r.Accept {
				if e = promote(ctx, tx, policy, p.Now()); e != nil {
					return e
				}
				return p.Emit(ctx, tx, p.Event{Kind: "calendar.changed", Key: r.ActivityId, Users: []string{p.UID(ctx)}, Version: x.Version})
			}
			if e = conflicts(ctx, tx, live, x.Appointment, x.ScheduleId, r.AllowConflicts, out, nil); e != nil {
				return e
			}
			return s.participate(ctx, tx, x.ScheduleId, r.MembershipEpoch, x.Version, x.Appointment, r.Preferences, nil)
		})
	})
	if errors.Is(err, errNeedsConfirmation) {
		return out, nil
	}
	if err != nil {
		return nil, err
	}
	out.Schedule, err = s.GetActivity(ctx, q)
	return out, err
}

// Preserve the activity-before-participant lock order used by registration.
// Only inspect activities where this identity can free a seat.
func affectedQueues(tx *gorm.DB, e p.Event) ([]string, error) {
	if e.Dissolved {
		return nil, nil
	}
	var tickets, joined []string
	if err := tx.Model(&Ticket{}).Where(p.Fields{"cid": e.CID, "uid": e.Departed, "epoch": e.Epoch}).Pluck("entry_id", &tickets).Error; err != nil {
		return nil, err
	}
	if err := tx.Model(&Participant{}).Where(p.Fields{"uid": e.Departed, "epoch": e.Epoch, "active": true}).Pluck("entry_id", &joined).Error; err != nil {
		return nil, err
	}
	ids := append(tickets, joined...)
	if len(ids) == 0 {
		return nil, nil
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	var active []string
	if err := p.Lock(tx).Model(&Entry{}).Where(p.Fields{"cid": e.CID, "entry_id": ids, "entry_status": "active"}).Where(p.Gt("end_ms", e.Time)).Order(p.Asc("entry_id")).Pluck("entry_id", &active).Error; err != nil {
		return nil, err
	}
	return active, nil
}

func dropActivityIdentity(ctx context.Context, tx *gorm.DB, e p.Event, ids []string) error {
	scope := p.Fields{"cid": e.CID}
	if e.Dissolved {
		if err := tx.Where(scope).Delete(&Ticket{}).Error; err != nil {
			return err
		}
		return tx.Where(scope).Delete(&Task{}).Error
	}
	scope["epoch"] = e.Epoch
	if err := releaseTasks(tx, scope, e.Departed); err != nil {
		return err
	}
	if err := tx.Where(scope).Where(p.Eq("uid", e.Departed)).Delete(&Ticket{}).Error; err != nil {
		return err
	}
	if len(ids) == 0 {
		return nil
	}
	var policies []ActivityPolicy
	if err := tx.Where(p.Eq("entry_id", ids)).Where(p.Gt("capacity", 0)).Find(&policies).Error; err != nil {
		return err
	}
	for i := range policies {
		if err := promote(ctx, tx, &policies[i], p.Now()); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) expireSeats(ctx context.Context, now int64) error {
	var ids []string
	if err := s.DB.WithContext(ctx).Model(&Ticket{}).Where(p.Gt("expires_at", 0)).Where(p.Lte("expires_at", now)).Order(p.Asc("expires_at")).Limit(128).Pluck("entry_id", &ids).Error; err != nil {
		return err
	}
	processed := map[string]bool{}
	for _, id := range ids {
		if processed[id] {
			continue
		}
		processed[id] = true
		if err := s.DB.Write(ctx, func(tx *gorm.DB) error {
			var row Entry
			if e := p.Lock(tx).Where(p.Fields{"entry_id": id}).Take(&row).Error; e != nil {
				return e
			}
			policy, e := activityPolicy(tx, id)
			if e != nil {
				return e
			}
			if row.EntryStatus != "active" {
				return tx.Where(p.Fields{"entry_id": id}).Delete(&Ticket{}).Error
			}
			return promote(ctx, tx, policy, now)
		}); err != nil {
			return err
		}
	}
	return nil
}
