package calendar

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gen/field"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	calendarpb "qingbook/internal/services/calendar/proto"
	"qingbook/internal/services/calendar/schedule"
	messagepb "qingbook/internal/services/message/proto"
)

var closed = status.Error(codes.FailedPrecondition, "ACTIVITY_CLOSED")

func (s *Service) CreateActivity(ctx context.Context, r *calendarpb.ActivityWrite) (*calendarpb.Schedule, error) {
	if r.ActivityId != "" || r.ExpectedVersion != 0 || schedule.ValidateAppointment(r.Appointment) != nil {
		return nil, p.Invalid
	}
	if _, err := s.access(ctx, r.ConversationId, r.MembershipEpoch, "send"); err != nil {
		return nil, err
	}
	ref := new(calendarpb.ScheduleID)
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "create_activity", r.OperationId, r, ref, func() error {
			if r.Appointment.EndTime <= p.Now() {
				return closed
			}
			ref.ScheduleId = p.ID("act")
			return createWithPolicy(ctx, tx, ref.ScheduleId, r)
		})
	})
	if err != nil {
		return nil, err
	}
	s.tryPublish(ctx, ref.ScheduleId)
	return s.GetActivity(ctx, &calendarpb.ActivityQuery{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, ActivityId: ref.ScheduleId})
}

func (s *Service) tryPublish(ctx context.Context, id string) {
	// The durable entry is the retry job. Leave room to report "publishing"
	// if a dependency is slow or the initial append reply is lost.
	budget := 2 * time.Second
	if d, ok := ctx.Deadline(); ok {
		budget = min(budget, time.Until(d)/2)
	}
	attempt, cancel := context.WithTimeout(ctx, budget)
	if err := s.publish(attempt, id); err != nil {
		p.Count("card_retry_pending")
	}
	cancel()
}

func (s *Service) publish(ctx context.Context, id string) error {
	now := p.Now()
	lease := now + 15000
	result := s.DB.WithContext(ctx).Model(&Entry{}).Where(p.Fields{"entry_id": id, "entry_status": "publishing"}).
		Where(p.Lte("retry_at", now)).Update("retry_at", lease)
	if result.Error != nil || result.RowsAffected == 0 {
		return result.Error
	}
	x, err := get(ctx, s.DB.WithContext(ctx), id)
	if err != nil || x.Status != "publishing" {
		return err
	}
	ident := p.Who(ctx)
	ident.UID = x.OrganizerId
	ctx = p.WithIdentity(ctx, ident)
	commit, sendErr := s.Message.PublishActivityCard(ctx, &messagepb.PublishCard{
		ConversationId: x.ConversationId, MembershipEpoch: x.organizerEpoch, Card: &messagepb.ActivityCard{ActivityId: id, Version: 1}})
	state, mid, code := "active", commit.GetMessageId(), ""
	if sendErr != nil {
		switch status.Code(sendErr) {
		case codes.PermissionDenied, codes.NotFound, codes.FailedPrecondition, codes.InvalidArgument, codes.AlreadyExists:
			state, code = "failed", p.Code(sendErr)
		default:
			return sendErr
		}
	}
	return s.DB.Write(ctx, func(tx *gorm.DB) error {
		res := tx.Model(&Entry{}).Where(p.Fields{"entry_id": id, "retry_at": lease, "entry_status": "publishing"}).
			Updates(p.Fields{"entry_status": state, "card_mid": mid, "publish_error": code, "retry_at": 0})
		if res.Error != nil || res.RowsAffected == 0 {
			return res.Error
		}
		return p.Emit(ctx, tx, p.Event{Kind: "calendar.changed", Key: id, Version: 1, Users: []string{x.OrganizerId}})
	})
}

func (s *Service) RecoverCards(ctx context.Context) error {
	if err := s.DB.WithContext(ctx).Where(p.Lte("expires_at", p.Now())).Delete(&WeeklyPreview{}).Error; err != nil {
		return err
	}
	if err := s.DB.WithContext(ctx).Model(&Plan{}).Where(p.Fields{"state": "pending"}).Where(p.Lte("expires_at", p.Now())).Updates(erasePreview("expired")).Error; err != nil {
		return err
	}
	var ids []string
	err := s.DB.WithContext(ctx).Model(&Entry{}).Where(p.Fields{"entry_status": "publishing"}).
		Where(p.Lte("retry_at", p.Now())).Order(p.Asc("retry_at")).Order(p.Asc("entry_id")).Limit(50).Pluck("entry_id", &ids).Error
	if err != nil {
		return err
	}
	for _, id := range ids {
		attempt, cancel := context.WithTimeout(ctx, 4*time.Second)
		err = s.publish(attempt, id)
		cancel()
		if err != nil {
			p.Count("card_retry_pending")
		}
	}
	return ctx.Err()
}

func (s *Service) UpdateActivity(ctx context.Context, r *calendarpb.ActivityWrite) (*calendarpb.Schedule, error) {
	return s.modify(ctx, r, false)
}
func (s *Service) CancelActivity(ctx context.Context, r *calendarpb.ActivityWrite) (*calendarpb.Schedule, error) {
	return s.modify(ctx, r, true)
}

// The original membership must still own the card. A current group owner
// may take over if that identity has left. Version checks bind the decision
// to the organizer snapshot verified outside the SQL transaction.
func (s *Service) manager(ctx context.Context, r *calendarpb.ActivityWrite, action string) error {
	grant, err := s.access(ctx, r.ConversationId, r.MembershipEpoch, action)
	if err != nil {
		return err
	}
	x, err := get(ctx, s.DB.WithContext(ctx), r.ActivityId)
	if err != nil {
		return err
	}
	if x.ConversationId != r.ConversationId {
		return p.Missing
	}
	// Do not let a guessed future version authorize an edit across a
	// concurrent organizer transfer. Older versions still go through
	// command replay, which distinguishes a retry from a stale write.
	if r.ExpectedVersion > x.Version {
		return p.Conflict
	}
	if x.OrganizerId == p.UID(ctx) && x.organizerEpoch == r.MembershipEpoch {
		return nil
	}
	if grant.Role != "owner" {
		return p.Forbidden
	}
	members, err := s.Group.ListMembers(ctx, &commonpb.Scope{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch})
	if err != nil {
		return err
	}
	if members.MemberVersion != grant.MemberVersion {
		return p.Conflict
	}
	for _, m := range members.Members {
		if m.UserId == x.OrganizerId && m.MembershipEpoch == x.organizerEpoch {
			return p.Forbidden
		}
	}
	return nil
}

func (s *Service) modify(ctx context.Context, r *calendarpb.ActivityWrite, cancel bool) (*calendarpb.Schedule, error) {
	if !p.ValidID(r.ActivityId) || r.ExpectedVersion < 1 || cancel && r.Appointment != nil || !cancel && schedule.ValidateAppointment(r.Appointment) != nil {
		return nil, p.Invalid
	}
	kind, action := "update_activity", "send"
	if cancel {
		kind, action = "cancel_activity", "read"
	}
	if err := s.manager(ctx, r, action); err != nil {
		return nil, err
	}
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, kind, r.OperationId, r, &commonpb.Empty{}, func() error {
			return s.writeActivity(ctx, tx, r, cancel)
		})
	})
	if err != nil {
		return nil, err
	}
	return s.GetActivity(ctx, &calendarpb.ActivityQuery{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, ActivityId: r.ActivityId})
}

func (s *Service) writeActivity(ctx context.Context, tx *gorm.DB, r *calendarpb.ActivityWrite, cancel bool) error {
	x, err := get(ctx, p.Lock(tx), r.ActivityId)
	if err != nil {
		return err
	}
	if x.Status != "active" || x.Appointment.EndTime <= p.Now() {
		return closed
	}
	if x.Version != r.ExpectedVersion {
		return p.Conflict
	}
	if err = changePolicy(ctx, tx, x, r, cancel); err != nil {
		return err
	}
	notice := "activity_updated"
	if cancel {
		notice = "activity_cancelled"
		key := p.Fields{"entry_id": r.ActivityId}
		err = tx.Model(&Entry{}).Where(key).Updates(p.Fields{"entry_status": "cancelled", "version": x.Version + 1, "organizer": p.UID(ctx), "organizer_epoch": r.MembershipEpoch}).Error
		if err != nil {
			return err
		}
		err = tx.Model(&Participant{}).Where(key).Updates(p.Fields{"due_at": 0, "lease_until": 0}).Error
	} else {
		if r.Appointment.EndTime <= p.Now() {
			return closed
		}
		if err = editEntry(ctx, tx, x, r.Appointment, r.MembershipEpoch); err != nil {
			return err
		}
		if x.Appointment.StartTime != r.Appointment.StartTime || x.Appointment.EndTime != r.Appointment.EndTime {
			notice = "activity_rescheduled"
		}
		if x.Appointment.StartTime != r.Appointment.StartTime {
			err = reschedule(tx, r.ActivityId, r.Appointment.StartTime)
		}
	}
	if err != nil {
		return err
	}
	if err = p.Emit(ctx, tx, p.Event{Kind: "activity.changed", Key: r.ActivityId, CID: r.ConversationId, Version: x.Version + 1}); err != nil {
		return err
	}
	var uids []string
	err = tx.Model(&Participant{}).Where(p.Fields{"entry_id": r.ActivityId, "active": true}).
		Where(p.Ne("uid", p.UID(ctx))).Pluck("uid", &uids).Error
	if err != nil || len(uids) == 0 {
		return err
	}
	return p.Emit(ctx, tx, p.Event{Kind: "notification.requested", Notice: notice, Reference: r.ActivityId, Key: r.ActivityId, Version: x.Version + 1, Users: uids})
}

func reschedule(tx *gorm.DB, id string, start int64) error {
	active := tx.Model(&Participant{}).Where(p.Fields{"entry_id": id, "active": true}).Session(&gorm.Session{})
	if err := active.Where(p.Fields{"remind": false}).Updates(p.Fields{"lease_until": 0, "due_at": 0}).Error; err != nil {
		return err
	}
	dueAt := field.NewInt64("", "minutes_before").Mul(-time.Minute.Milliseconds()).Add(start)
	return active.Where(p.Fields{"remind": true}).Updates(p.Fields{"lease_until": 0, "due_at": dueAt}).Error
}

func (s *Service) JoinActivity(ctx context.Context, r *calendarpb.Participation) (*calendarpb.ScheduleResult, error) {
	return s.participation(ctx, r, "join")
}

func (s *Service) LeaveActivity(ctx context.Context, r *calendarpb.Participation) (*calendarpb.Schedule, error) {
	out, err := s.participation(ctx, r, "leave")
	return out.GetSchedule(), err
}

func (s *Service) SetActivityPreferences(ctx context.Context, r *calendarpb.Participation) (*calendarpb.Schedule, error) {
	out, err := s.participation(ctx, r, "preferences")
	return out.GetSchedule(), err
}

func (s *Service) participation(ctx context.Context, r *calendarpb.Participation, kind string) (*calendarpb.ScheduleResult, error) {
	if !p.ValidID(r.ActivityId) || r.ExpectedVersion < 1 || schedule.ValidatePreferences(r.Preferences) != nil ||
		kind == "leave" && r.Preferences != nil || kind == "preferences" && (r.Preferences == nil || r.ParticipationVersion < 1) {
		return nil, p.Invalid
	}
	if _, err := s.access(ctx, r.ConversationId, r.MembershipEpoch, "read"); err != nil {
		return nil, err
	}
	var live memberships
	var err error
	if kind == "join" {
		if err = s.refreshSeats(ctx, &calendarpb.ActivityQuery{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, ActivityId: r.ActivityId}); err != nil {
			return nil, err
		}
		if live, err = s.memberships(ctx); err != nil {
			return nil, err
		}
		if live[r.ConversationId] != r.MembershipEpoch {
			return nil, p.Stale
		}
	}
	result := new(calendarpb.ScheduleResult)
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, kind, r.OperationId, r, &commonpb.Empty{}, func() error {
			return s.writeParticipation(ctx, tx, live, r, kind, result, nil)
		})
	})
	if errors.Is(err, errNeedsConfirmation) {
		return result, nil
	}
	if err != nil {
		return nil, err
	}
	result.Schedule, err = s.GetActivity(ctx, &calendarpb.ActivityQuery{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, ActivityId: r.ActivityId})
	if kind == "join" && (p.Code(err) == "NOT_MEMBER" || p.Code(err) == "EPOCH_STALE") {
		if cleanup := s.DB.WithContext(ctx).Model(&Participant{}).
			Where(p.Fields{"uid": p.UID(ctx), "entry_id": r.ActivityId, "epoch": r.MembershipEpoch}).
			Updates(p.Fields{"active": false, "due_at": 0, "private_note": ""}).Error; cleanup != nil {
			return nil, cleanup
		}
	}
	return result, err
}

func (s *Service) writeParticipation(ctx context.Context, tx *gorm.DB, live memberships, r *calendarpb.Participation, kind string, result *calendarpb.ScheduleResult, reviewed []*calendarpb.Schedule) error {
	if err := s.lockOwner(ctx, tx); err != nil {
		return err
	}
	x, err := get(ctx, p.Lock(tx), r.ActivityId)
	if err != nil {
		return err
	}
	if x.ConversationId != r.ConversationId {
		return p.Missing
	}
	if x.Version != r.ExpectedVersion {
		return p.Conflict
	}
	if x.MembershipEpoch > r.MembershipEpoch {
		return p.Stale
	}
	joined := x.Joined && x.MembershipEpoch == r.MembershipEpoch
	if kind == "leave" {
		if !joined {
			return nil
		}
		if r.ParticipationVersion != x.ParticipationVersion {
			return p.Conflict
		}
		if err = tx.Model(&Participant{}).Where(p.Fields{"entry_id": r.ActivityId, "uid": p.UID(ctx)}).Updates(departure()).Error; err != nil {
			return err
		}
		if err = releaseTasks(tx, p.Fields{"entry_id": r.ActivityId, "epoch": r.MembershipEpoch}, p.UID(ctx)); err != nil {
			return err
		}
		if err = preserveReport(tx, x, p.UID(ctx)); err != nil {
			return err
		}
		policy, e := activityPolicy(tx, r.ActivityId)
		if e != nil {
			return e
		}
		if x.Status == "active" {
			if err = promote(ctx, tx, policy, p.Now()); err != nil {
				return err
			}
		}
		return p.Emit(ctx, tx, p.Event{Kind: "calendar.changed", Key: r.ActivityId, Users: []string{p.UID(ctx)}, Version: x.Version})
	}
	if x.Status != "active" || x.Appointment.EndTime <= p.Now() {
		return closed
	}
	if kind == "join" {
		if joined {
			return nil
		}
		if err = canJoin(tx, r.ActivityId, p.UID(ctx), p.Now()); err != nil {
			return err
		}
		if err = conflicts(ctx, tx, live, x.Appointment, x.ScheduleId, r.AllowConflicts, result, reviewed); err != nil {
			return err
		}
	} else if !joined || x.ParticipationVersion != r.ParticipationVersion {
		return p.Conflict
	}
	var previous *entry
	if kind == "preferences" {
		previous = x
	}
	return s.participate(ctx, tx, r.ActivityId, r.MembershipEpoch, x.Version, x.Appointment, r.Preferences, previous)
}
