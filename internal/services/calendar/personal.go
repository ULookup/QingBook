package calendar

import (
	"context"
	"errors"
	"time"

	"gorm.io/gen/field"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	calendarpb "qingbook/internal/services/calendar/proto"
	"qingbook/internal/services/calendar/schedule"
)

var errNeedsConfirmation = errors.New("scheduling conflict")

func due(a *calendarpb.Appointment, v *calendarpb.Preferences) int64 {
	if !v.Remind || a.EndTime <= p.Now() {
		return 0
	}
	return max(1, a.StartTime-int64(v.MinutesBefore)*time.Minute.Milliseconds())
}

func insertEntry(ctx context.Context, tx *gorm.DB, id, cid string, epoch int64, a *calendarpb.Appointment, status string) error {
	return tx.Create(&Entry{EntryID: id, CID: cid, Organizer: p.UID(ctx), OrganizerEpoch: epoch, Version: 1,
		Title: a.Title, StartMS: a.StartTime, EndMS: a.EndTime, ZoneName: a.TimeZone, LocationText: a.Location,
		DescriptionText: a.Description, EntryStatus: status}).Error
}
func editEntry(ctx context.Context, tx *gorm.DB, x *entry, a *calendarpb.Appointment, epoch int64) error {
	if x.Appointment.StartTime != a.StartTime || x.Appointment.EndTime != a.EndTime {
		x.PreviousStart, x.PreviousEnd = x.Appointment.StartTime, x.Appointment.EndTime
	}
	return tx.Model(&Entry{}).Where(p.Fields{"entry_id": x.ScheduleId}).Updates(p.Fields{
		"version": x.Version + 1, "organizer": p.UID(ctx), "organizer_epoch": epoch,
		"title": a.Title, "start_ms": a.StartTime, "end_ms": a.EndTime, "zone_name": a.TimeZone,
		"location_text": a.Location, "description_text": a.Description, "prev_start": x.PreviousStart, "prev_end": x.PreviousEnd,
	}).Error
}

func (s *Service) lockOwner(ctx context.Context, tx *gorm.DB) error {
	uid := p.UID(ctx)
	if err := p.InsertOnce(tx, &Owner{UID: uid}); err != nil {
		return err
	}
	return p.Lock(tx).Where(p.Fields{"uid": uid}).Take(&Owner{}).Error
}

func (s *Service) participate(ctx context.Context, tx *gorm.DB, id string, epoch, version int64, a *calendarpb.Appointment, v *calendarpb.Preferences, previous *entry) error {
	if v == nil {
		v = new(calendarpb.Preferences)
	}
	uid := p.UID(ctx)
	reminder := due(a, v)
	if previous != nil && previous.Appointment.StartTime == a.StartTime &&
		previous.Preferences.Remind == v.Remind && previous.Preferences.MinutesBefore == v.MinutesBefore {
		// A note-only edit must not resurrect a reminder already in the inbox.
		reminder = previous.ReminderTime
	}
	updates := p.Fields{"epoch": epoch, "active": true, "version": field.NewInt64("", "version").Add(1), "remind": v.Remind,
		"minutes_before": v.MinutesBefore, "private_note": v.Note, "due_at": reminder, "lease_until": 0}
	if previous == nil {
		if err := p.InsertOnce(tx, &Participant{EntryID: id, UID: uid}); err != nil {
			return err
		}
		updates["joined_at"], updates["joined_version"] = p.Now(), version
	}
	if err := tx.Model(&Participant{}).Where(p.Fields{"entry_id": id, "uid": uid}).Updates(updates).Error; err != nil {
		return err
	}
	return p.Emit(ctx, tx, p.Event{Kind: "calendar.changed", Key: id, Version: version, Users: []string{uid}})
}

func conflicts(ctx context.Context, tx *gorm.DB, live memberships, a *calendarpb.Appointment, id string, allow bool, result *calendarpb.ScheduleResult, reviewed []*calendarpb.Schedule) error {
	page, err := window(ctx, tx, live, &calendarpb.CalendarQuery{FromTime: a.StartTime, ToTime: a.EndTime, ExcludeId: id, Limit: 100})
	if err != nil {
		return err
	}
	result.Conflicts = page.Schedules
	if len(result.Conflicts) > 0 && (!allow || reviewed != nil && (page.Next != "" || !sameConflicts(reviewed, result.Conflicts))) {
		result.NeedsConfirmation = true
		// Roll back the command reservation as well. No side effects on preview.
		return errNeedsConfirmation
	}
	return nil
}

func (s *Service) CreateSchedule(ctx context.Context, r *calendarpb.ScheduleWrite) (*calendarpb.ScheduleResult, error) {
	return s.personal(ctx, r, "create")
}
func (s *Service) CreateConfirmedSchedule(ctx context.Context, r *calendarpb.ScheduleWrite) (*calendarpb.ScheduleResult, error) {
	// Independent deduplication namespace. A public operation_id cannot consume
	// or alter a pending assistant confirmation.
	return s.personal(ctx, r, "confirmed")
}
func (s *Service) UpdateSchedule(ctx context.Context, r *calendarpb.ScheduleWrite) (*calendarpb.ScheduleResult, error) {
	return s.personal(ctx, r, "edit")
}

func (s *Service) personal(ctx context.Context, r *calendarpb.ScheduleWrite, kind string) (*calendarpb.ScheduleResult, error) {
	create := kind != "edit"
	if schedule.ValidateAppointment(r.Appointment) != nil || schedule.ValidatePreferences(r.Preferences) != nil ||
		create && (r.ScheduleId != "" || r.ExpectedVersion != 0) || !create && (!p.ValidID(r.ScheduleId) || r.ExpectedVersion < 1) {
		return nil, p.Invalid
	}
	live, err := s.memberships(ctx)
	if err != nil {
		return nil, err
	}
	ref, result := new(calendarpb.ScheduleID), new(calendarpb.ScheduleResult)
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "personal_"+kind, r.OperationId, r, ref, func() error {
			return s.writePersonal(ctx, tx, live, r, ref, result, nil)
		})
	})
	if errors.Is(err, errNeedsConfirmation) {
		return result, nil
	}
	if err != nil {
		return nil, err
	}
	result.Schedule, err = s.GetSchedule(ctx, ref)
	if errors.Is(err, p.Missing) {
		result.Schedule = &calendarpb.Schedule{ScheduleId: ref.ScheduleId, Status: "deleted"}
		err = nil
	}
	return result, err
}

func (s *Service) writePersonal(ctx context.Context, tx *gorm.DB, live memberships, r *calendarpb.ScheduleWrite, ref *calendarpb.ScheduleID, result *calendarpb.ScheduleResult, reviewed []*calendarpb.Schedule) error {
	if err := s.lockOwner(ctx, tx); err != nil {
		return err
	}
	var previous *entry
	version := int64(1)
	if r.ScheduleId == "" {
		ref.ScheduleId = p.ID("cal")
	} else {
		x, err := get(ctx, p.Lock(tx), r.ScheduleId)
		if err != nil {
			return err
		}
		if x.ConversationId != "" || x.OrganizerId != p.UID(ctx) || x.Status != "active" {
			return p.Missing
		}
		if err = rejectWeekly(tx, x.ScheduleId); err != nil {
			return err
		}
		if r.ExpectedVersion != x.Version {
			return p.Conflict
		}
		ref.ScheduleId = r.ScheduleId
		version = x.Version + 1
		previous = x
	}
	if err := conflicts(ctx, tx, live, r.Appointment, ref.ScheduleId, r.AllowConflicts, result, reviewed); err != nil {
		return err
	}
	if previous != nil {
		if err := editEntry(ctx, tx, previous, r.Appointment, 0); err != nil {
			return err
		}
	} else {
		if err := insertEntry(ctx, tx, ref.ScheduleId, "", 0, r.Appointment, "active"); err != nil {
			return err
		}
	}
	return s.participate(ctx, tx, ref.ScheduleId, 0, version, r.Appointment, r.Preferences, previous)
}

func (s *Service) DeleteSchedule(ctx context.Context, r *calendarpb.ScheduleDelete) (*commonpb.Empty, error) {
	if !p.ValidID(r.ScheduleId) || r.ExpectedVersion < 1 {
		return nil, p.Invalid
	}
	return &commonpb.Empty{}, s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "delete", r.OperationId, r, &commonpb.Empty{}, func() error {
			x, err := get(ctx, p.Lock(tx), r.ScheduleId)
			if err != nil {
				return err
			}
			if x.ConversationId != "" || x.OrganizerId != p.UID(ctx) || x.Status != "active" {
				return p.Missing
			}
			if err = rejectWeekly(tx, x.ScheduleId); err != nil {
				return err
			}
			if r.ExpectedVersion != x.Version {
				return p.Conflict
			}
			if err = tx.Where(p.Fields{"entry_id": r.ScheduleId}).Delete(&Participant{}).Error; err != nil {
				return err
			}
			if err = tx.Where(p.Fields{"entry_id": r.ScheduleId}).Delete(&Entry{}).Error; err != nil {
				return err
			}
			return p.Emit(ctx, tx, p.Event{Kind: "calendar.changed", Key: r.ScheduleId, Version: x.Version + 1, Users: []string{p.UID(ctx)}})
		})
	})
}
