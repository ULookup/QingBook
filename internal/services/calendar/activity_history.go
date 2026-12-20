package calendar

import (
	"context"
	"strconv"
	"strings"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	pb "qingbook/internal/services/calendar/proto"
	"qingbook/internal/services/calendar/schedule"
)

func (s *Service) ListManagedHistory(ctx context.Context, r *pb.ActivityList) (*pb.Schedules, error) {
	return s.activityList(ctx, r, true)
}

func (s *Service) ListGroupActivities(ctx context.Context, r *pb.ActivityList) (*pb.Schedules, error) {
	return s.activityList(ctx, r, false)
}

func (s *Service) activityList(ctx context.Context, r *pb.ActivityList, history bool) (*pb.Schedules, error) {
	if r.Limit < 0 || history && r.Filter != "" {
		return nil, p.Invalid
	}
	if _, err := s.access(ctx, r.ConversationId, r.MembershipEpoch, "read"); err != nil {
		return nil, err
	}
	uid, epoch := p.UID(ctx), r.MembershipEpoch
	prefix := p.CommandKey(uid, r.ConversationId, strconv.FormatInt(epoch, 10)+":"+r.Filter+":"+strconv.FormatBool(history))[:24] + "."
	raw := strings.TrimPrefix(r.Cursor, prefix)
	if r.Cursor != "" && (raw == r.Cursor || raw == "") {
		return nil, p.Invalid
	}
	at, id, err := p.ParseCursor(raw)
	if err != nil {
		return nil, err
	}
	limit := p.Limit(r.Limit)
	q := entriesFor(s.DB.WithContext(ctx), uid).Where(p.Fields{"cid": r.ConversationId})
	operator := clause.And(p.Eq("organizer", uid), p.Eq("organizer_epoch", epoch))
	if history {
		q = q.Where(operator).Where(p.Eq("entry_status", "active")).Where(p.Lte("end_ms", p.Now())).Order(p.Desc("end_ms")).Order(p.Desc("calendar_entries.entry_id"))
		if id != "" {
			q = q.Where(p.Before("end_ms", at, "calendar_entries.entry_id", id))
		}
	} else {
		q = q.Where(p.Gt("end_ms", p.Now())).Where(clause.Or(p.Eq("entry_status", "active"), clause.And(operator, p.Eq("entry_status", []string{"publishing", "failed"})))).
			Where(p.After("start_ms", at, "calendar_entries.entry_id", id)).Order(p.Asc("start_ms")).Order(p.Asc("calendar_entries.entry_id"))
		switch r.Filter {
		case "", "all":
		case "organized":
			q = q.Where(operator)
		case "joined":
			q = q.Where(p.Eq(p.Col("Viewer", "active"), true)).Where(p.Eq(p.Col("Viewer", "epoch"), epoch))
		case "available":
			q = q.Where(clause.Or(p.Eq(p.Col("Viewer", "uid"), nil), p.Ne(p.Col("Viewer", "epoch"), epoch), p.Eq(p.Col("Viewer", "active"), false)))
		default:
			return nil, p.Invalid
		}
	}
	var rows []Entry
	if err = q.Limit(limit + 1).Find(&rows).Error; err != nil {
		return nil, err
	}
	out := new(pb.Schedules)
	for i, row := range rows {
		if i == limit {
			last := rows[i-1]
			key := last.StartMS
			if history {
				key = last.EndMS
			}
			out.Next = prefix + p.Cursor(key, last.EntryID)
			break
		}
		x := row.view()
		// List results are summaries, including when looking at a past event.
		x.Joined = x.Joined && x.MembershipEpoch == epoch
		x.MembershipEpoch = epoch
		x.Preferences, x.ReminderTime, x.ParticipationVersion = nil, 0, 0
		out.Schedules = append(out.Schedules, x.Schedule)
	}
	return out, nil
}

func copySource(ctx context.Context, tx *gorm.DB, q *pb.ActivityQuery) (*pb.ActivityTemplate, error) {
	x, err := scopedActivity(ctx, tx, q, 0)
	if err != nil {
		return nil, err
	}
	if !isOrganizer(ctx, x, q.MembershipEpoch) {
		return nil, p.Forbidden
	}
	a := x.Appointment
	if a.EndTime > p.Now() {
		return nil, p.Conflict
	}
	return &pb.ActivityTemplate{SourceId: x.ScheduleId, SourceVersion: x.Version, Title: a.Title, Description: a.Description, Location: a.Location, DurationMs: a.EndTime - a.StartTime}, nil
}

func (s *Service) GetActivityTemplate(ctx context.Context, q *pb.ActivityQuery) (*pb.ActivityTemplate, error) {
	if _, err := s.access(ctx, q.ConversationId, q.MembershipEpoch, "send"); err != nil {
		return nil, err
	}
	return copySource(ctx, s.DB.WithContext(ctx), q)
}

func (s *Service) CopyActivity(ctx context.Context, r *pb.CopyRequest) (*pb.Schedule, error) {
	if !p.ValidID(r.SourceId) || r.SourceVersion < 1 || schedule.ValidateAppointment(r.Appointment) != nil {
		return nil, p.Invalid
	}
	if _, err := s.access(ctx, r.ConversationId, r.MembershipEpoch, "send"); err != nil {
		return nil, err
	}
	q := &pb.ActivityQuery{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, ActivityId: r.SourceId}
	ref := new(pb.ScheduleID)
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "copy_activity", r.OperationId, r, ref, func() error {
			source, e := copySource(ctx, p.Lock(tx), q)
			if e != nil {
				return e
			}
			if source.SourceVersion != r.SourceVersion {
				return p.Conflict
			}
			if r.Appointment.StartTime <= p.Now() {
				return closed
			}
			ref.ScheduleId = p.ID("act")
			return createWithPolicy(ctx, tx, ref.ScheduleId, &pb.ActivityWrite{ConversationId: q.ConversationId, MembershipEpoch: q.MembershipEpoch, Appointment: r.Appointment, Capacity: r.Capacity, SignupDeadline: r.SignupDeadline, EnableFeedback: r.EnableFeedback})
		})
	})
	if err != nil {
		return nil, err
	}
	q.ActivityId = ref.ScheduleId
	s.tryPublish(ctx, q.ActivityId)
	return s.GetActivity(ctx, q)
}
