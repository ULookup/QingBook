package calendar

import (
	"cmp"
	"context"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	pb "qingbook/internal/services/calendar/proto"
	"qingbook/internal/services/calendar/schedule"
)

type busyInterval struct {
	ID    string `gorm:"column:entry_id"`
	CID   string `gorm:"column:cid"`
	Epoch int64
	From  int64 `gorm:"column:start_ms"`
	To    int64 `gorm:"column:end_ms"`
}

// Only interval metadata is needed. Joined activities from an earlier
// membership are excluded even if their departure event is still in flight.
func (s *Service) busyIntervals(ctx context.Context, live memberships, from, to int64, exclude string) ([]busyInterval, error) {
	join := p.Join(clause.InnerJoin, Entry{}, p.Eq(p.Col("participants", "entry_id"), p.Col("calendar_entries", "entry_id")))
	q := s.DB.WithContext(ctx).Model(&Participant{}).Clauses(clause.From{Joins: []clause.Join{join}}).
		Select("calendar_entries.entry_id", "cid", "epoch", "start_ms", "end_ms").
		Where(p.Fields{"uid": p.UID(ctx), "active": true}).Where(p.Eq(p.Col("calendar_entries", "entry_status"), "active")).
		Where(p.Lt("start_ms", to)).Where(p.Gt("end_ms", from)).Where(p.Ne(p.Col("calendar_entries", "entry_id"), exclude)).
		Order(p.Asc("start_ms")).Order(p.Asc("calendar_entries.entry_id"))
	var intervals []busyInterval
	if err := q.Find(&intervals).Error; err != nil {
		return nil, err
	}
	return slices.DeleteFunc(intervals, func(x busyInterval) bool {
		epoch, ok := live[x.CID]
		return !ok || epoch != x.Epoch
	}), nil
}

func fitsLocalDay(c *pb.TimeConstraints, start, end time.Time) bool {
	if len(c.Weekdays) != 0 && !slices.Contains(c.Weekdays, int32(start.Weekday())) {
		return false
	}
	if c.EarliestStart == 0 && c.LatestEnd == 0 {
		return true
	}
	last := end.Add(-time.Millisecond)
	return start.Year() == last.Year() && start.YearDay() == last.YearDay() &&
		int32(start.Hour()*60+start.Minute()) >= c.EarliestStart &&
		(c.LatestEnd == 0 || int32(last.Hour()*60+last.Minute()) < c.LatestEnd)
}

// Iterate actual instants, never invented wall-clock times. Alongside half
// hours, consider exact preferred minutes and the end of each busy period.
// Intervals are half-open, so an appointment ending at 11:00 frees 11:00.
func candidateSlots(c *pb.TimeConstraints, loc *time.Location, after int64, busy []busyInterval, limit int) []*pb.TimeSlot {
	type option struct {
		start    int64
		distance int
	}
	const minute = int64(time.Minute / time.Millisecond)
	from := c.FromTime
	if from < after {
		from = (after + minute - 1) / minute * minute
	}
	duration := int64(c.DurationMinutes) * minute
	var choices []option
	// Keep exact boundaries even for an appointment created with seconds or
	// milliseconds. Rounding up its end could lose the only available slot.
	for at := from; at+duration <= c.ToTime; {
		if len(busy) > 0 && busy[0].From < at+duration {
			from = max(at, busy[0].To)
			at = from
			busy = busy[1:]
			continue
		}
		t := time.UnixMilli(at).In(loc)
		local := t.Hour()*60 + t.Minute()
		if (at == from || local%30 == 0 || local == int(c.PreferredStart) || local == int(c.EarliestStart)) &&
			fitsLocalDay(c, t, time.UnixMilli(at+duration).In(loc)) {
			distance := 0
			if c.PreferredStart != 0 {
				distance = max(local-int(c.PreferredStart), int(c.PreferredStart)-local)
			}
			choices = append(choices, option{at, distance})
		}
		at = (at/minute + 1) * minute
	}
	slices.SortFunc(choices, func(a, b option) int {
		return cmp.Or(cmp.Compare(a.distance, b.distance), cmp.Compare(a.start, b.start))
	})
	var out []*pb.TimeSlot
	for _, choice := range choices[:min(len(choices), limit)] {
		out = append(out, schedule.Slot(choice.start, choice.start+duration, loc))
	}
	return out
}

func (s *Service) RecommendSchedule(ctx context.Context, r *pb.ScheduleSuggestion) (*pb.PlanPreview, error) {
	if !r.AllowCalendarRead {
		return nil, p.Forbidden
	}
	loc, err := schedule.ValidateRange(r.Constraints)
	if err != nil || r.Constraints.GroupVersion != 0 || !p.ValidID(r.OperationId) {
		return nil, p.Invalid
	}
	digest := p.Digest(r)
	if existing, err := s.replayPlan(ctx, r.OperationId, digest); existing != nil || err != nil {
		return existing, err
	}
	plan := &pb.PlanPreview{OperationId: r.OperationId, Kind: "reschedule", Missing: []string{"slot_number"}}
	if r.ScheduleId != "" {
		if r.Appointment != nil || r.Preferences != nil || r.ExpectedVersion < 1 {
			return nil, p.Invalid
		}
		current, err := s.GetSchedule(ctx, &pb.ScheduleID{ScheduleId: r.ScheduleId})
		if err != nil {
			return nil, err
		}
		if current.ConversationId != "" || current.OrganizerId != p.UID(ctx) || current.Status != "active" {
			return nil, p.Forbidden
		}
		if current.Version != r.ExpectedVersion {
			return nil, p.Conflict
		}
		plan.Original, plan.Appointment, plan.Preferences = current, proto.CloneOf(current.Appointment), current.Preferences
	} else {
		if r.ExpectedVersion != 0 || schedule.ValidateAppointment(r.Appointment) != nil || schedule.ValidatePreferences(r.Preferences) != nil {
			return nil, p.Invalid
		}
		plan.Appointment, plan.Preferences = r.Appointment, r.Preferences
		plan.Original = &pb.Schedule{Appointment: r.Appointment, Preferences: r.Preferences}
	}
	if plan.Appointment.TimeZone != r.Constraints.TimeZone {
		return nil, p.Invalid
	}
	live, err := s.memberships(ctx)
	if err != nil {
		return nil, err
	}
	intervals, err := s.busyIntervals(ctx, live, r.Constraints.FromTime, r.Constraints.ToTime, r.ScheduleId)
	if err != nil {
		return nil, err
	}
	plan.Slots = candidateSlots(r.Constraints, loc, p.Now(), intervals, 3)
	if len(plan.Slots) == 0 {
		plan.Missing = []string{"no_free_time"}
	}
	return s.createPlan(ctx, digest, plan)
}
