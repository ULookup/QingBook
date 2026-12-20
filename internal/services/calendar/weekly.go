package calendar

import (
	"context"
	"errors"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	pb "qingbook/internal/services/calendar/proto"
	"qingbook/internal/services/calendar/schedule"
)

const weeklyLimit = 52

// Construct wall times using the source zone. Consider offsets on both
// sides of a transition, choosing the earlier instant in a fold and the
// pre-transition offset (shift forward by the gap) in a missing hour.
func weeklyTime(start time.Time, n int) time.Time {
	if n == 0 {
		return start
	}
	wall := time.Date(start.Year(), start.Month(), start.Day()+7*n, start.Hour(), start.Minute(), start.Second(), start.Nanosecond(), time.UTC)
	loc := start.Location()
	_, before := wall.Add(-36 * time.Hour).In(loc).Zone()
	_, after := wall.Add(36 * time.Hour).In(loc).Zone()
	first := wall.Add(-time.Duration(before) * time.Second).In(loc)
	_, actual := first.Zone()
	if actual == before {
		return first
	}
	next := wall.Add(-time.Duration(after) * time.Second).In(loc)
	_, actual = next.Zone()
	if actual == after {
		return next
	}
	return first
}

func weeklyAppointments(r *pb.WeeklyDraft, count int) ([]*pb.Appointment, error) {
	a := r.Appointment
	if schedule.ValidateAppointment(a) != nil || schedule.ValidatePreferences(r.Preferences) != nil || a.StartTime <= p.Now() {
		return nil, p.Invalid
	}
	loc, err := schedule.Zone(a.TimeZone)
	if err != nil {
		return nil, err
	}
	start := time.UnixMilli(a.StartTime).In(loc)
	if r.Until != "" {
		end, err := time.Parse(time.DateOnly, r.Until)
		if err != nil || end.Format(time.DateOnly) < start.Format(time.DateOnly) {
			return nil, p.Invalid
		}
		count = 0
		for count <= weeklyLimit && weeklyTime(start, count).Format(time.DateOnly) <= r.Until {
			count++
		}
	}
	if count < 1 || count > weeklyLimit {
		return nil, p.Invalid
	}
	out := make([]*pb.Appointment, count)
	for i := range out {
		x := proto.CloneOf(a)
		x.StartTime = weeklyTime(start, i).UnixMilli()
		x.EndTime = x.StartTime + (a.EndTime - a.StartTime)
		if x.StartTime <= p.Now() || x.EndTime > 253402300799999 {
			return nil, p.Invalid
		}
		out[i] = x
	}
	return out, nil
}

func weeklyByID(ctx context.Context, tx *gorm.DB, id string) (*pb.WeeklySeries, error) {
	if !p.ValidID(id) {
		return nil, p.Invalid
	}
	var rule Weekly
	err := tx.Where(p.Fields{"series_id": id, "uid": p.UID(ctx)}).Take(&rule).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, p.Missing
	}
	if err != nil {
		return nil, err
	}
	var links []Occurrence
	if err = tx.Where(p.Fields{"series_id": id}).Order(p.Asc("ordinal")).Find(&links).Error; err != nil {
		return nil, err
	}
	if len(links) == 0 || len(links) > weeklyLimit {
		return nil, p.Unavailable
	}
	ids := make([]string, len(links))
	for i, l := range links {
		ids[i] = l.EntryID
	}
	var entries []Entry
	if err = entriesFor(tx, p.UID(ctx)).Where(p.Eq(p.Col("calendar_entries", "entry_id"), ids)).Find(&entries).Error; err != nil {
		return nil, err
	}
	byID := map[string]*pb.Schedule{}
	for _, e := range entries {
		if e.CID != "" || e.Organizer != p.UID(ctx) {
			return nil, p.Unavailable
		}
		byID[e.EntryID] = e.view().Schedule
	}
	out := &pb.WeeklySeries{SeriesId: id, Version: rule.Version}
	for _, l := range links {
		item := byID[l.EntryID]
		if item == nil {
			return nil, p.Unavailable
		}
		item.SeriesId, item.Ordinal, item.SingleOverride = id, l.Ordinal, l.Override
		out.Occurrences = append(out.Occurrences, item)
	}
	return out, nil
}

// Keep display offsets out of the persisted preview. The source of truth
// remains the materialized instant and the original IANA zone.
func weeklyView(out *pb.WeeklySeries, err error) (*pb.WeeklySeries, error) {
	if err != nil {
		return nil, err
	}
	zones := map[string]*time.Location{}
	for _, item := range out.Occurrences {
		a := item.Appointment
		loc := zones[a.TimeZone]
		if loc == nil {
			loc, err = schedule.Zone(a.TimeZone)
			if err != nil {
				return nil, err
			}
			zones[a.TimeZone] = loc
		}
		out.LocalTimes = append(out.LocalTimes, schedule.Slot(a.StartTime, a.EndTime, loc))
	}
	return out, nil
}

func (s *Service) GetWeeklySeries(ctx context.Context, r *pb.WeeklyQuery) (*pb.WeeklySeries, error) {
	var out *pb.WeeklySeries
	err := s.DB.Snapshot(ctx, func(tx *gorm.DB) error {
		var e error
		out, e = weeklyByID(ctx, tx, r.SeriesId)
		return e
	})
	return weeklyView(out, err)
}

func previewWeekly(ctx context.Context, tx *gorm.DB, r *pb.WeeklyDraft) (*pb.WeeklySeries, error) {
	if r.SeriesId == "" {
		if r.Scope != "" || r.Action != "" || r.ExpectedVersion != 0 || r.OccurrenceId != "" || (r.Count == 0) == (r.Until == "") {
			return nil, p.Invalid
		}
		apps, err := weeklyAppointments(r, int(r.Count))
		if err != nil {
			return nil, err
		}
		out := &pb.WeeklySeries{SeriesId: p.ID("weekly")}
		for i, a := range apps {
			id := p.ID("cal")
			out.ChangedIds = append(out.ChangedIds, id)
			out.Occurrences = append(out.Occurrences, &pb.Schedule{ScheduleId: id, SeriesId: out.SeriesId, Ordinal: int32(i + 1), Appointment: a, Preferences: r.Preferences, Status: "active"})
		}
		return out, nil
	}
	if r.Count != 0 || r.Until != "" || r.ExpectedVersion <= 0 || r.Scope != "single" && r.Scope != "future" || r.Action != "edit" && r.Action != "cancel" || r.Action == "cancel" && (r.Appointment != nil || r.Preferences != nil) {
		return nil, p.Invalid
	}
	out, err := weeklyByID(ctx, tx, r.SeriesId)
	if err != nil {
		return nil, err
	}
	if out.Version != r.ExpectedVersion {
		return nil, p.Conflict
	}
	pos := slices.IndexFunc(out.Occurrences, func(x *pb.Schedule) bool { return x.ScheduleId == r.OccurrenceId })
	if pos < 0 || out.Occurrences[pos].Status != "active" {
		return nil, p.Missing
	}
	count := 1
	if r.Scope == "future" {
		count = len(out.Occurrences) - pos
	}
	var apps []*pb.Appointment
	if r.Action == "edit" {
		if apps, err = weeklyAppointments(r, count); err != nil {
			return nil, err
		}
	}
	for i, x := range out.Occurrences[pos : pos+count] {
		if x.Status != "active" || i > 0 && x.SingleOverride && r.Action == "edit" {
			continue
		}
		if x.Appointment.StartTime <= p.Now() {
			if i == 0 {
				return nil, closed
			}
			continue
		}
		out.ChangedIds = append(out.ChangedIds, x.ScheduleId)
		x.SingleOverride = r.Scope == "single"
		if r.Action == "cancel" {
			x.Status = "cancelled"
			x.Preferences = nil
			x.ReminderTime = 0
			x.Joined = false
			continue
		}
		x.Appointment = apps[i]
		if r.Preferences != nil {
			x.Preferences = r.Preferences
		}
		x.ReminderTime = due(x.Appointment, x.Preferences)
	}
	return out, nil
}

// Return a versioned digest of conflicts as well as the displayable IDs.
// A confirmation is only valid for exactly the conflicts in its preview.
func weeklyConflicts(ctx context.Context, tx *gorm.DB, live memberships, out *pb.WeeklySeries) (string, error) {
	refs := new(pb.Schedules)
	out.NeedsConfirmation = false
	for _, x := range out.Occurrences {
		if x.Status != "active" || !slices.Contains(out.ChangedIds, x.ScheduleId) {
			continue
		}
		x.ConflictIds = nil
		if x.Appointment.StartTime <= p.Now() {
			return "", closed
		}
		q := &pb.CalendarQuery{FromTime: x.Appointment.StartTime, ToTime: x.Appointment.EndTime, Limit: 100}
		for {
			page, err := window(ctx, tx, live, q)
			if err != nil {
				return "", err
			}
			for _, other := range page.Schedules {
				if slices.Contains(out.ChangedIds, other.ScheduleId) {
					continue
				}
				if len(x.ConflictIds) >= 100 {
					return "", p.Invalid
				}
				x.ConflictIds = append(x.ConflictIds, other.ScheduleId)
				refs.Schedules = append(refs.Schedules, &pb.Schedule{ScheduleId: other.ScheduleId, Version: other.Version, MembershipEpoch: other.MembershipEpoch, ParticipationVersion: other.ParticipationVersion})
			}
			if page.Next == "" {
				break
			}
			q.Cursor = page.Next
		}
		for _, other := range out.Occurrences {
			if other.ScheduleId != x.ScheduleId && other.Status == "active" && slices.Contains(out.ChangedIds, other.ScheduleId) && other.Appointment.StartTime < x.Appointment.EndTime && x.Appointment.StartTime < other.Appointment.EndTime {
				x.ConflictIds = append(x.ConflictIds, other.ScheduleId)
			}
		}
		if len(x.ConflictIds) > 0 {
			out.NeedsConfirmation = true
		}
	}
	return p.Digest(refs), nil
}

func (s *Service) PreviewWeeklySeries(ctx context.Context, r *pb.WeeklyDraft) (*pb.WeeklySeries, error) {
	live, err := s.memberships(ctx)
	if err != nil {
		return nil, err
	}
	var out *pb.WeeklySeries
	ref := new(pb.ScheduleID)
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		if e := s.DB.Command(ctx, tx, "weekly_preview", r.OperationId, r, ref, func() error {
			v, e := previewWeekly(ctx, tx, r)
			if e != nil {
				return e
			}
			digest, e := weeklyConflicts(ctx, tx, live, v)
			if e != nil {
				return e
			}
			ref.ScheduleId = p.ID("preview")
			v.PreviewId = ref.ScheduleId
			v.ExpiresAt = p.Now() + 10*time.Minute.Milliseconds()
			data, e := proto.Marshal(v)
			if e != nil {
				return e
			}
			out = v
			return tx.Create(&WeeklyPreview{UID: p.UID(ctx), ID: v.PreviewId, ExpiresAt: v.ExpiresAt, Data: data, SeriesID: v.SeriesId, ConflictDigest: digest}).Error
		}); e != nil {
			return e
		}
		if out != nil {
			return nil
		}
		row, e := findWeeklyPreview(ctx, tx, ref.ScheduleId)
		if e != nil {
			return e
		}
		if row.Committed {
			return p.Conflict
		}
		out = new(pb.WeeklySeries)
		if proto.Unmarshal(row.Data, out) != nil {
			return p.Unavailable
		}
		if out.Version > 0 {
			var rule Weekly
			if e = tx.Where(p.Fields{"uid": p.UID(ctx), "series_id": out.SeriesId}).Take(&rule).Error; e != nil {
				return e
			}
			if rule.Version != out.Version {
				return p.Conflict
			}
		}
		digest, e := weeklyConflicts(ctx, tx, live, out)
		if e != nil {
			return e
		}
		if digest != row.ConflictDigest {
			return p.Conflict
		}
		return nil
	})
	return weeklyView(out, err)
}

func findWeeklyPreview(ctx context.Context, tx *gorm.DB, id string) (*WeeklyPreview, error) {
	var row WeeklyPreview
	err := tx.Where(p.Fields{"uid": p.UID(ctx), "preview_id": id}).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, planExpired
	}
	if err != nil {
		return nil, err
	}
	if row.ExpiresAt <= p.Now() && !row.Committed {
		return nil, planExpired
	}
	return &row, nil
}

func (s *Service) CommitWeeklySeries(ctx context.Context, r *pb.WeeklyDecision) (*pb.WeeklySeries, error) {
	if !p.ValidID(r.PreviewId) || r.ExpectedVersion < 0 {
		return nil, p.Invalid
	}
	live, err := s.memberships(ctx)
	if err != nil {
		return nil, err
	}
	ref := new(pb.WeeklySeries)
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "weekly_commit", r.OperationId, r, ref, func() error {
			if e := s.lockOwner(ctx, tx); e != nil {
				return e
			}
			row, e := findWeeklyPreview(ctx, p.Lock(tx), r.PreviewId)
			if e != nil {
				return e
			}
			if row.Committed {
				return p.Conflict
			}
			v := new(pb.WeeklySeries)
			if proto.Unmarshal(row.Data, v) != nil {
				return p.Unavailable
			}
			if v.Version != r.ExpectedVersion {
				return p.Conflict
			}
			if v.Version > 0 {
				var rule Weekly
				if e = p.Lock(tx).Where(p.Fields{"uid": p.UID(ctx), "series_id": v.SeriesId}).Take(&rule).Error; e != nil {
					return e
				}
				if rule.Version != v.Version {
					return p.Conflict
				}
			}
			digest, e := weeklyConflicts(ctx, tx, live, v)
			if e != nil {
				return e
			}
			if digest != row.ConflictDigest || v.NeedsConfirmation && !r.AllowConflicts {
				return p.Conflict
			}
			if e = tx.Save(&Weekly{UID: p.UID(ctx), ID: v.SeriesId, Version: v.Version + 1}).Error; e != nil {
				return e
			}
			for _, x := range v.Occurrences {
				if slices.Contains(v.ChangedIds, x.ScheduleId) {
					if e = s.writeOccurrence(ctx, tx, x); e != nil {
						return e
					}
				}
			}
			ref.SeriesId, ref.ChangedIds = v.SeriesId, v.ChangedIds
			return tx.Model(row).Updates(p.Fields{"committed": true, "preview_data": nil}).Error
		})
	})
	if err != nil {
		return nil, err
	}
	out, err := s.GetWeeklySeries(ctx, &pb.WeeklyQuery{SeriesId: ref.SeriesId})
	if err == nil {
		out.ChangedIds = ref.ChangedIds
	}
	return out, err
}

func (s *Service) writeOccurrence(ctx context.Context, tx *gorm.DB, x *pb.Schedule) error {
	var prev *entry
	var err error
	if x.Version == 0 {
		if err = insertEntry(ctx, tx, x.ScheduleId, "", 0, x.Appointment, "active"); err != nil {
			return err
		}
	} else {
		prev, err = get(ctx, p.Lock(tx), x.ScheduleId)
		if err != nil {
			return err
		}
		if prev.Version != x.Version || prev.OrganizerId != p.UID(ctx) || prev.ConversationId != "" || prev.Status != "active" {
			return p.Conflict
		}
		if prev.Appointment.StartTime <= p.Now() {
			return closed
		}
		if x.Status == "cancelled" {
			key := p.Fields{"entry_id": x.ScheduleId}
			if err = tx.Model(&Entry{}).Where(key).Updates(p.Fields{"entry_status": "cancelled", "version": x.Version + 1}).Error; err != nil {
				return err
			}
			if err = tx.Model(&Participant{}).Where(key).Updates(departure()).Error; err != nil {
				return err
			}
		} else if err = editEntry(ctx, tx, prev, x.Appointment, 0); err != nil {
			return err
		}
	}
	if err = tx.Save(&Occurrence{EntryID: x.ScheduleId, SeriesID: x.SeriesId, Ordinal: x.Ordinal, Override: x.SingleOverride}).Error; err != nil {
		return err
	}
	if x.Status == "cancelled" {
		return p.Emit(ctx, tx, p.Event{Kind: "calendar.changed", Key: x.ScheduleId, Version: x.Version + 1, Users: []string{p.UID(ctx)}})
	}
	return s.participate(ctx, tx, x.ScheduleId, 0, x.Version+1, x.Appointment, x.Preferences, prev)
}

// Single-entry mutation commands cannot express the recurrence scope.
func rejectWeekly(tx *gorm.DB, id string) error {
	var count int64
	if err := tx.Model(&Occurrence{}).Where(p.Fields{"entry_id": id}).Count(&count).Error; err != nil {
		return err
	}
	if count > 0 {
		return p.Conflict
	}
	return nil
}

func (s *Service) addSeriesInfo(ctx context.Context, items ...*pb.Schedule) error {
	byID := map[string]*pb.Schedule{}
	ids := make([]string, 0, len(items))
	for _, x := range items {
		if x.ConversationId == "" {
			byID[x.ScheduleId] = x
			ids = append(ids, x.ScheduleId)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	var links []Occurrence
	if err := s.DB.WithContext(ctx).Where(p.Fields{"entry_id": ids}).Find(&links).Error; err != nil {
		return err
	}
	for _, l := range links {
		x := byID[l.EntryID]
		x.SeriesId, x.Ordinal, x.SingleOverride = l.SeriesID, l.Ordinal, l.Override
	}
	return nil
}
