// Package calendar owns appointments, activity versions, participation and
// in-app reminders. Only references to activities leave the domain.
package calendar

import (
	"context"
	"errors"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	authpb "qingbook/internal/services/auth/proto"
	calendarpb "qingbook/internal/services/calendar/proto"
	grouppb "qingbook/internal/services/group/proto"
	messagepb "qingbook/internal/services/message/proto"
)

type Service struct {
	calendarpb.UnimplementedCalendarServer
	DB      *p.DB
	Auth    authpb.AuthClient
	Group   grouppb.GroupClient
	Message messagepb.MessageClient
}

type entry struct {
	*calendarpb.Schedule
	organizerEpoch, joinedAt, joinedVersion int64
}

func entriesFor(q *gorm.DB, uid string) *gorm.DB {
	viewer := q.Session(&gorm.Session{NewDB: true}).Where(p.Fields{"uid": uid})
	return q.Model(&Entry{}).Joins("Viewer", viewer)
}

func (row Entry) view() *entry {
	x := &entry{organizerEpoch: row.OrganizerEpoch, Schedule: &calendarpb.Schedule{
		ScheduleId: row.EntryID, ConversationId: row.CID, OrganizerId: row.Organizer, Version: row.Version,
		Appointment: &calendarpb.Appointment{Title: row.Title, StartTime: row.StartMS, EndTime: row.EndMS,
			TimeZone: row.ZoneName, Location: row.LocationText, Description: row.DescriptionText},
		PreviousStart: row.PrevStart, PreviousEnd: row.PrevEnd, Status: row.EntryStatus, CardMessageId: row.CardMID, PublishError: row.PublishError,
	}}
	if m := row.Viewer; m != nil {
		x.Joined, x.ParticipationVersion, x.MembershipEpoch = m.Active, m.Version, m.Epoch
		x.joinedAt, x.joinedVersion = m.JoinedAt, m.JoinedVersion
		if m.Active {
			x.Preferences = &calendarpb.Preferences{Remind: m.Remind, MinutesBefore: m.MinutesBefore, Note: m.PrivateNote}
			x.ReminderTime = m.DueAt
		}
	}
	return x
}

func get(ctx context.Context, q *gorm.DB, id string) (*entry, error) {
	if !p.ValidID(id) {
		return nil, p.Invalid
	}
	var row Entry
	err := entriesFor(q, p.UID(ctx)).Where(p.Eq(p.Col("calendar_entries", "entry_id"), id)).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, p.Missing
	}
	if err != nil {
		return nil, err
	}
	return row.view(), nil
}

func (s *Service) GetSchedule(ctx context.Context, r *calendarpb.ScheduleID) (*calendarpb.Schedule, error) {
	x, err := get(ctx, s.DB.WithContext(ctx), r.ScheduleId)
	if err != nil {
		return nil, err
	}
	if !x.Joined || x.Status == "deleted" {
		return nil, p.Missing
	}
	if x.ConversationId != "" {
		if _, err = s.access(ctx, x.ConversationId, x.MembershipEpoch, "read"); err != nil {
			return nil, err
		}
	}
	return x.Schedule, nil
}

func (s *Service) access(ctx context.Context, cid string, epoch int64, action string) (*commonpb.Grant, error) {
	if !p.ValidID(cid) || !strings.HasPrefix(cid, "g-") || epoch < 1 {
		return nil, p.Invalid
	}
	return s.Group.CheckGroupAccess(ctx, &commonpb.AccessQuery{ConversationId: cid, MembershipEpoch: epoch, Action: action})
}

func (s *Service) GetActivity(ctx context.Context, r *calendarpb.ActivityQuery) (*calendarpb.Schedule, error) {
	if _, err := s.access(ctx, r.ConversationId, r.MembershipEpoch, "read"); err != nil {
		return nil, err
	}
	x, err := get(ctx, s.DB.WithContext(ctx), r.ActivityId)
	if err != nil {
		return nil, err
	}
	if x.ConversationId != r.ConversationId || ((x.Status == "publishing" || x.Status == "failed") && (x.OrganizerId != p.UID(ctx) || x.organizerEpoch != r.MembershipEpoch)) {
		return nil, p.Missing
	}
	if !x.Joined || x.MembershipEpoch != r.MembershipEpoch {
		x.Joined, x.Preferences, x.ParticipationVersion, x.ReminderTime = false, nil, 0, 0
		x.MembershipEpoch = r.MembershipEpoch
	}
	return x.Schedule, nil
}

type memberships map[string]int64

func (s *Service) memberships(ctx context.Context) (memberships, error) {
	grants, err := s.Group.ListMemberships(ctx, &commonpb.Empty{})
	if err != nil {
		return nil, err
	}
	live := memberships{"": 0}
	for _, g := range grants.Grants {
		live[g.ConversationId] = g.MembershipEpoch
	}
	return live, nil
}

// All calendar reads and conflict checks use the current epoch. A delayed
// departure projection cannot expose old preferences after a rejoin.
func window(ctx context.Context, q *gorm.DB, live memberships, r *calendarpb.CalendarQuery) (*calendarpb.Schedules, error) {
	if r.FromTime < 0 || r.ToTime <= r.FromTime || r.Limit < 0 || r.ExcludeId != "" && !p.ValidID(r.ExcludeId) {
		return nil, p.Invalid
	}
	at, id, err := p.ParseCursor(r.Cursor)
	if err != nil {
		return nil, err
	}
	base := entriesFor(q, p.UID(ctx)).Where(p.Eq(p.Col("Viewer", "active"), true)).
		Where(p.Fields{"entry_status": "active"}).Where(p.Gt("end_ms", r.FromTime)).Where(p.Lt("start_ms", r.ToTime)).
		Where(p.Ne(p.Col("calendar_entries", "entry_id"), r.ExcludeId)).
		Order(p.Asc("start_ms")).Order(p.Asc("calendar_entries.entry_id")).Session(&gorm.Session{})
	out := new(calendarpb.Schedules)
	limit := p.Limit(r.Limit)
	// Authorization can make the first database page sparse after a rejoin.
	for {
		var rows []Entry
		err := base.Where(p.After("start_ms", at, "calendar_entries.entry_id", id)).Limit(limit + 1).Find(&rows).Error
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			at, id = row.StartMS, row.EntryID
			if epoch, ok := live[row.CID]; !ok || row.Viewer == nil || epoch != row.Viewer.Epoch {
				continue
			}
			if len(out.Schedules) == limit {
				last := out.Schedules[limit-1]
				out.Next = p.Cursor(last.Appointment.StartTime, last.ScheduleId)
				return out, nil
			}
			out.Schedules = append(out.Schedules, row.view().Schedule)
		}
		if len(rows) <= limit {
			return out, nil
		}
	}
}

func (s *Service) ListSchedules(ctx context.Context, r *calendarpb.CalendarQuery) (*calendarpb.Schedules, error) {
	live, err := s.memberships(ctx)
	if err != nil {
		return nil, err
	}
	page, err := window(ctx, s.DB.WithContext(ctx), live, r)
	if err != nil {
		return nil, err
	}
	if err = s.markConflicts(ctx, live, page.Schedules); err != nil {
		return nil, err
	}
	return page, nil
}

func (s *Service) CheckScheduleConflicts(ctx context.Context, r *calendarpb.CalendarQuery) (*calendarpb.Schedules, error) {
	live, err := s.memberships(ctx)
	if err != nil {
		return nil, err
	}
	return window(ctx, s.DB.WithContext(ctx), live, r)
}

// CheckNotices filters links at read time, including after leave/rejoin, an
// individual exit or a personal deletion. Old reminders open current state.
func (s *Service) CheckNotices(ctx context.Context, r *calendarpb.NoticeRefs) (*calendarpb.NoticeAccess, error) {
	if len(r.Items) == 0 || len(r.Items) > 100 {
		return nil, p.Invalid
	}
	live, err := s.memberships(ctx)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(r.Items))
	for _, n := range r.Items {
		ids = append(ids, n.ScheduleId)
	}
	var rows []Entry
	err = entriesFor(s.DB.WithContext(ctx), p.UID(ctx)).Where(p.Eq(p.Col("Viewer", "active"), true)).
		Where(p.Eq(p.Col("calendar_entries", "entry_id"), ids)).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	visible := map[string]*entry{}
	for _, row := range rows {
		x := row.view()
		if epoch, ok := live[x.ConversationId]; ok && epoch == x.MembershipEpoch && x.Status != "deleted" {
			visible[x.ScheduleId] = x
		}
	}
	out := new(calendarpb.NoticeAccess)
	for _, n := range r.Items {
		if x := visible[n.ScheduleId]; x != nil && n.CreatedAt >= x.joinedAt && n.Version >= x.joinedVersion {
			out.VisibleIds = append(out.VisibleIds, n.NotificationId)
		}
	}
	return out, nil
}

// CheckAvailability never returns titles, identities or appointment times
// to the model orchestration service.
func (s *Service) CheckAvailability(ctx context.Context, r *calendarpb.CalendarQuery) (*calendarpb.Availability, error) {
	if r.FromTime < 1 || r.ToTime <= r.FromTime || r.ToTime-r.FromTime > 14*24*time.Hour.Milliseconds() ||
		r.Cursor != "" || r.ExcludeId != "" {
		return nil, p.Invalid
	}
	page, err := s.CheckScheduleConflicts(ctx, &calendarpb.CalendarQuery{FromTime: r.FromTime, ToTime: r.ToTime, Limit: 1})
	if err != nil {
		return nil, err
	}
	return &calendarpb.Availability{Busy: len(page.Schedules) != 0}, nil
}

// A rescheduled activity can collide with an item on another page. Read
// only the caller's interval metadata and cap reported IDs per entry.
func (s *Service) markConflicts(ctx context.Context, live memberships, page []*calendarpb.Schedule) error {
	if len(page) == 0 {
		return nil
	}
	start, end := page[0].Appointment.StartTime, page[0].Appointment.EndTime
	for _, x := range page[1:] {
		start = min(start, x.Appointment.StartTime)
		end = max(end, x.Appointment.EndTime)
	}
	join := p.Join(clause.InnerJoin, Entry{}, p.Eq(p.Col("participants", "entry_id"), p.Col("calendar_entries", "entry_id")))
	q := s.DB.WithContext(ctx).Model(&Participant{}).Clauses(clause.From{Joins: []clause.Join{join}}).
		Select("calendar_entries.entry_id", "cid", "epoch", "start_ms", "end_ms").
		Where(p.Fields{"uid": p.UID(ctx), "active": true}).Where(p.Eq(p.Col("calendar_entries", "entry_status"), "active")).
		Where(p.Lt("start_ms", end)).Where(p.Gt("end_ms", start)).
		Order(p.Asc("start_ms")).Order(p.Asc("calendar_entries.entry_id"))
	rows, err := q.Rows()
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var row struct {
			EntryID string `gorm:"column:entry_id"`
			CID     string `gorm:"column:cid"`
			Epoch   int64
			StartMS int64 `gorm:"column:start_ms"`
			EndMS   int64 `gorm:"column:end_ms"`
		}
		if err := q.ScanRows(rows, &row); err != nil {
			return err
		}
		id, cid, epoch, from, to := row.EntryID, row.CID, row.Epoch, row.StartMS, row.EndMS
		if live[cid] != epoch {
			continue
		}
		for _, x := range page {
			if x.ScheduleId != id && x.Appointment.StartTime < to && x.Appointment.EndTime > from && len(x.ConflictIds) < 100 {
				x.ConflictIds = append(x.ConflictIds, id)
			}
		}
	}
	return rows.Err()
}
