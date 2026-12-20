package calendar

import (
	"context"
	"slices"

	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	pb "qingbook/internal/services/calendar/proto"
	"qingbook/internal/services/calendar/schedule"
)

func (s *Service) CheckActivityEdit(ctx context.Context, q *pb.ActivityQuery) (*pb.Schedule, error) {
	x, err := s.GetActivity(ctx, q)
	if err != nil {
		return nil, err
	}
	if x.Status != "active" || x.Appointment.EndTime <= p.Now() {
		return nil, closed
	}
	err = s.manager(ctx, &pb.ActivityWrite{ConversationId: q.ConversationId, MembershipEpoch: q.MembershipEpoch, ActivityId: q.ActivityId, ExpectedVersion: x.Version}, "send")
	if err != nil {
		return nil, err
	}
	return x, nil
}

func target(v *pb.PlanPreview, id string) *pb.ActivityQuery {
	return &pb.ActivityQuery{ConversationId: v.ConversationId, MembershipEpoch: v.MembershipEpoch, ActivityId: id}
}

func (s *Service) countAffected(ctx context.Context, v *pb.PlanPreview) error {
	roster, err := s.Group.ListMembers(ctx, &commonpb.Scope{ConversationId: v.ConversationId, MembershipEpoch: v.MembershipEpoch})
	if err != nil {
		return err
	}
	var joined []Participant
	err = s.DB.WithContext(ctx).Select("uid", "epoch").Where(p.Fields{"entry_id": v.Original.ScheduleId, "active": true}).Find(&joined).Error
	if err != nil {
		return err
	}
	active := make(map[string]int64, len(joined))
	for _, x := range joined {
		active[x.UID] = x.Epoch
	}
	v.AffectedParticipants = 0
	for _, m := range roster.Members {
		if active[m.UserId] == m.MembershipEpoch {
			v.AffectedParticipants++
		}
	}
	return nil
}

func selectActivity(v *pb.PlanPreview, x *pb.Schedule) {
	v.Original = x
	v.Appointment = x.Appointment
	v.Missing = nil
	if x.Joined {
		v.Preferences = x.Preferences
	}
	if x.Status != "active" || x.Appointment.EndTime <= p.Now() {
		v.Missing = []string{"activity_closed"}
	}
}

func (s *Service) StageEvent(ctx context.Context, d *pb.EventDraft) (*pb.PlanPreview, error) {
	if !p.ValidID(d.OperationId) || d.GroupVersion < 1 || len(d.MessageIds) < 1 || len(d.MessageIds) > 40 ||
		schedule.ValidatePreferences(d.Preferences) != nil || (d.Kind != "save" && d.Kind != "publish" && d.Kind != "change") {
		return nil, p.Invalid
	}
	v := &pb.PlanPreview{OperationId: d.OperationId, Kind: d.Kind, ConversationId: d.ConversationId, MembershipEpoch: d.MembershipEpoch,
		GroupVersion: d.GroupVersion, MessageIds: d.MessageIds, Appointment: d.Appointment, Preferences: d.Preferences, Candidates: d.Candidates, Missing: d.Missing}
	switch {
	case d.Kind == "change":
		x, err := s.CheckActivityEdit(ctx, target(v, d.ActivityId))
		if err != nil {
			return nil, err
		}
		if x.Version != d.ExpectedVersion {
			return nil, p.Conflict
		}
		v.Original, v.Appointment, v.Missing = x, x.Appointment, []string{"changed_fields"}
		if err = s.countAffected(ctx, v); err != nil {
			return nil, err
		}
	case len(d.ActivityIds) > 0:
		for _, id := range d.ActivityIds {
			x, err := s.GetActivity(ctx, target(v, id))
			if err != nil {
				return nil, err
			}
			if !slices.Contains(d.MessageIds, x.CardMessageId) {
				return nil, p.Missing
			}
			v.Activities = append(v.Activities, x)
		}
		if d.Kind == "publish" {
			v.Kind = "inspect"
			v.Missing = []string{"existing_activity"}
		} else {
			v.Kind = "join"
			v.Missing = []string{"activity_id"}
			if len(v.Activities) == 1 {
				selectActivity(v, v.Activities[0])
			}
		}
	default:
		if len(v.Missing) == 0 && (schedule.ValidateAppointment(v.Appointment) != nil || v.Kind == "save" && v.Preferences == nil) {
			return nil, p.Invalid
		}
	}
	return s.createPlan(ctx, d.RequestDigest, v)
}

// The comparison is derived at read time. Stale selections are never
// silently rebased. A new edit must name the latest object version.
func (s *Service) refreshTarget(ctx context.Context, v *pb.PlanPreview) error {
	var latest *pb.Schedule
	var err error
	switch v.Kind {
	case "change":
		latest, err = s.CheckActivityEdit(ctx, target(v, v.Original.ScheduleId))
		if err == nil {
			err = s.countAffected(ctx, v)
		}
	case "join", "inspect":
		for i, old := range v.Activities {
			x, err := s.GetActivity(ctx, target(v, old.ScheduleId))
			if err != nil {
				return err
			}
			v.Activities[i] = x
			if v.Original.GetScheduleId() == x.ScheduleId {
				latest = x
			}
		}
	case "reschedule":
		if id := v.Original.GetScheduleId(); id != "" {
			latest, err = s.GetSchedule(ctx, &pb.ScheduleID{ScheduleId: id})
		}
	}
	if err != nil {
		return err
	}
	if latest != nil && (latest.Version != v.Original.Version || latest.Status != v.Original.Status ||
		v.Kind == "join" && (latest.Joined != v.Original.Joined || latest.ParticipationVersion != v.Original.ParticipationVersion || latest.Appointment.EndTime <= p.Now())) {
		v.Status, v.Latest, v.ChangedFields = "stale", latest, nil
		v.Missing = []string{"object_version"}
	}
	return nil
}

func setPreviewTime(v *pb.PlanPreview) error {
	a := v.Appointment
	if a == nil || a.StartTime <= 0 || a.EndTime <= a.StartTime || a.TimeZone == "" {
		return nil
	}
	loc, err := schedule.Zone(a.TimeZone)
	if err != nil {
		return err
	}
	v.SelectedTime = schedule.Slot(a.StartTime, a.EndTime, loc)
	return nil
}

func checkWallTime(in, actual *pb.TimeSlot, zone string) error {
	if in == nil {
		return nil
	}
	loc, err := schedule.Zone(zone)
	if err != nil || actual == nil {
		return p.Invalid
	}
	from, err := schedule.ParseLocal(in.LocalStart, loc)
	if err != nil || from != actual.StartTime {
		return p.Invalid
	}
	to, err := schedule.ParseLocal(in.LocalEnd, loc)
	if err != nil || to != actual.EndTime {
		return p.Invalid
	}
	return nil
}

func checkedChanges(original, changes *pb.Appointment, fields []string) (*pb.Appointment, error) {
	if changes == nil || len(fields) == 0 || len(fields) > 6 {
		return nil, p.Invalid
	}
	a := proto.CloneOf(original)
	for i, field := range fields {
		if slices.Contains(fields[:i], field) {
			return nil, p.Invalid
		}
		switch field {
		case "title":
			a.Title = changes.Title
		case "start_time":
			a.StartTime = changes.StartTime
		case "end_time":
			a.EndTime = changes.EndTime
		case "time_zone":
			a.TimeZone = changes.TimeZone
		case "location":
			a.Location = changes.Location
		case "description":
			a.Description = changes.Description
		default:
			return nil, p.Invalid
		}
	}
	if proto.Equal(a, original) {
		return nil, p.Invalid
	}
	return a, schedule.ValidateAppointment(a)
}

func (s *Service) EditPlan(ctx context.Context, r *pb.PlanEdit) (*pb.PlanPreview, error) {
	row, err := findPlan(ctx, s.DB.WithContext(ctx), r.OperationId)
	if err != nil {
		return nil, err
	}
	digest := p.Digest(r)
	if row.Version != r.ExpectedVersion {
		if row.Decision == digest && row.Version == r.ExpectedVersion+1 {
			return s.planView(ctx, row)
		}
		return nil, p.Conflict
	}
	v, err := s.pending(ctx, row)
	if err != nil {
		return nil, err
	}
	if err = s.revise(ctx, v, r); err != nil {
		return nil, err
	}
	v.Status, v.Conflicts, v.Latest = "pending", nil, nil
	if err = setPreviewTime(v); err != nil {
		return nil, err
	}
	if err = checkWallTime(r.LocalTime, v.SelectedTime, v.Appointment.GetTimeZone()); err != nil {
		return nil, err
	}
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		current, err := findPlan(ctx, p.Lock(tx), r.OperationId)
		if err != nil {
			return err
		}
		if current.State != "pending" || current.Version != r.ExpectedVersion {
			return p.Conflict
		}
		if current.ExpiresAt <= p.Now() {
			return planExpired
		}
		return updatePlan(tx, current, v, digest)
	})
	if err != nil {
		return nil, err
	}
	return v, nil
}

func (s *Service) revise(ctx context.Context, v *pb.PlanPreview, r *pb.PlanEdit) error {
	if r.Poll != nil && v.Kind != "poll" || r.SlotNumber != 0 && v.Kind != "reschedule" ||
		r.ActivityId != "" && v.Kind != "join" || len(r.ChangedFields) > 0 && v.Kind != "change" ||
		r.Preferences != nil && v.Kind != "join" && v.Kind != "save" && v.Kind != "reschedule" ||
		r.ObjectVersion != 0 && v.Kind != "join" && v.Kind != "change" {
		return p.Invalid
	}
	v.Missing = nil
	if r.Preferences != nil {
		v.Preferences = r.Preferences
	}
	switch v.Kind {
	case "join":
		if r.Appointment != nil {
			return p.Invalid
		}
		i := slices.IndexFunc(v.Activities, func(x *pb.Schedule) bool { return x.ScheduleId == r.ActivityId })
		if i < 0 {
			return p.Invalid
		}
		x := v.Activities[i]
		if x.Version != r.ObjectVersion {
			return p.Conflict
		}
		if x.Status != "active" || x.Appointment.EndTime <= p.Now() {
			return closed
		}
		if v.Original.GetJoined() && r.Preferences == nil {
			v.Preferences = nil
		}
		selectActivity(v, x)
	case "save", "publish":
		if v.Kind == "save" && v.Preferences == nil {
			return p.Invalid
		}
		if v.PollId != "" && (r.Appointment.GetStartTime() != v.Appointment.StartTime || r.Appointment.GetEndTime() != v.Appointment.EndTime || r.Appointment.GetTimeZone() != v.Appointment.TimeZone) {
			return p.Invalid
		}
		v.Appointment = r.Appointment
	case "change":
		if v.Latest != nil {
			v.Original = v.Latest
		}
		if r.ObjectVersion != v.Original.Version {
			return p.Conflict
		}
		a, err := checkedChanges(v.Original.Appointment, r.Appointment, r.ChangedFields)
		if err != nil {
			return err
		}
		v.Appointment, v.ChangedFields = a, r.ChangedFields
	case "reschedule":
		if v.Status == "stale" {
			return p.Conflict
		}
		if r.Appointment != nil || r.SlotNumber < 1 || int(r.SlotNumber) > len(v.Slots) {
			return p.Invalid
		}
		slot := v.Slots[r.SlotNumber-1]
		if slot.StartTime <= p.Now() {
			return p.Conflict
		}
		v.Appointment = proto.CloneOf(v.Original.Appointment)
		v.Appointment.StartTime, v.Appointment.EndTime = slot.StartTime, slot.EndTime
	case "poll":
		if r.Poll == nil || r.Appointment != nil || r.Poll.OperationId != v.OperationId || r.Poll.ConversationId != v.ConversationId || r.Poll.MembershipEpoch != v.MembershipEpoch {
			return p.Invalid
		}
		next, err := s.pollPlan(ctx, r.Poll)
		if err != nil {
			return err
		}
		v.Poll = next.Poll
		if next.GroupVersion != 0 {
			v.GroupVersion = next.GroupVersion
		}
		return s.checkSources(ctx, v)
	default:
		return p.Invalid
	}
	if schedule.ValidateAppointment(v.Appointment) != nil || schedule.ValidatePreferences(v.Preferences) != nil {
		return p.Invalid
	}
	return nil
}
