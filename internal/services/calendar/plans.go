package calendar

import (
	"context"
	"errors"
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	authpb "qingbook/internal/services/auth/proto"
	pb "qingbook/internal/services/calendar/proto"
	"qingbook/internal/services/calendar/schedule"
	messagepb "qingbook/internal/services/message/proto"
)

var (
	planExpired    = status.Error(codes.FailedPrecondition, "PLAN_EXPIRED")
	planStale      = status.Error(codes.FailedPrecondition, "AI_CONTEXT_STALE")
	planIncomplete = status.Error(codes.FailedPrecondition, "PLAN_INCOMPLETE")
)

func planKey(ctx context.Context, id string) p.Fields {
	return p.Fields{"uid": p.UID(ctx), "operation_id": id}
}

func findPlan(ctx context.Context, db *gorm.DB, id string) (*Plan, error) {
	if !p.ValidID(id) {
		return nil, p.Invalid
	}
	var row Plan
	err := db.Where(planKey(ctx, id)).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, p.Missing
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

func (s *Service) replayPlan(ctx context.Context, id, digest string) (*pb.PlanPreview, error) {
	row, err := findPlan(ctx, s.DB.WithContext(ctx), id)
	if errors.Is(err, p.Missing) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if row.Digest != digest {
		return nil, p.Duplicate
	}
	return s.planView(ctx, row)
}

// Hash the login identifier. The originating login must still be live, even
// when another device belonging to the same user opens a pending draft.
func (s *Service) checkOrigin(ctx context.Context, origin string) error {
	_, err := s.Auth.CheckDraftOrigin(ctx, &authpb.DraftOrigin{Scope: "calendar_plan", Digest: origin})
	return err
}

func (s *Service) createPlan(ctx context.Context, digest string, v *pb.PlanPreview) (*pb.PlanPreview, error) {
	if !p.ValidID(v.OperationId) || len(digest) != 64 {
		return nil, p.Invalid
	}
	v.Status, v.Version, v.CreatedAt = "pending", 1, p.Now()
	v.ExpiresAt = v.CreatedAt + 10*time.Minute.Milliseconds()
	if err := setPreviewTime(v); err != nil {
		return nil, err
	}
	origin := p.CommandKey(p.UID(ctx), "calendar_plan", p.Who(ctx).Session)
	if err := s.checkOrigin(ctx, origin); err != nil {
		return nil, err
	}
	if err := s.checkSources(ctx, v); err != nil {
		return nil, err
	}
	data, err := proto.Marshal(v)
	if err != nil {
		return nil, err
	}
	row := Plan{UID: p.UID(ctx), OperationID: v.OperationId, Kind: v.Kind, State: v.Status, Version: v.Version, Origin: origin,
		Digest: digest, CID: v.ConversationId, GroupVersion: v.GroupVersion, Epoch: v.MembershipEpoch, ExpiresAt: v.ExpiresAt, Draft: data}
	err = s.DB.WithContext(ctx).Create(&row).Error
	if p.Unique(err) {
		return s.replayPlan(ctx, v.OperationId, digest)
	}
	if err != nil {
		return nil, err
	}
	return v, nil
}

// Always check the current incarnation of both the viewer and the policy.
// A disable/re-enable cycle must not restore a pending suggestion.
func (s *Service) checkSources(ctx context.Context, v *pb.PlanPreview) error {
	if v.ConversationId == "" {
		return nil
	}
	action := "read"
	if v.Kind == "tasks" || v.Kind == "change" || v.Kind == "publish" || v.Kind == "poll" || v.Kind == "inspect" {
		action = "send"
	}
	if _, err := s.access(ctx, v.ConversationId, v.MembershipEpoch, action); err != nil {
		return err
	}
	if v.GroupVersion != 0 {
		policy, err := s.Group.GetGroupAI(ctx, &commonpb.Scope{ConversationId: v.ConversationId, MembershipEpoch: v.MembershipEpoch})
		if err != nil {
			return err
		}
		if !policy.GroupEnabled || policy.GroupVersion != v.GroupVersion {
			return planStale
		}
	}
	if len(v.MessageIds) > 0 {
		_, err := s.Message.CheckVisible(ctx, &messagepb.Targets{ConversationId: v.ConversationId, MembershipEpoch: v.MembershipEpoch, MessageIds: v.MessageIds})
		if err != nil {
			return err
		}
	}
	if v.Kind == "tasks" {
		return s.checkTaskTarget(ctx, v)
	}
	if v.Kind == "poll" {
		return s.checkInvitees(ctx, v.Poll)
	}
	return nil
}

func erasePreview(state string) p.Fields {
	return p.Fields{"state": state, "draft": nil, "origin": "", "decision": ""}
}

// Only destroy drafts on a definitive revocation, never on a transient
// dependency failure. A concurrent successful receipt is left intact.
func (s *Service) discardInvalid(ctx context.Context, row *Plan, reason error) error {
	switch p.Code(reason) {
	case "UNAUTHENTICATED", "NOT_MEMBER", "EPOCH_STALE", "NOT_FOUND", "FORBIDDEN", "AI_CONTEXT_STALE", "ACTIVITY_CLOSED", "MUTED":
		if err := s.DB.WithContext(ctx).Model(&Plan{}).Where(planKey(ctx, row.OperationID)).
			Where(p.Fields{"state": "pending", "version": row.Version}).Updates(erasePreview("invalid")).Error; err != nil {
			return err
		}
	}
	return reason
}

func (s *Service) pending(ctx context.Context, row *Plan) (*pb.PlanPreview, error) {
	if row.State == "invalid" {
		return nil, planStale
	}
	if row.State == "expired" || row.ExpiresAt <= p.Now() {
		return nil, planExpired
	}
	if row.State != "pending" {
		return nil, p.Conflict
	}
	v := new(pb.PlanPreview)
	if proto.Unmarshal(row.Draft, v) != nil || v.OperationId != row.OperationID || v.Version != row.Version || v.Kind != row.Kind {
		return nil, p.Unavailable
	}
	if err := s.checkOrigin(ctx, row.Origin); err != nil {
		return nil, s.discardInvalid(ctx, row, err)
	}
	if err := s.checkSources(ctx, v); err != nil {
		return nil, s.discardInvalid(ctx, row, err)
	}
	if err := s.refreshTarget(ctx, v); err != nil {
		return nil, s.discardInvalid(ctx, row, err)
	}
	return v, nil
}

func (s *Service) GetPlan(ctx context.Context, r *pb.PlanID) (*pb.PlanPreview, error) {
	row, err := findPlan(ctx, s.DB.WithContext(ctx), r.OperationId)
	if err != nil {
		return nil, err
	}
	if r.RequestDigest != "" && row.Digest != r.RequestDigest {
		return nil, p.Duplicate
	}
	return s.planView(ctx, row)
}

func (s *Service) planView(ctx context.Context, row *Plan) (*pb.PlanPreview, error) {
	if row.State == "invalid" {
		return nil, planStale
	}
	if row.State != "pending" {
		return s.planReceipt(ctx, row)
	}
	if row.ExpiresAt <= p.Now() {
		return &pb.PlanPreview{OperationId: row.OperationID, Status: "expired", Version: row.Version}, nil
	}
	v, err := s.pending(ctx, row)
	if err != nil {
		return nil, err
	}
	// Conflict titles and private notes never survive in draft storage.
	// Read them only if exactly these conflicts are still visible.
	if len(v.Conflicts) > 0 {
		current, err := s.CheckScheduleConflicts(ctx, &pb.CalendarQuery{FromTime: v.Appointment.StartTime, ToTime: v.Appointment.EndTime, Limit: 100, ExcludeId: v.Original.GetScheduleId()})
		if err != nil {
			return nil, err
		}
		if sameConflicts(v.Conflicts, current.Schedules) {
			v.Conflicts = current.Schedules
		} else {
			v.Conflicts = nil
		}
	}
	return v, nil
}

func (s *Service) planReceipt(ctx context.Context, row *Plan) (*pb.PlanPreview, error) {
	v := &pb.PlanPreview{OperationId: row.OperationID, Kind: row.Kind, Status: row.State, Version: row.Version, ResultId: row.ResultID}
	if row.State != "confirmed" {
		return v, nil
	}
	var err error
	if row.CID != "" {
		if _, err = s.access(ctx, row.CID, row.Epoch, "read"); err != nil {
			return nil, err
		}
		v.ConversationId, v.MembershipEpoch = row.CID, row.Epoch
	}
	switch row.Kind {
	case "poll":
		v.PollId = row.ResultID
	case "tasks":
		// Only the result reference is shared across devices.
		return v, nil
	case "join", "change", "publish":
		v.Result, err = s.GetActivity(ctx, &pb.ActivityQuery{ConversationId: row.CID, MembershipEpoch: row.Epoch, ActivityId: row.ResultID})
	default:
		v.Result, err = s.GetSchedule(ctx, &pb.ScheduleID{ScheduleId: row.ResultID})
		if errors.Is(err, p.Missing) {
			v.Result = &pb.Schedule{ScheduleId: row.ResultID, Status: "deleted"}
			err = nil
		}
	}
	return v, err
}

// The receipt and the domain write share one SQL transaction. In particular
// no second command namespace or recoverable cross-service lease is needed.
func (s *Service) ConfirmPlan(ctx context.Context, r *pb.PlanDecision) (*pb.PlanPreview, error) {
	row, err := findPlan(ctx, s.DB.WithContext(ctx), r.OperationId)
	if err != nil {
		return nil, err
	}
	if row.Version != r.ExpectedVersion {
		return nil, p.Conflict
	}
	digest := p.Digest(r)
	if row.State == "confirmed" {
		if digest != row.Decision {
			return nil, p.Duplicate
		}
		return s.planReceipt(ctx, row)
	}
	v, err := s.pending(ctx, row)
	if err != nil {
		return nil, err
	}
	if v.Status == "stale" {
		// Another device may have just committed this same preview while
		// refreshTarget was checking the changing business object.
		current, err := findPlan(ctx, s.DB.WithContext(ctx), r.OperationId)
		if err != nil {
			return nil, err
		}
		if current.State == "confirmed" {
			if current.Decision != digest {
				return nil, p.Duplicate
			}
			return s.planReceipt(ctx, current)
		}
		return v, nil
	}
	ambiguous := v.SelectedTime.GetAmbiguous() || slices.ContainsFunc(v.Poll.GetSlots(), func(slot *pb.TimeSlot) bool { return slot.Ambiguous })
	if len(v.Missing) > 0 || v.Kind == "tasks" || v.Kind == "inspect" || ambiguous && !r.ConfirmOffset {
		return nil, planIncomplete
	}
	if r.AllowConflicts && (v.Kind != "join" && v.Kind != "save" || len(v.Conflicts) == 0) {
		return nil, p.Invalid
	}
	if v.Kind != "poll" && (schedule.ValidateAppointment(v.Appointment) != nil || schedule.ValidatePreferences(v.Preferences) != nil) {
		return nil, p.Invalid
	}
	var live memberships
	if v.Kind == "save" || v.Kind == "reschedule" || v.Kind == "join" {
		live, err = s.memberships(ctx)
		if err != nil {
			return nil, err
		}
		if v.ConversationId != "" && live[v.ConversationId] != v.MembershipEpoch {
			return nil, p.Stale
		}
	}
	if v.Kind == "join" {
		if err = s.refreshSeats(ctx, target(v, v.Original.GetScheduleId())); err != nil {
			return nil, err
		}
	}
	var conflicts []*pb.Schedule
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		row, err = findPlan(ctx, p.Lock(tx), r.OperationId)
		if err != nil {
			return err
		}
		if row.Version != r.ExpectedVersion {
			return p.Conflict
		}
		if row.State == "confirmed" {
			if digest != row.Decision {
				return p.Duplicate
			}
			return nil
		}
		if row.State != "pending" {
			return p.Conflict
		}
		if row.ExpiresAt <= p.Now() {
			return planExpired
		}
		result := new(pb.ScheduleResult)
		id, err := s.applyPlan(ctx, tx, v, live, r.AllowConflicts, result)
		if errors.Is(err, errNeedsConfirmation) {
			// The shared calendar writers check conflicts before changing an
			// appointment. Commit just the reviewed conflict set as a new version.
			conflicts = result.Conflicts
			v.Conflicts = conflictRefs(conflicts)
			if v.Kind == "reschedule" {
				v.Missing = []string{"slot_number"}
			}
			return updatePlan(tx, row, v, "")
		}
		if err != nil {
			return err
		}
		row.State, row.ResultID, row.Decision = "confirmed", id, digest
		return tx.Model(row).Updates(p.Fields{"state": row.State, "result_id": id, "decision": digest, "draft": nil, "origin": ""}).Error
	})
	if err != nil {
		return nil, err
	}
	if len(conflicts) > 0 {
		v.Conflicts = conflicts
		return v, nil
	}
	if row.Kind == "publish" {
		s.tryPublish(ctx, row.ResultID)
	}
	return s.planReceipt(ctx, row)
}

func (s *Service) applyPlan(ctx context.Context, tx *gorm.DB, v *pb.PlanPreview, live memberships, allow bool, result *pb.ScheduleResult) (string, error) {
	id, version := v.Original.GetScheduleId(), v.Original.GetVersion()
	switch v.Kind {
	case "save", "reschedule":
		ref := new(pb.ScheduleID)
		err := s.writePersonal(ctx, tx, live, &pb.ScheduleWrite{ScheduleId: id, ExpectedVersion: version,
			Appointment: v.Appointment, Preferences: v.Preferences, AllowConflicts: allow}, ref, result, v.Conflicts)
		return ref.ScheduleId, err
	case "join":
		return id, s.writeParticipation(ctx, tx, live, &pb.Participation{ConversationId: v.ConversationId, MembershipEpoch: v.MembershipEpoch, ActivityId: id,
			ExpectedVersion: version, Preferences: v.Preferences, AllowConflicts: allow}, "join", result, v.Conflicts)
	case "change":
		return id, s.writeActivity(ctx, tx, &pb.ActivityWrite{ActivityId: id, ConversationId: v.ConversationId, MembershipEpoch: v.MembershipEpoch, ExpectedVersion: version, Appointment: v.Appointment}, false)
	case "poll":
		return s.insertPoll(ctx, tx, v.Poll)
	case "publish":
		if v.Appointment.EndTime <= p.Now() {
			return "", closed
		}
		id = p.ID("act")
		if v.PollId != "" {
			if err := attachActivity(ctx, tx, v, id); err != nil {
				return "", err
			}
		}
		return id, insertEntry(ctx, tx, id, v.ConversationId, v.MembershipEpoch, v.Appointment, "publishing")
	default:
		return "", p.Invalid
	}
}

func updatePlan(tx *gorm.DB, row *Plan, v *pb.PlanPreview, editDigest string) error {
	v.Version++
	v.Latest = nil
	data, err := proto.Marshal(v)
	if err != nil {
		return err
	}
	return tx.Model(row).Updates(p.Fields{"version": v.Version, "group_version": v.GroupVersion, "draft": data, "decision": editDigest}).Error
}

func (s *Service) CancelPlan(ctx context.Context, r *pb.PlanDecision) (*commonpb.Empty, error) {
	if r.AllowConflicts || r.ConfirmOffset || !p.ValidID(r.OperationId) || r.ExpectedVersion < 0 {
		return nil, p.Invalid
	}
	return &commonpb.Empty{}, s.DB.Write(ctx, func(tx *gorm.DB) error {
		if r.ExpectedVersion == 0 {
			// Reserve a tombstone when cancellation wins a race with inference.
			if err := p.InsertOnce(tx, &Plan{UID: p.UID(ctx), OperationID: r.OperationId, State: "cancelled"}); err != nil {
				return err
			}
		}
		row, err := findPlan(ctx, p.Lock(tx), r.OperationId)
		if err != nil {
			return err
		}
		justGenerated := r.ExpectedVersion == 0 && row.Version == 1
		if row.State == "confirmed" || row.Version != r.ExpectedVersion && !justGenerated {
			return p.Conflict
		}
		if row.State != "pending" {
			return nil
		}
		return tx.Model(row).Updates(erasePreview("cancelled")).Error
	})
}

func conflictRefs(items []*pb.Schedule) []*pb.Schedule {
	refs := make([]*pb.Schedule, 0, len(items))
	for _, x := range items {
		refs = append(refs, &pb.Schedule{ScheduleId: x.ScheduleId, Version: x.Version, ParticipationVersion: x.ParticipationVersion, MembershipEpoch: x.MembershipEpoch})
	}
	return refs
}

func sameConflicts(a, b []*pb.Schedule) bool {
	return slices.EqualFunc(a, b, func(x, y *pb.Schedule) bool {
		return x.ScheduleId == y.ScheduleId && x.Version == y.Version && x.ParticipationVersion == y.ParticipationVersion && x.MembershipEpoch == y.MembershipEpoch
	})
}
