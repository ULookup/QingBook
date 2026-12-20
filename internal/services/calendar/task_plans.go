package calendar

import (
	"context"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	pb "qingbook/internal/services/calendar/proto"
)

// Only Assistant can stage a private task plan. It uses the same source,
// original session, group policy, cancellation and expiry checks as events.
func (s *Service) StageActivityTasks(ctx context.Context, d *pb.TaskSuggestions) (*pb.PlanPreview, error) {
	if !p.ValidID(d.OperationId) || !p.ValidID(d.ActivityId) || d.ExpectedVersion < 1 || d.GroupVersion < 1 ||
		len(d.MessageIds) < 1 || len(d.MessageIds) > 20 || len(d.Items) > 20 {
		return nil, p.Invalid
	}
	for _, item := range d.Items {
		if !validTask(item) {
			return nil, p.Invalid
		}
	}
	return s.createPlan(ctx, d.RequestDigest, &pb.PlanPreview{
		Kind: "tasks", OperationId: d.OperationId, ConversationId: d.ConversationId, MembershipEpoch: d.MembershipEpoch,
		Original: &pb.Schedule{ScheduleId: d.ActivityId, Version: d.ExpectedVersion}, TaskCandidates: d.Items,
		GroupVersion: d.GroupVersion, MessageIds: d.MessageIds,
	})
}

func (s *Service) checkTaskTarget(ctx context.Context, v *pb.PlanPreview) error {
	x, err := scopedActivity(ctx, s.DB.WithContext(ctx), target(v, v.Original.GetScheduleId()), 0)
	if err != nil {
		return err
	}
	if !isOrganizer(ctx, x, v.MembershipEpoch) {
		return p.Forbidden
	}
	if x.Appointment.StartTime <= p.Now() || x.Version != v.Original.GetVersion() {
		return planStale
	}
	return nil
}

// Verify private data before opening the write transaction. A committed
// replay resolves to the public board only, never the old private sources.
func (s *Service) checkTaskPlan(ctx context.Context, r *pb.TaskPublish) error {
	row, err := findPlan(ctx, s.DB.WithContext(ctx), r.PreviewId)
	if err != nil {
		return err
	}
	if row.Kind != "tasks" || row.CID != r.ConversationId || row.Epoch != r.MembershipEpoch {
		return p.Missing
	}
	if row.State == "confirmed" {
		if row.Decision != p.Digest(r) {
			return p.Duplicate
		}
		return nil
	}
	v, err := s.pending(ctx, row)
	if err != nil {
		return err
	}
	if v.Original.GetScheduleId() != r.ActivityId || v.Original.GetVersion() != r.ExpectedVersion || len(r.Items) > len(v.TaskCandidates) {
		return p.Invalid
	}
	return nil
}

// All selected items and the receipt commit together. There is no automatic
// publish path through ConfirmPlan and no second use under a fresh command ID.
func consumeTaskPlan(ctx context.Context, tx *gorm.DB, r *pb.TaskPublish) error {
	row, err := findPlan(ctx, p.Lock(tx), r.PreviewId)
	if err != nil {
		return err
	}
	if row.Kind != "tasks" || row.State != "pending" || row.Version != 1 {
		return p.Conflict
	}
	if row.ExpiresAt <= p.Now() {
		return planExpired
	}
	return tx.Model(row).Updates(p.Fields{"state": "confirmed", "result_id": r.ActivityId, "decision": p.Digest(r), "draft": nil, "origin": ""}).Error
}
