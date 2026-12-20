package calendar

import (
	"context"
	"errors"

	"gorm.io/gen/field"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	pb "qingbook/internal/services/calendar/proto"
)

func isOrganizer(ctx context.Context, x *entry, epoch int64) bool {
	return p.UID(ctx) == x.OrganizerId && x.organizerEpoch == epoch
}

func releaseTasks(tx *gorm.DB, scope p.Fields, uid string) error {
	return tx.Model(&Task{}).Where(scope).Where(p.Fields{"claimant": uid, "state": "claimed"}).Updates(p.Fields{"state": "open", "claimant": "", "epoch": 0, "version": field.NewInt64("", "version").Add(1)}).Error
}

func validTask(d *pb.TaskDraft) bool {
	return d != nil && p.ValidText(d.Title, 120) && (d.Description == "" || p.ValidText(d.Description, 500))
}

func (s *Service) ListActivityTasks(ctx context.Context, r *pb.ActivityQuery) (*pb.ActivityTasks, error) {
	members, err := s.roster(ctx, r.ConversationId, r.MembershipEpoch)
	if err != nil {
		return nil, err
	}
	out := new(pb.ActivityTasks)
	err = s.DB.Snapshot(ctx, func(tx *gorm.DB) error {
		x, e := scopedActivity(ctx, tx, r, 0)
		if e != nil {
			return e
		}
		out.Frozen = x.Appointment.StartTime <= p.Now()
		out.Organizer = isOrganizer(ctx, x, r.MembershipEpoch)
		out.Version = x.Version
		var rows []Task
		if e = tx.Where(p.Fields{"entry_id": r.ActivityId}).Where(p.Ne("state", "void")).Order(p.Asc("position")).Find(&rows).Error; e != nil {
			return e
		}
		for _, row := range rows {
			if members[row.Claimant] != row.Epoch {
				row.Claimant = ""
				if row.State == "claimed" {
					row.State = "open"
				}
			}
			out.Items = append(out.Items, &pb.ActivityTask{TaskId: row.TaskID, Fields: &pb.TaskDraft{Title: row.Title, Description: row.Description}, State: row.State, Version: row.Version, ClaimantId: row.Claimant})
		}
		return nil
	})
	return out, err
}

func (s *Service) PublishActivityTasks(ctx context.Context, r *pb.TaskPublish) (*pb.ActivityTasks, error) {
	if len(r.Items) == 0 || len(r.Items) > 50 || r.ExpectedVersion <= 0 {
		return nil, p.Invalid
	}
	for _, item := range r.Items {
		if !validTask(item) {
			return nil, p.Invalid
		}
	}
	if _, err := s.access(ctx, r.ConversationId, r.MembershipEpoch, "send"); err != nil {
		return nil, err
	}
	q := &pb.ActivityQuery{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, ActivityId: r.ActivityId}
	if r.PreviewId != "" {
		if err := s.checkTaskPlan(ctx, r); err != nil {
			return nil, err
		}
	}
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "task_publish", r.OperationId, r, &commonpb.Empty{}, func() error {
			x, e := scopedActivity(ctx, p.Lock(tx), q, r.ExpectedVersion)
			if e != nil {
				return e
			}
			if !isOrganizer(ctx, x, r.MembershipEpoch) {
				return p.Forbidden
			}
			if x.Appointment.StartTime <= p.Now() {
				return closed
			}
			if r.PreviewId != "" {
				if e = consumeTaskPlan(ctx, tx, r); e != nil {
					return e
				}
			}
			var n int64
			if e = tx.Model(&Task{}).Where(p.Fields{"entry_id": r.ActivityId}).Count(&n).Error; e != nil {
				return e
			}
			if n+int64(len(r.Items)) > 100 {
				return p.Invalid
			}
			rows := make([]Task, len(r.Items))
			for i, item := range r.Items {
				rows[i] = Task{EntryID: r.ActivityId, TaskID: p.ID("task"), CID: r.ConversationId, Title: item.Title, Description: item.Description, State: "open", Version: 1, Position: int32(n) + int32(i) + 1}
			}
			if e = tx.Create(&rows).Error; e != nil {
				return e
			}
			return taskChanged(ctx, tx, q, x.Version)
		})
	})
	if err != nil {
		return nil, err
	}
	return s.ListActivityTasks(ctx, q)
}

func taskChanged(ctx context.Context, tx *gorm.DB, q *pb.ActivityQuery, v int64) error {
	return p.Emit(ctx, tx, p.Event{Kind: "activity.changed", CID: q.ConversationId, Key: q.ActivityId, Version: v})
}

func (s *Service) EditActivityTask(ctx context.Context, r *pb.TaskUpdate) (*pb.ActivityTasks, error) {
	if !validTask(r.Fields) || r.Action != "" {
		return nil, p.Invalid
	}
	return s.changeTask(ctx, r, "edit")
}

func (s *Service) ChangeTaskState(ctx context.Context, r *pb.TaskUpdate) (*pb.ActivityTasks, error) {
	if r.Fields != nil || r.Action == "edit" {
		return nil, p.Invalid
	}
	return s.changeTask(ctx, r, r.Action)
}

func (s *Service) changeTask(ctx context.Context, r *pb.TaskUpdate, action string) (*pb.ActivityTasks, error) {
	if !p.ValidID(r.TaskId) || r.ExpectedVersion <= 0 || r.TaskVersion <= 0 {
		return nil, p.Invalid
	}
	access := "send"
	if action == "release" {
		access = "read"
	}
	if _, err := s.access(ctx, r.ConversationId, r.MembershipEpoch, access); err != nil {
		return nil, err
	}
	group, err := s.Group.ListMembers(ctx, &commonpb.Scope{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch})
	if err != nil {
		return nil, err
	}
	q := &pb.ActivityQuery{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, ActivityId: r.ActivityId}
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "task_"+action, r.OperationId, r, &commonpb.Empty{}, func() error {
			x, e := scopedActivity(ctx, p.Lock(tx), q, r.ExpectedVersion)
			if e != nil {
				return e
			}
			if x.Appointment.StartTime <= p.Now() {
				return closed
			}
			var row Task
			e = p.Lock(tx).Where(p.Fields{"entry_id": r.ActivityId, "task_id": r.TaskId}).Take(&row).Error
			if errors.Is(e, gorm.ErrRecordNotFound) {
				return p.Missing
			}
			if e != nil {
				return e
			}
			if row.Version != r.TaskVersion || row.Epoch > group.MemberVersion || row.State == "void" {
				return p.Conflict
			}
			if row.State == "claimed" {
				present := false
				for _, m := range group.Members {
					if m.UserId == row.Claimant && m.MembershipEpoch == row.Epoch {
						present = true
						break
					}
				}
				if !present {
					row.State, row.Claimant, row.Epoch = "open", "", 0
				}
			}
			manager := isOrganizer(ctx, x, r.MembershipEpoch)
			mine := row.Claimant == p.UID(ctx) && row.Epoch == r.MembershipEpoch
			switch action {
			case "claim":
				if row.State != "open" {
					return p.Conflict
				}
				row.State, row.Claimant, row.Epoch = "claimed", p.UID(ctx), r.MembershipEpoch
			case "release":
				if !mine && !manager {
					return p.Forbidden
				}
				if row.State != "claimed" {
					return p.Conflict
				}
				row.State, row.Claimant, row.Epoch = "open", "", 0
			case "complete":
				if !mine {
					return p.Forbidden
				}
				if row.State != "claimed" {
					return p.Conflict
				}
				row.State = "done"
			case "remove", "edit":
				if !manager {
					return p.Forbidden
				}
				if action == "remove" {
					row.State = "void"
				} else {
					if row.State != "open" {
						return p.Conflict
					}
					row.Title, row.Description = r.Fields.Title, r.Fields.Description
				}
			default:
				return p.Invalid
			}
			row.Version++
			if e = tx.Save(&row).Error; e != nil {
				return e
			}
			return taskChanged(ctx, tx, q, x.Version)
		})
	})
	if err != nil {
		return nil, err
	}
	return s.ListActivityTasks(ctx, q)
}
