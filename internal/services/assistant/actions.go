package assistant

import (
	"context"
	"errors"
	"time"

	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	assistantpb "qingbook/internal/services/assistant/proto"
	calendarpb "qingbook/internal/services/calendar/proto"
)

func fillAction(a *assistantpb.AssistantAction, data []byte, lease int64) error {
	now := p.Now()
	if (a.Status == "pending" || a.Status == "confirming" && lease <= now) && a.ExpiresAt <= now {
		a.Status = "expired"
	}
	if a.Status != "pending" && a.Status != "confirming" {
		return nil
	}
	draft := new(assistantpb.AssistantAction)
	if proto.Unmarshal(data, draft) != nil || draft.ActionId != a.ActionId || draft.Kind != a.Kind {
		return p.Unavailable
	}
	a.Appointment, a.Preferences, a.Memory = draft.Appointment, draft.Preferences, draft.Memory
	return nil
}

func (a Action) view() *assistantpb.AssistantAction {
	return &assistantpb.AssistantAction{ActionId: a.ActionID, Kind: a.ActionKind, Version: a.Version, ExpiresAt: a.ExpiresAt, Status: a.ActionStatus, ResultId: a.ResultID}
}

func (s *Service) action(ctx context.Context, tx *gorm.DB, r *assistantpb.ActionDecision) (*assistantpb.AssistantAction, bool, int64, error) {
	if !p.ValidID(r.ActionId) || r.ExpectedVersion < 1 {
		return nil, false, 0, p.Invalid
	}
	var row Action
	err := p.Lock(tx).Where(p.Fields{"uid": p.UID(ctx), "action_id": r.ActionId}).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, false, 0, p.Missing
	}
	if err != nil {
		return nil, false, 0, err
	}
	a := row.view()
	if a.Version != r.ExpectedVersion {
		return nil, false, 0, p.Conflict
	}
	if err = fillAction(a, row.Draft, row.ClaimUntil); err != nil {
		return nil, false, 0, err
	}
	if a.Status == "expired" {
		return nil, false, 0, expired
	}
	return a, row.AllowConflicts, row.ClaimUntil, nil
}

func finishAction(ctx context.Context, tx *gorm.DB, a *assistantpb.AssistantAction, state, id string) error {
	a.Status, a.ResultId = state, id
	a.Appointment, a.Preferences, a.Memory = nil, nil, ""
	err := tx.Model(&Action{}).Where(p.Fields{"action_id": a.ActionId, "uid": p.UID(ctx)}).
		Updates(p.Fields{"action_status": state, "result_id": id, "draft": nil, "claim_until": 0}).Error
	if err != nil {
		return err
	}
	return p.Emit(ctx, tx, p.Event{Kind: "assistant.changed", Key: p.UID(ctx), Users: []string{p.UID(ctx)}})
}

func (s *Service) RejectAssistantAction(ctx context.Context, r *assistantpb.ActionDecision) (*commonpb.Empty, error) {
	if r.AllowConflicts {
		return nil, p.Invalid
	}
	return &commonpb.Empty{}, s.DB.Write(ctx, func(tx *gorm.DB) error {
		a, _, _, err := s.action(ctx, tx, r)
		if err != nil {
			return err
		}
		if a.Status == "rejected" {
			return nil
		}
		if a.Status != "pending" {
			return p.Conflict
		}
		return finishAction(ctx, tx, a, "rejected", "")
	})
}

var errConfirming = errors.New("another replica is confirming")

// The only schedule parameters are the persisted preview. On ambiguous RPC
// failure the signed-in owner may resume that exact decision. Calendar uses
// the action ID as a durable, private idempotency key.
func (s *Service) ConfirmAssistantAction(ctx context.Context, r *assistantpb.ActionDecision) (*assistantpb.ActionResult, error) {
	out := new(assistantpb.ActionResult)
	var claim int64
	until := time.Now().Add(2 * time.Second)
	for {
		err := s.DB.Write(ctx, func(tx *gorm.DB) error {
			a, allow, lease, err := s.action(ctx, tx, r)
			if err != nil {
				return err
			}
			out.Action = a
			if a.Status == "confirmed" {
				return nil
			}
			if a.Status == "confirming" {
				if r.AllowConflicts != allow {
					return p.Conflict
				}
				if lease > p.Now() {
					return errConfirming
				}
			} else if a.Status != "pending" {
				return p.Conflict
			}
			// Version one is the model's draft. Only a later preview has
			// actually shown the user a conflict from their own calendar.
			if a.Status == "pending" && r.AllowConflicts && a.Version == 1 {
				return p.Invalid
			}
			switch a.Kind {
			case "save_memory":
				if r.AllowConflicts {
					return p.Invalid
				}
				ref := new(assistantpb.Memory)
				if err = s.saveMemory(ctx, tx, &assistantpb.MemoryWrite{Text: a.Memory}, ref); err != nil {
					return err
				}
				return finishAction(ctx, tx, a, "confirmed", ref.MemoryId)
			case "create_schedule":
				claim = p.Now() + 15000
				return tx.Model(&Action{}).Where(p.Fields{"uid": p.UID(ctx), "action_id": a.ActionId}).
					Updates(p.Fields{"action_status": "confirming", "allow_conflicts": r.AllowConflicts, "claim_until": claim}).Error
			default:
				return p.Unavailable
			}
		})
		if !errors.Is(err, errConfirming) {
			if err != nil {
				return nil, err
			}
			break
		}
		if time.Now().After(until) {
			return nil, busy
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
	if out.Action.Status == "confirmed" {
		if out.Action.Kind == "create_schedule" {
			current, err := s.RPC.Calendar.GetSchedule(ctx, &calendarpb.ScheduleID{ScheduleId: out.Action.ResultId})
			if err == nil {
				out.Calendar = &calendarpb.ScheduleResult{Schedule: current}
			}
		}
		return out, nil
	}
	a := out.Action
	result, err := s.RPC.Calendar.CreateConfirmedSchedule(ctx, &calendarpb.ScheduleWrite{
		OperationId: a.ActionId, Appointment: a.Appointment, Preferences: a.Preferences, AllowConflicts: r.AllowConflicts,
	})
	if err != nil {
		release, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		if e := s.DB.WithContext(release).Model(&Action{}).Where(p.Fields{"action_id": a.ActionId, "claim_until": claim}).Update("claim_until", 0).Error; e != nil {
			p.Count("confirmation_release_failed")
		}
		return nil, err
	}
	out.Calendar = result
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		current, _, lease, err := s.action(ctx, tx, r)
		if err != nil {
			return err
		}
		if current.Status != "confirming" || lease != claim {
			return p.Conflict
		}
		if result.NeedsConfirmation {
			// Nothing was created. Require a new confirmation of the conflict.
			a.Status = "pending"
			a.Version++
			return tx.Model(&Action{}).Where(p.Fields{"uid": p.UID(ctx), "action_id": a.ActionId}).
				Updates(p.Fields{"action_status": "pending", "version": a.Version, "claim_until": 0}).Error
		}
		if result.GetSchedule().GetScheduleId() == "" {
			return p.Unavailable
		}
		return finishAction(ctx, tx, a, "confirmed", result.Schedule.ScheduleId)
	})
	return out, err
}
