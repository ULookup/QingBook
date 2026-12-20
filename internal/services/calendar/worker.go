package calendar

import (
	"context"
	"errors"
	"time"

	"gorm.io/gen/field"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	"qingbook/internal/rpc/account"
)

func departure() p.Fields {
	return p.Fields{"active": false, "due_at": 0, "lease_until": 0, "version": field.NewInt64("", "version").Add(1),
		"private_note": "", "remind": false, "minutes_before": 0}
}

// Only the old membership or an earlier AI policy can be invalidated.
// Projector replay after a rejoin or new grant must leave new work intact.
func (s *Service) ProjectMembership(ctx context.Context, e p.Event) error {
	if e.Kind == "group_ai.changed" && e.Version > 0 {
		return s.DB.WithContext(ctx).Model(&Plan{}).Where(p.Fields{"cid": e.CID, "state": "pending"}).
			Where(p.Gt("group_version", 0)).Where(p.Lt("group_version", e.Version)).Updates(erasePreview("invalid")).Error
	}
	if e.Kind != "member.changed" || (!e.Dissolved && (e.Departed == "" || e.Epoch <= 0)) {
		return nil
	}
	return s.DB.Write(ctx, func(tx *gorm.DB) error {
		drafts := tx.Model(&Plan{}).Where(p.Fields{"cid": e.CID, "state": "pending"})
		if !e.Dissolved {
			drafts = drafts.Where(p.Fields{"uid": e.Departed, "epoch": e.Epoch})
		}
		if err := drafts.Updates(erasePreview("invalid")).Error; err != nil {
			return err
		}
		if err := removePollMembership(tx, e); err != nil {
			return err
		}
		entries := tx.Model(&Entry{}).Where(p.Fields{"cid": e.CID}).Where(p.Gt("end_ms", e.Time)).Session(&gorm.Session{})
		if e.Dissolved {
			err := entries.Where(p.Fields{"entry_status": []string{"active", "publishing"}}).
				Updates(p.Fields{"entry_status": "cancelled", "version": field.NewInt64("", "version").Add(1)}).Error
			if err != nil {
				return err
			}
		}
		ids, err := affectedQueues(tx, e)
		if err != nil {
			return err
		}
		targets := field.ContainsSubQuery([]field.Expr{field.NewString("", "entry_id")}, entries.Select("entry_id"))
		q := tx.Model(&Participant{}).Where(p.Fields{"active": true}).Where(targets)
		if !e.Dissolved {
			q = q.Where(p.Fields{"uid": e.Departed, "epoch": e.Epoch})
		}
		res := q.Updates(departure())
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected > 0 {
			p.Add("participation_closed", int(res.RowsAffected))
		}
		return dropActivityIdentity(ctx, tx, e, ids)
	})
}

type task struct {
	id, uid                   string
	at, version, epoch, lease int64
}

// The participant row is the reminder job. Replanning changes due_at in
// the same transaction as the appointment, without a second scheduling log.
func (s *Service) claim(ctx context.Context, now int64) ([]task, error) {
	var batch []task
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		var rows []Participant
		err := p.SkipLocked(tx).Select("entry_id", "uid", "due_at", "version", "epoch").
			Where(p.Fields{"active": true}).Where(p.Gt("due_at", 0)).Where(p.Lte("due_at", now)).Where(p.Lte("lease_until", now)).
			Order(p.Asc("due_at")).Order(p.Asc("entry_id")).Order(p.Asc("uid")).Limit(128).Find(&rows).Error
		if err != nil || len(rows) == 0 {
			return err
		}
		lease := now + 30000
		keys := make([]clause.Expression, 0, len(rows))
		for _, row := range rows {
			batch = append(batch, task{id: row.EntryID, uid: row.UID, at: row.DueAt, version: row.Version, epoch: row.Epoch, lease: lease})
			keys = append(keys, clause.And(p.Eq("entry_id", row.EntryID), p.Eq("uid", row.UID)))
		}
		return tx.Model(&Participant{}).Where(clause.Or(keys...)).Update("lease_until", lease).Error
	})
	return batch, err
}

func (s *Service) deliver(ctx context.Context, t task, now int64) error {
	ctx = p.WithIdentity(ctx, p.Identity{UID: t.uid, Trace: p.Random(16)})
	x, err := get(ctx, s.DB.WithContext(ctx), t.id)
	if errors.Is(err, p.Missing) {
		return nil
	}
	if err != nil {
		return err
	}
	if !x.Joined || x.ParticipationVersion != t.version || x.ReminderTime != t.at || x.MembershipEpoch != t.epoch {
		return nil
	}
	reason := ""
	if x.Status != "active" || x.Appointment.EndTime <= now {
		reason = "expired"
	} else if err = account.Exists(ctx, s.Auth, t.uid); err != nil {
		if !errors.Is(err, p.Missing) {
			return err
		}
		reason = "disabled"
	} else if x.ConversationId != "" {
		if _, err = s.access(ctx, x.ConversationId, t.epoch, "read"); err != nil {
			switch p.Code(err) {
			case "NOT_MEMBER", "EPOCH_STALE":
				reason = "departed"
			default:
				return err // A stale grant is never a fallback.
			}
		}
	}
	return s.DB.Write(ctx, func(tx *gorm.DB) error {
		current, err := get(ctx, p.Lock(tx), t.id)
		if errors.Is(err, p.Missing) {
			return nil
		}
		if err != nil {
			return err
		}
		if x.Version != current.Version || current.Status != "active" {
			// A title-only change keeps its original due time, so release the
			// claim instead of losing that reminder.
			return tx.Model(&Participant{}).Where(p.Fields{"entry_id": t.id, "uid": t.uid, "lease_until": t.lease}).Update("lease_until", 0).Error
		}
		res := tx.Model(&Participant{}).Where(p.Fields{"entry_id": t.id, "uid": t.uid, "version": t.version,
			"active": true, "epoch": t.epoch, "due_at": t.at, "lease_until": t.lease}).Updates(p.Fields{"due_at": 0, "lease_until": 0})
		if res.Error != nil || res.RowsAffected == 0 {
			return res.Error
		}
		if reason != "" {
			p.Count("reminder_skipped_" + reason)
			return nil
		}
		if err = p.Emit(ctx, tx, p.Event{Kind: "notification.requested", Notice: "reminder", Reference: t.id, Key: t.id, Users: []string{t.uid}, Time: now, Version: x.Version}); err != nil {
			return err
		}
		p.Count("reminder_queued")
		return nil
	})
}

// RunReminders uses an explicit clock for deterministic replay and tests.
func (s *Service) RunReminders(ctx context.Context, now int64) error {
	if err := s.expireSeats(ctx, now); err != nil {
		return err
	}
	var due struct{ Total, Oldest int64 }
	dueAt := field.NewInt64("", "due_at")
	err := s.DB.WithContext(ctx).Model(&Participant{}).Clauses(p.Project(dueAt.Count().As("total"), dueAt.Min().As("oldest"))).
		Where(p.Fields{"active": true}).Where(p.Gt("due_at", 0)).Where(p.Lte("due_at", now)).Find(&due).Error
	if err != nil {
		return err
	}
	count := due.Total
	p.Gauges.WithLabelValues("reminders_due").Set(float64(count))
	age := float64(0)
	if count > 0 {
		age = float64(now-due.Oldest) / 1000
	}
	p.Gauges.WithLabelValues("reminder_age_seconds").Set(age)
	var first error
	for count > 0 && ctx.Err() == nil {
		batch, err := s.claim(ctx, now)
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			break
		}
		for _, t := range batch {
			taskCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			err = s.deliver(taskCtx, t, now)
			cancel()
			if err != nil {
				if first == nil {
					first = err
				}
				p.Count("reminder_deferred")
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
		count -= int64(len(batch))
	}
	return first
}
