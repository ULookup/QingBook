package memory

import (
	"context"
	"time"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
)

// Only Auth can match the scoped digest against active logins. No chat
// text, reusable credential or session identifier is retained here.
func QueueLearning(tx *gorm.DB, state Policy, seq, configVersion int64, thread, op, session string) error {
	if !state.Enabled || seq <= 0 || session == "" {
		return nil
	}
	return tx.Create(&Job{ID: p.CommandKey(state.UID, Learn, op), Kind: Learn, UID: state.UID, Epoch: state.Version, Sequence: seq, ConfigVersion: configVersion,
		Thread: thread, Operation: op, Origin: p.CommandKey(state.UID, "assistant-learning", session), Due: p.Now()}).Error
}

func Claim(ctx context.Context, db *p.DB, kinds ...string) (*Job, error) {
	var j Job
	err := db.Write(ctx, func(tx *gorm.DB) error {
		now := p.Now()
		if err := p.SkipLocked(tx).Where(p.Fields{"kind": kinds}).Where(p.Lte("due_at", now)).
			Order(p.Asc("due_at")).Order(p.Asc("job_id")).Limit(1).Find(&j).Error; err != nil {
			return err
		}
		if j.ID == "" {
			return nil
		}
		j.Lease = p.Random(16)
		j.Due = now + (time.Minute).Milliseconds()
		j.Attempts++
		return tx.Model(&j).Select("lease", "due_at", "attempts").Updates(&j).Error
	})
	if err != nil || j.ID == "" {
		return nil, err
	}
	return &j, nil
}

func (j Job) claimed(tx *gorm.DB) *gorm.DB {
	return tx.Where(p.Fields{"job_id": j.ID, "lease": j.Lease, "kind": j.Kind, "uid": j.UID})
}

// Live is used both before sending content and after the external request.
func (j Job) Live(tx *gorm.DB) (bool, error) {
	var row Job
	err := j.claimed(tx).Select("job_id").Where(p.Gt("due_at", p.Now())).Limit(1).Find(&row).Error
	return row.ID != "", err
}

func (j Job) Complete(tx *gorm.DB) error {
	return j.claimed(tx).Delete(&Job{}).Error
}

func (j Job) Retry(tx *gorm.DB) error {
	if j.Kind == Learn && j.Attempts >= 5 {
		p.Count("ai_memory_extraction_exhausted")
		return j.Complete(tx)
	}
	delay := []time.Duration{5 * time.Second, 30 * time.Second, 2 * time.Minute, 5 * time.Minute, 15 * time.Minute}
	next := p.Now() + delay[min(len(delay), j.Attempts)-1].Milliseconds()
	return j.claimed(tx).Model(&Job{}).Updates(p.Fields{"lease": "", "due_at": next}).Error
}

// Keep the index job as a compact inventory. Reconciliation checks the
// immutable point once per day and can rebuild an empty collection in place.
func (j Job) Indexed(tx *gorm.DB) error {
	return j.claimed(tx).Model(&Job{}).Updates(p.Fields{"lease": "", "attempts": 1, "due_at": p.Now() + (24 * time.Hour).Milliseconds()}).Error
}
