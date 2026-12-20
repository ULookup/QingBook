package memory

import (
	"slices"
	"sort"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant/personal"
)

// Save is part of the answer commit or leased extraction commit. The caller
// holds the policy lock and has verified the source operation and generation.
func (s *Policy) Save(tx *gorm.DB, seq int64, thread, op string, at int64, facts []personal.Fact) ([]Fact, error) {
	if !s.Enabled || len(facts) == 0 {
		return nil, nil
	}
	byField := make(map[string]Fact)
	var all []Fact
	if err := tx.Where(p.Fields{"uid": s.UID, "epoch": s.Version}).
		Order(p.Asc("expires_at")).Order(p.Asc("fact_id")).Find(&all).Error; err != nil {
		return nil, err
	}
	for _, f := range all {
		byField[f.Field] = f
	}
	var saved []Fact
	var old []string
	now := p.Now()
	for _, input := range facts {
		if len(saved) == 3 {
			break
		}
		if !s.accepts(input.Key, seq) || !p.ValidText(input.Key, 240) || !p.ValidText(input.Topic, 40) || !p.ValidText(input.Text, 512) {
			continue
		}
		prev, ok := byField[input.Key]
		if ok && prev.LastSeq >= seq {
			// A slower statement can support the identical value in another
			// thread. Never let it overwrite a later change, even on retry.
			if prev.LastSeq > seq && prev.Text == input.Text && prev.ExpiresAt > now {
				saved = append(saved, prev)
			}
			continue
		}
		f := prev
		if !ok || prev.Text != input.Text || prev.ExpiresAt <= now {
			if ok {
				old = append(old, prev.ID)
			}
			f = Fact{ID: p.Random(16), UID: s.UID, Epoch: s.Version, Version: seq, Field: input.Key, Topic: input.Topic, Text: input.Text}
		}
		f.LastSeq, f.UpdatedAt = seq, max(f.UpdatedAt, at)
		f.ExpiresAt = f.UpdatedAt + Lifetime.Milliseconds()
		byField[input.Key] = f
		saved = append(saved, f)
	}
	var evicted []Fact
	for _, f := range all {
		if len(byField) <= Limit {
			break
		}
		if !slices.ContainsFunc(saved, func(row Fact) bool { return row.Field == f.Field }) {
			evicted = append(evicted, f)
			delete(byField, f.Field)
		}
	}
	if err := s.remove(tx, evicted); err != nil {
		return nil, err
	}
	if err := retire(tx, s.UID, old); err != nil {
		return nil, err
	}
	for _, f := range saved {
		if f.Version == seq {
			if err := tx.Create(&f).Error; err != nil {
				return nil, err
			}
			// Stable point ID doubles as a durable index job. An offline
			// vector store cannot prevent learning or lexical retrieval.
			if err := tx.Create(&Job{ID: f.ID, Kind: Index, UID: f.UID, Epoch: f.Epoch, Sequence: f.Version, Due: now}).Error; err != nil {
				return nil, err
			}
		} else {
			if at > f.UpdatedAt {
				f.UpdatedAt, f.ExpiresAt = at, at+Lifetime.Milliseconds()
			}
			if err := tx.Model(&f).Select("last_seq", "updated_at", "expires_at").Updates(&f).Error; err != nil {
				return nil, err
			}
		}
		ev := Evidence{UID: s.UID, FactID: f.ID, Thread: thread, Operation: op, RecordedAt: at}
		if f.LastSeq > seq {
			// The later source in this thread already covers the field.
			if err := p.InsertOnce(tx, &ev); err != nil {
				return nil, err
			}
		} else if err := tx.Save(&ev).Error; err != nil {
			return nil, err
		}
	}
	return saved, nil
}

// When the final source goes away there is no longer a live LastSeq to
// reject a delayed retry or extraction. Preserve only that field's order.
func (s *Policy) remove(tx *gorm.DB, rows []Fact) error {
	if len(rows) == 0 {
		return nil
	}
	ids := make([]string, len(rows))
	for i, f := range rows {
		s.setCutoff("="+f.Field, f.LastSeq+1)
		ids[i] = f.ID
	}
	if err := tx.Model(s).Select("cutoffs").Updates(s).Error; err != nil {
		return err
	}
	return retire(tx, s.UID, ids)
}

func retire(tx *gorm.DB, uid string, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	key := p.Fields{"uid": uid, "fact_id": ids}
	if err := tx.Where(key).Delete(&Evidence{}).Error; err != nil {
		return err
	}
	if err := tx.Where(key).Delete(&Fact{}).Error; err != nil {
		return err
	}
	jobs := p.Fields{"uid": uid, "job_id": ids, "kind": Index}
	// A never-claimed point was never disclosed to the encoder or index.
	// Otherwise preserve a tombstone until external deletion is acknowledged.
	if err := tx.Where(jobs).Where(p.Fields{"attempts": 0}).Delete(&Job{}).Error; err != nil {
		return err
	}
	// When a write is in flight, invalidate its lease now but leave deletion
	// due at the old lease deadline. This also covers a timed-out upsert
	// whose HTTP response was lost after the index accepted the request.
	if err := tx.Model(&Job{}).Where(jobs).Where(p.Fields{"lease": ""}).
		Updates(p.Fields{"kind": Remove, "due_at": p.Now(), "attempts": 0}).Error; err != nil {
		return err
	}
	return tx.Model(&Job{}).Where(jobs).Updates(p.Fields{"kind": Remove, "lease": "", "attempts": 0}).Error
}

func ClearThread(tx *gorm.DB, uid, thread string) error {
	state, err := Lock(tx, uid)
	if err != nil {
		return err
	}
	if err := tx.Where(p.Fields{"uid": uid, "thread_id": thread, "kind": Learn}).Delete(&Job{}).Error; err != nil {
		return err
	}
	key := p.Fields{"uid": uid, "thread_id": thread}
	var ids []string
	if err := tx.Model(&Evidence{}).Where(key).Pluck("fact_id", &ids).Error; err != nil {
		return err
	}
	if len(ids) == 0 {
		return nil
	}
	if err := tx.Where(key).Delete(&Evidence{}).Error; err != nil {
		return err
	}
	var remaining []Evidence
	if err := tx.Where(p.Fields{"uid": uid, "fact_id": ids}).Where(p.Gt("recorded_at", p.Now()-Lifetime.Milliseconds())).
		Find(&remaining).Error; err != nil {
		return err
	}
	last := map[string]int64{}
	for _, row := range remaining {
		last[row.FactID] = max(last[row.FactID], row.RecordedAt)
	}
	var removed []string
	for _, id := range ids {
		at, ok := last[id]
		if !ok {
			removed = append(removed, id)
			continue
		}
		if err := tx.Model(&Fact{}).Where(p.Fields{"uid": uid, "fact_id": id}).Updates(p.Fields{"updated_at": at, "expires_at": at + Lifetime.Milliseconds()}).Error; err != nil {
			return err
		}
	}
	if len(removed) == 0 {
		return nil
	}
	var gone []Fact
	if err := tx.Select("fact_id", "field_key", "last_seq").Where(p.Fields{"uid": uid, "fact_id": removed}).Find(&gone).Error; err != nil {
		return err
	}
	return state.remove(tx, gone)
}

// Expire checks eligibility under the same per-owner lock as an affirmation.
// The time predicate is also applied to all online reads.
func Expire(tx *gorm.DB, now int64) error {
	var batch []Fact
	if err := tx.Select("uid", "fact_id").Where(p.Lte("expires_at", now)).Order(p.Asc("expires_at")).Limit(100).Find(&batch).Error; err != nil {
		return err
	}
	sort.Slice(batch, func(i, j int) bool { return batch[i].UID < batch[j].UID })
	for len(batch) > 0 {
		uid := batch[0].UID
		state, err := Lock(tx, uid)
		if err != nil {
			return err
		}
		var ids []string
		for len(batch) > 0 && batch[0].UID == uid {
			ids = append(ids, batch[0].ID)
			batch = batch[1:]
		}
		var stale []Fact
		if err := tx.Select("fact_id", "field_key", "last_seq").Where(p.Fields{"uid": uid, "fact_id": ids}).Where(p.Lte("expires_at", now)).Find(&stale).Error; err != nil {
			return err
		}
		if err := state.remove(tx, stale); err != nil {
			return err
		}
	}
	return tx.Where(p.Lte("recorded_at", now-Lifetime.Milliseconds())).Delete(&Evidence{}).Error
}
