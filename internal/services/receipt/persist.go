package receipt

import (
	"cmp"
	"context"
	"slices"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
)

type viewKey struct {
	uid   string
	epoch int64
}
type update struct {
	key     viewKey
	calls   []*viewCall
	ranges  []span
	stored  []ReadRange
	version int64
}
type span struct{ start, end int64 }

// coalesce never fills an unseen gap. Inputs may overlap across devices.
func coalesce(v []span) []span {
	slices.SortFunc(v, func(a, b span) int { return cmp.Compare(a.start, b.start) })
	out := v[:0]
	for _, r := range v {
		if n := len(out); n > 0 && r.start <= out[n-1].end+1 {
			out[n-1].end = max(out[n-1].end, r.end)
		} else {
			out = append(out, r)
		}
	}
	return out
}

// Only ranges touching a reported interval are loaded, not all the history
// between a user's earliest and most recent view.
func touched(tx *gorm.DB, cid string, updates []*update, byKey map[viewKey]*update) error {
	var predicates []clause.Expression
	for _, u := range updates {
		for _, v := range u.ranges {
			predicates = append(predicates, clause.And(p.Eq("uid", u.key.uid), p.Eq("epoch", u.key.epoch),
				p.Lte("start_seq", v.end+1), p.Gte("end_seq", v.start-1)))
		}
	}
	seen := make(map[ReadRange]bool)
	for batch := range slices.Chunk(predicates, 128) {
		var rows []ReadRange
		if err := tx.Where(p.Eq("cid", cid)).Where(clause.Or(batch...)).Find(&rows).Error; err != nil {
			return err
		}
		for _, r := range rows {
			if !seen[r] {
				u := byKey[viewKey{r.UID, r.Epoch}]
				u.stored = append(u.stored, r)
				seen[r] = true
			}
		}
	}
	return nil
}

// Retain unchanged rows. Delete and insert only the difference between the
// current disjoint intervals and their union with this batch.
func (u *update) delta(cid string) (removed, added []ReadRange) {
	previous := make(map[int64]ReadRange, len(u.stored))
	all := slices.Clone(u.ranges)
	for _, r := range u.stored {
		previous[r.StartSeq] = r
		all = append(all, span{r.StartSeq, r.EndSeq})
	}
	for _, r := range coalesce(all) {
		if old, ok := previous[r.start]; ok && old.EndSeq == r.end {
			delete(previous, r.start)
			continue
		}
		added = append(added, ReadRange{CID: cid, UID: u.key.uid, Epoch: u.key.epoch, StartSeq: r.start, EndSeq: r.end})
	}
	for _, r := range previous {
		removed = append(removed, r)
	}
	return removed, added
}

func (s *Service) persist(ctx context.Context, calls []*viewCall) error {
	cid := calls[0].req.ConversationId
	byKey := make(map[viewKey]*update)
	var updates []*update
	for _, c := range calls {
		k := viewKey{p.UID(c.ctx), c.req.MembershipEpoch}
		u := byKey[k]
		if u == nil {
			u = &update{key: k}
			byKey[k] = u
			updates = append(updates, u)
		}
		u.calls = append(u.calls, c)
		for _, r := range c.result.Ranges {
			u.ranges = append(u.ranges, span{r.Start, r.End})
		}
	}
	// All replicas insert/lock in primary-key order. One version and one
	// Outbox event per changed identity, including simultaneous devices.
	slices.SortFunc(updates, func(a, b *update) int {
		return cmp.Or(cmp.Compare(a.key.uid, b.key.uid), cmp.Compare(a.key.epoch, b.key.epoch))
	})
	var heads []ReadHead
	var keys []clause.Expression
	for _, u := range updates {
		u.ranges = coalesce(u.ranges)
		heads = append(heads, ReadHead{CID: cid, UID: u.key.uid, Epoch: u.key.epoch})
		keys = append(keys, clause.And(p.Eq("uid", u.key.uid), p.Eq("epoch", u.key.epoch)))
	}
	var changes []p.Event
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		if err := p.InsertOnce(tx, &heads); err != nil {
			return err
		}
		var current []ReadHead
		if err := p.Lock(tx).Where(p.Eq("cid", cid)).Where(clause.Or(keys...)).Order(p.Asc("uid")).Order(p.Asc("epoch")).Find(&current).Error; err != nil {
			return err
		}
		if len(current) != len(heads) {
			return p.Unavailable
		}
		for _, h := range current {
			byKey[viewKey{h.UID, h.Epoch}].version = h.Version
		}
		if err := touched(tx, cid, updates, byKey); err != nil {
			return err
		}
		var remove, insert []ReadRange
		var advances []ReadHead
		for _, u := range updates {
			old, next := u.delta(cid)
			if len(old) == 0 && len(next) == 0 {
				continue
			}
			remove = append(remove, old...)
			insert = append(insert, next...)
			u.version++
			advances = append(advances, ReadHead{CID: cid, UID: u.key.uid, Epoch: u.key.epoch, Version: u.version})
			e := p.Event{Kind: "receipt.changed", CID: cid, Version: u.version, Users: []string{u.key.uid}, Epoch: u.key.epoch}
			for _, r := range u.ranges {
				e.Ranges = append(e.Ranges, &commonpb.Span{Start: r.start, End: r.end})
			}
			changes = append(changes, p.TraceEvent(u.calls[0].ctx, e))
		}
		if len(changes) == 0 {
			return nil
		}
		for batch := range slices.Chunk(remove, 128) {
			if err := tx.Delete(&batch).Error; err != nil {
				return err
			}
		}
		if len(insert) > 0 {
			if err := tx.CreateInBatches(&insert, 128).Error; err != nil {
				return err
			}
		}
		if err := tx.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "cid"}, {Name: "uid"}, {Name: "epoch"}},
			DoUpdates: clause.AssignmentColumns([]string{"version"}),
		}).Create(&advances).Error; err != nil {
			return err
		}
		return p.EmitBatch(ctx, tx, changes)
	})
	if err != nil {
		return err
	}
	for _, u := range updates {
		for _, c := range u.calls {
			c.result.Version = u.version
			c.committed = true
		}
	}
	p.Count("view_batches")
	p.Add("view_batch_requests", len(calls))
	p.Add("view_coalesced", len(calls)-len(updates))
	p.Add("view_merged", len(changes))
	return nil
}
