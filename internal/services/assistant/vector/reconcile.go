package vector

import (
	"context"
	"encoding/hex"
	"net/http"
	"time"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant/memory"
)

// Reconciliation works in both directions. The daily inventory jobs repair
// missing points. This sweep handles orphan points after a snapshot restore
// or a late write whose worker crashed before processing the response.
// The collection must be dedicated to this encoder and application.
func (w *Worker) Reconcile(ctx context.Context) error {
	if w.Client == nil || !w.ready.Load() || !w.scanning.TryLock() {
		return nil
	}
	defer w.scanning.Unlock()
	if time.Now().Before(w.nextScan) {
		return nil
	}
	for range 16 {
		points, next, err := w.Client.page(ctx, w.offset)
		if err != nil {
			if err == p.Missing {
				w.ready.Store(false)
				w.offset = ""
			}
			return err
		}
		if len(points) > 0 {
			if err = w.queueOrphans(ctx, points); err != nil {
				return err
			}
		}
		w.offset = next
		if next == "" {
			w.nextScan = time.Now().Add(24 * time.Hour)
			return nil
		}
	}
	return nil
}

func (c *Client) page(ctx context.Context, offset string) ([]string, string, error) {
	const limit = 256
	in := p.Fields{"with_vector": false, "with_payload": true, "limit": limit}
	if offset != "" {
		in["offset"] = offset
	}
	var result struct {
		Points []point `json:"points"`
		Next   string  `json:"next_page_offset"`
	}
	if err := c.call(ctx, http.MethodPost, c.collection+"/points/scroll", in, &result); err != nil {
		return nil, "", err
	}
	if result.Points == nil || len(result.Points) > limit || result.Next != "" && (result.Next == offset || (point{ID: result.Next}).key() == "") {
		return nil, "", p.Unavailable
	}
	ids := make([]string, 0, len(result.Points))
	for _, v := range result.Points {
		k := v.key()
		// Fail closed if the operator pointed at an unrelated collection.
		if data, err := hex.DecodeString(v.Payload.Owner); k == "" || v.Payload.Epoch < 1 || err != nil || len(data) != 32 {
			return nil, "", p.Conflict
		}
		ids = append(ids, k)
	}
	return ids, result.Next, nil
}

func (w *Worker) queueOrphans(ctx context.Context, ids []string) error {
	return w.DB.Write(ctx, func(tx *gorm.DB) error {
		var known []string
		if err := tx.Model(&memory.Fact{}).Where(p.Fields{"fact_id": ids}).Pluck("fact_id", &known).Error; err != nil {
			return err
		}
		current := make(map[string]bool, len(known))
		for _, id := range known {
			current[id] = true
		}
		var tombstones []memory.Job
		for _, id := range ids {
			if !current[id] {
				// IDs are immutable and facts commit before vector creation.
				// Never trust the payload to supply an account or identity.
				tombstones = append(tombstones, memory.Job{ID: id, Kind: memory.Remove, Due: p.Now()})
			}
		}
		if len(tombstones) == 0 {
			return nil
		}
		return p.InsertOnce(tx, &tombstones)
	})
}
