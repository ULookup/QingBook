package vector

import (
	"encoding/json"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant/memory"
)

func TestReconcileSnapshotOrphans(t *testing.T) {
	db, ctx := openDatabase(t, ""), t.Context()
	live := addPreference(t, db, "personal", "我平时不吃辣")
	orphan := p.Random(16)
	cursor := "6e75e028-baa4-4ac0-b9b5-69b540c19097"
	var scans, deletes atomic.Int32
	worker := testWorker(t, db, nil, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == testCollection+"/points/delete" {
			expectVectorRequest(t, r, "POST", testCollection+"/points/delete?wait=true", p.Fields{"points": []string{orphan}})
			deletes.Add(1)
			_, _ = io.WriteString(w, completed)
			return
		}
		body := p.Fields{"with_vector": false, "with_payload": true, "limit": 256}
		entry := point{ID: live.ID, Payload: owner(live.UID, live.Epoch)}
		var next any
		if scans.Add(1)%2 == 1 {
			next = cursor
		} else {
			body["offset"] = cursor
			entry.ID = orphan
		}
		expectVectorRequest(t, r, "POST", testCollection+"/points/scroll", body)
		_ = json.NewEncoder(w).Encode(p.Fields{"status": "ok", "result": p.Fields{"points": []point{entry}, "next_page_offset": next}})
	})
	checkError(t, worker.Reconcile(ctx))
	if scans.Load() != 0 {
		t.Fatal("inventory before schema validation")
	}
	worker.ready.Store(true)
	checkError(t, worker.Reconcile(ctx))
	checkError(t, worker.Reconcile(ctx))
	if scans.Load() != 2 || worker.offset != "" || time.Until(worker.nextScan) < 23*time.Hour {
		t.Fatal("inventory did not paginate or honor the daily cooldown")
	}
	if j := vectorJob(t, db, orphan); j.Kind != memory.Remove || j.UID != "" || j.ID != orphan {
		t.Fatal("orphan did not produce an id-only deletion")
	}
	if j := vectorJob(t, db, live.ID); j.Kind != memory.Index {
		t.Fatal("live projection replaced by deletion")
	}
	// A second replica finding the same orphan must preserve the pending delete.
	peer := &Worker{DB: db, Client: worker.Client}
	peer.ready.Store(true)
	checkError(t, peer.Reconcile(ctx))
	checkError(t, db.Model(&memory.Job{}).Where(p.Fields{"job_id": live.ID}).Update("due_at", time.Now().Add(time.Hour).UnixMilli()).Error)
	checkError(t, worker.Sync(ctx))
	if deletes.Load() != 1 || vectorJob(t, db, orphan).ID != "" {
		t.Fatal("orphan not removed exactly once")
	}
}

func TestReconcileRejectsInvalidInventory(t *testing.T) {
	db, ctx := openDatabase(t, ""), t.Context()
	id := p.Random(16)
	foreign := point{ID: id, Payload: scope{Owner: "unrelated", Epoch: 1}}
	var calls atomic.Int32
	worker := testWorker(t, db, nil, func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			_ = json.NewEncoder(w).Encode(p.Fields{"status": "ok", "result": p.Fields{"points": []point{foreign}}})
		case 2:
			_ = json.NewEncoder(w).Encode(p.Fields{"status": "ok", "result": p.Fields{"points": []point{}, "next_page_offset": id}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
	worker.ready.Store(true)
	worker.offset = id
	for _, want := range []error{p.Conflict, p.Unavailable, p.Missing} {
		if err := worker.Reconcile(ctx); err != want {
			t.Fatalf("inventory returned %v, want %v", err, want)
		}
	}
	if worker.ready.Load() || worker.offset != "" || vectorJob(t, db, id).ID != "" {
		t.Fatal("malformed pages must not authorize deletion or reuse a missing collection")
	}
}
