package vector

import (
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant/memory"
)

func testWorker(t *testing.T, db *p.DB, encoder, points http.HandlerFunc) *Worker {
	t.Helper()
	client := vectorClient(t, encoder, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.RequestURI() {
		case "GET " + testCollection:
			_, _ = io.WriteString(w, schema)
		case "PUT " + testCollection + "/index?wait=true":
			_, _ = io.WriteString(w, completed)
		default:
			points(w, r)
		}
	})
	return &Worker{DB: db, Client: client}
}

func vectorJob(t *testing.T, db *p.DB, id string) memory.Job {
	t.Helper()
	var job memory.Job
	checkError(t, db.Where(p.Fields{"job_id": id}).Limit(1).Find(&job).Error)
	return job
}

func makeDue(t *testing.T, db *p.DB, id string) {
	t.Helper()
	res := db.Model(&memory.Job{}).Where(p.Fields{"job_id": id}).Update("due_at", p.Now()-1)
	checkError(t, res.Error)
	if res.RowsAffected != 1 {
		t.Fatal("expected one durable vector job")
	}
}

func TestVectorSyncRetriesAndRepairs(t *testing.T) {
	var encodes, writes, erases atomic.Int32
	var present atomic.Bool
	db, ctx := openDatabase(t, ""), t.Context()
	f := addPreference(t, db, "alice", "我平时不吃辣")
	worker := testWorker(t, db, func(w http.ResponseWriter, r *http.Request) {
		expectVectorRequest(t, r, "POST", "/embed", p.Fields{"inputs": []string{f.Text}, "normalize": true})
		if encodes.Add(1) == 1 {
			http.Error(w, "private encoder failure", http.StatusServiceUnavailable)
			return
		}
		_ = json.NewEncoder(w).Encode([][]float32{testEmbedding()})
	}, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.RequestURI() {
		case "GET " + testCollection + "/points/" + f.ID:
			if !present.Load() {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(p.Fields{"status": "ok", "result": point{ID: f.ID, Payload: owner(f.UID, f.Epoch)}})
		case "PUT " + testCollection + "/points?wait=true":
			present.Store(true)
			if writes.Add(1) == 1 {
				// The write committed but its acknowledgement was lost.
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			_, _ = io.WriteString(w, completed)
		case "POST " + testCollection + "/points/delete?wait=true":
			expectVectorRequest(t, r, "POST", testCollection+"/points/delete?wait=true", p.Fields{"points": []string{f.ID}})
			if erases.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			present.Store(false)
			_, _ = io.WriteString(w, completed)
		default:
			t.Error("unexpected points operation")
		}
	})

	retry := func(kind string, attempt int) {
		t.Helper()
		if err := worker.Sync(ctx); err != p.Unavailable {
			t.Fatal("unexpected sync failure", err)
		}
		j := vectorJob(t, db, f.ID)
		if j.Kind != kind || j.Lease != "" || j.Attempts != attempt || j.Due <= p.Now() {
			t.Fatal("failed job was lost or not backed off")
		}
		checkError(t, worker.Sync(ctx))
		if vectorJob(t, db, f.ID).Attempts != attempt {
			t.Fatal("worker ignored retry deadline")
		}
		makeDue(t, db, f.ID)
	}
	retry(memory.Index, 1)
	retry(memory.Index, 2)
	checkError(t, worker.Sync(ctx))
	j := vectorJob(t, db, f.ID)
	if j.Kind != memory.Index || j.Lease != "" || j.Due <= p.Now() || encodes.Load() != 2 || writes.Load() != 1 {
		t.Fatal("retry did not reconcile the committed write")
	}
	// A missing point discovered by the daily sweep must be rebuilt.
	present.Store(false)
	makeDue(t, db, f.ID)
	checkError(t, worker.Sync(ctx))
	if !present.Load() || writes.Load() != 2 || encodes.Load() != 3 {
		t.Fatal("missing point was not repaired")
	}
	disable(t, db, f.UID)
	retry(memory.Remove, 1)
	checkError(t, worker.Sync(ctx))
	if present.Load() || erases.Load() != 2 || vectorJob(t, db, f.ID).ID != "" || encodes.Load() != 3 {
		t.Fatal("deletion not durably retried after revocation")
	}
}

func TestVectorSyncRevocationInFlight(t *testing.T) {
	for _, phase := range []string{"encoding", "writing", "lost write response", "late write after deletion"} {
		t.Run(phase, func(t *testing.T) {
			started, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			var paused atomic.Bool
			pause := func() {
				if paused.CompareAndSwap(false, true) {
					close(started)
					<-release
				}
			}
			db, ctx := openDatabase(t, ""), t.Context()
			old := addPreference(t, db, "alice", "我平时不吃辣")
			var oldPresent, newPresent atomic.Bool
			var writes, erases atomic.Int32
			worker := testWorker(t, db, func(w http.ResponseWriter, r *http.Request) {
				if phase == "encoding" {
					pause()
				}
				_ = json.NewEncoder(w).Encode([][]float32{testEmbedding()})
			}, func(w http.ResponseWriter, r *http.Request) {
				switch r.Method + " " + r.URL.RequestURI() {
				case "PUT " + testCollection + "/points?wait=true":
					var batch struct{ Points []point }
					if json.NewDecoder(r.Body).Decode(&batch) != nil || len(batch.Points) != 1 {
						t.Error("invalid upsert")
						return
					}
					v := batch.Points[0]
					if v.ID == old.ID {
						writes.Add(1)
						if phase != "encoding" {
							pause()
						}
						oldPresent.Store(true)
						if phase == "lost write response" {
							w.WriteHeader(http.StatusBadGateway)
							return
						}
					} else {
						if v.Payload.Owner != owner(old.UID, old.Epoch).Owner || v.Payload.Epoch <= old.Epoch {
							t.Error("replacement point reused old scope")
						}
						newPresent.Store(true)
					}
				case "POST " + testCollection + "/points/delete?wait=true":
					expectVectorRequest(t, r, "POST", testCollection+"/points/delete?wait=true", p.Fields{"points": []string{old.ID}})
					erases.Add(1)
					oldPresent.Store(false)
				default:
					t.Error("unexpected points operation")
				}
				_, _ = io.WriteString(w, completed)
			})

			done := make(chan error, 1)
			go func() { done <- worker.Sync(ctx) }()
			select {
			case <-started:
			case err := <-done:
				t.Fatal("sync returned before reaching private endpoint", err)
			case <-time.After(5 * time.Second):
				t.Fatal("private endpoint not called")
			}

			// Retiring a leased write must fence the old worker immediately,
			// while retaining a removal job through the lease deadline.
			lease := vectorJob(t, db, old.ID)
			disable(t, db, old.UID)
			tombstone := vectorJob(t, db, old.ID)
			if lease.Lease == "" || tombstone.Kind != memory.Remove || tombstone.Lease != "" || tombstone.Due < lease.Due {
				t.Fatal("revocation did not fence and retain leased point")
			}
			replacement := addPreference(t, db, old.UID, "我只吃微辣")
			other := Worker{DB: db, Client: worker.Client}
			checkError(t, other.Sync(ctx))
			if erases.Load() != 0 || !newPresent.Load() {
				t.Fatal("deleted an in-flight point early or lost replacement")
			}
			wantErases := int32(1)
			if phase == "late write after deletion" {
				makeDue(t, db, old.ID)
				checkError(t, other.Sync(ctx))
				if erases.Load() != 1 || vectorJob(t, db, old.ID).ID != "" {
					t.Fatal("expected first deletion before late acknowledgement")
				}
				wantErases++
			}
			unblock()
			err := <-done
			if phase == "lost write response" {
				if err != p.Unavailable || vectorJob(t, db, old.ID).Kind != memory.Remove {
					t.Fatal("lost write response overwrote the deletion job")
				}
			} else {
				checkError(t, err)
			}
			if phase != "late write after deletion" {
				makeDue(t, db, old.ID)
			}
			checkError(t, other.Sync(ctx))
			if (phase == "encoding" && writes.Load() != 0) || (phase != "encoding" && writes.Load() != 1) {
				t.Fatal("encoder result crossed the revocation fence")
			}
			if oldPresent.Load() || erases.Load() != wantErases || vectorJob(t, db, old.ID).ID != "" {
				t.Fatal("late worker resurrected a revoked point")
			}
			if !newPresent.Load() || vectorJob(t, db, replacement.ID).Kind != memory.Index {
				t.Fatal("late worker removed replacement point")
			}
		})
	}
}
