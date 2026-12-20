package vector

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant/memory"
)

// Worker only needs the assistant database and private encoder / Qdrant
// endpoints. It cannot obtain chat model credentials or serve client RPCs.
type Worker struct {
	DB       *p.DB
	Client   *Client
	ready    atomic.Bool
	scanning sync.Mutex
	nextScan time.Time
	offset   string
}

func (w *Worker) Cleanup(ctx context.Context) error {
	return w.DB.Write(ctx, func(tx *gorm.DB) error { return memory.Expire(tx, p.Now()) })
}

// Sync drains at most one bounded batch. Deletions take priority even when
// embedding is unavailable. No SQL transaction spans a network call.
func (w *Worker) Sync(ctx context.Context) error {
	if w.Client == nil {
		return nil
	}
	if !w.ready.Load() {
		if err := w.Client.Ensure(ctx); err != nil {
			return err
		}
		w.ready.Store(true)
	}
	for range 32 {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		job, err := memory.Claim(ctx, w.DB, memory.Remove)
		if err == nil && job == nil {
			job, err = memory.Claim(ctx, w.DB, memory.Index)
		}
		if err != nil || job == nil {
			return err
		}
		if err = w.run(ctx, *job); err != nil {
			if errors.Is(err, p.Missing) {
				w.ready.Store(false)
			}
			if retryErr := job.Retry(w.DB.WithContext(ctx)); retryErr != nil {
				return retryErr
			}
			p.Count("ai_vector_retry")
			return err
		}
	}
	return nil
}

// Only an active lease for the same immutable fact and consent can publish.
func (w *Worker) read(ctx context.Context, j memory.Job) (memory.Fact, bool, error) {
	q := w.DB.WithContext(ctx)
	var f memory.Fact
	ok, err := j.Live(q)
	if err != nil || !ok {
		return f, false, err
	}
	state, err := memory.Read(q, j.UID)
	if err != nil || !state.Enabled || state.Version != j.Epoch {
		return f, false, err
	}
	live, err := state.Current(q, map[string]int64{j.ID: j.Sequence})
	if err != nil || !live {
		return f, false, err
	}
	err = q.Where(p.Fields{"uid": j.UID, "epoch": j.Epoch, "fact_id": j.ID, "version": j.Sequence}).
		Where(p.Gt("expires_at", p.Now())).Limit(1).Find(&f).Error
	return f, f.ID != "", err
}

func (w *Worker) run(ctx context.Context, j memory.Job) error {
	db := w.DB.WithContext(ctx)
	if j.Kind == memory.Remove {
		if err := w.Client.erase(ctx, j.ID); err != nil {
			return err
		}
		return j.Complete(db)
	}
	f, ok, err := w.read(ctx, j)
	if err != nil {
		return err
	}
	if !ok {
		return w.retired(ctx, j)
	}
	if j.Attempts > 1 {
		present, err := w.Client.exists(ctx, f)
		if err != nil {
			return err
		}
		if present {
			return j.Indexed(db)
		}
	}
	values, err := w.Client.encode(ctx, f.Text)
	if err != nil {
		return err
	}
	if _, ok, err = w.read(ctx, j); err != nil {
		return err
	}
	if !ok {
		return w.retired(ctx, j)
	}
	if err = w.Client.put(ctx, f, values); err != nil {
		return err
	}
	if _, ok, err = w.read(ctx, j); err != nil {
		return err
	}
	if !ok {
		return w.retired(ctx, j)
	}
	p.Count("ai_vector_indexed")
	return j.Indexed(db)
}

// A late write may race with a successful deletion by another worker. Never
// let it remove the replacement version or resurrect the deleted point.
func (w *Worker) retired(ctx context.Context, j memory.Job) error {
	reconcile, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	return w.DB.Write(reconcile, func(tx *gorm.DB) error {
		state, err := memory.Lock(tx, j.UID)
		if err != nil {
			return err
		}
		if state.Enabled && state.Version == j.Epoch {
			live, err := state.Current(tx, map[string]int64{j.ID: j.Sequence})
			if err != nil || live {
				return err
			}
		}
		if err = j.Complete(tx); err != nil {
			return err
		}
		return p.InsertOnce(tx, &memory.Job{ID: j.ID, UID: j.UID, Kind: memory.Remove, Epoch: j.Epoch, Due: p.Now()})
	})
}
