package app

import (
	"context"
	"log/slog"
	"time"

	"qingbook/internal/events"
	p "qingbook/internal/platform"
)

// Kafka is the durable queue for deployed roles. Without a broker, local
// development gets low-latency updates via this bounded queue. Both a restart
// and any dropped batch trigger a full repair, independently of the relay.
func (a *Runtime) requestIndexRepair() {
	select {
	case a.repairIndex <- struct{}{}:
	default:
	}
}

// A deleted index cannot be auto-created by a bulk write. Signal the repair
// loop to check the schema and bootstrap a new generation before replay.
func (a *Runtime) indexChanges(ctx context.Context, batch []p.Event) error {
	err := a.Indexer.Handle(ctx, batch)
	if err != nil && ctx.Err() == nil {
		p.Count("search_index_failure")
		a.requestIndexRepair()
	}
	return err
}

func (a *Runtime) enqueueIndex(batch []p.Event) {
	var changes []p.Event
	for _, e := range batch {
		if e.Kind == "post.changed" || e.Kind == "conversation.changed" {
			changes = append(changes, e)
		}
	}
	if len(changes) == 0 {
		return
	}
	select {
	case a.localIndex <- changes:
	default:
		p.Count("search_local_overflow")
		a.requestIndexRepair()
	}
}

func (a *Runtime) runIndexWorkers(ctx context.Context) <-chan struct{} {
	interval := a.Config.ReconcileInterval
	// A combined process can enable the indexer programmatically after
	// loading a configuration in which search was originally disabled.
	if interval <= 0 {
		interval = 24 * time.Hour
	}
	ready := make(chan struct{})
	a.repairIndex = make(chan struct{}, 1)
	if a.Config.Kafka == "" {
		a.localIndex = make(chan []p.Event, 128)
		a.background(func() {
			select {
			case <-ctx.Done():
				return
			case <-ready:
			}
			for ctx.Err() == nil {
				select {
				case <-ctx.Done():
					return
				case batch := <-a.localIndex:
					for ctx.Err() == nil {
						task, cancel := context.WithTimeout(ctx, 30*time.Second)
						err := a.indexChanges(task, batch)
						cancel()
						if err == nil {
							break
						}
						p.Count("search_local_retry")
						events.Pause(ctx, time.Second)
					}
				}
			}
		})
	}
	a.background(func() {
		healthy := p.Gauges.WithLabelValues("search_reconcile_ok")
		healthy.Set(0)
		initialized := false
		// Probing ES is cheap. Do not carry an outage's backoff into the
		// first repair, or repeatedly scan a large database on repair errors.
		probeDelay, repairDelay := time.Second, time.Second
		for ctx.Err() == nil {
			err := a.Search.Ensure(ctx)
			probing := err != nil
			if !probing {
				probeDelay = time.Second
				if !initialized {
					close(ready)
					initialized = true
				}
				err = a.Indexer.Reconcile(ctx)
			}
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				healthy.Set(0)
				p.Count("search_reconcile_failure")
				if probing {
					slog.Warn("search index unavailable", "code", p.Code(err))
					events.Pause(ctx, probeDelay)
					probeDelay = min(2*probeDelay, 5*time.Second)
				} else {
					slog.Warn("search reconciliation failed", "code", p.Code(err))
					events.Pause(ctx, repairDelay)
					repairDelay = min(2*repairDelay, time.Minute)
				}
				continue
			}
			healthy.Set(1)
			p.Count("search_reconcile_success")
			p.Gauges.WithLabelValues("search_last_reconcile_seconds").Set(float64(time.Now().Unix()))
			repairDelay = time.Second
			select {
			case <-ctx.Done():
				return
			case <-a.repairIndex:
				// Coalesce repeated failures (including poison events). Avoid
				// continuously scanning the whole data set on a bad delivery.
				events.Pause(ctx, 10*time.Second)
			case <-time.After(interval):
			}
		}
	})
	return ready
}
