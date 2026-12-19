package group

import (
	"context"
	"time"

	p "qingbook/internal/platform"
)

// Bound entire authorization operations, including cache work and decoding,
// against a shared SQL pool. Other group business still uses the same DB.
// One-connection databases serialize both queues on a single permit.
func (s *Service) authorization(writer bool) *lookupQueue {
	s.budgets.Do(func() {
		n := max(1, s.DB.Stats().MaxOpenConnections)
		writers := max(1, n/4)
		front := make(chan struct{}, max(1, n-writers))
		back := front
		if n > 1 {
			back = make(chan struct{}, writers)
		}
		s.lookups.name, s.lookups.slots = "group_front_authorize", front
		s.writer.name, s.writer.slots = "group_writer_authorize", back
		for _, q := range []*lookupQueue{&s.lookups, &s.writer} {
			p.Gauges.WithLabelValues(q.name + "_limit").Set(float64(cap(q.slots)))
		}
	})
	if writer {
		return &s.writer
	}
	return &s.lookups
}

// Only the leader of an assembled cohort enters here. Never hold a permit
// while waiting for a previous cohort, another authorization or an RPC.
func (q *lookupQueue) acquire(ctx context.Context) (func(), error) {
	start := time.Now()
	defer func() { p.Observe(q.name+"_wait", time.Since(start)) }()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case q.slots <- struct{}{}:
	}
	if err := ctx.Err(); err != nil {
		<-q.slots
		return nil, err
	}
	inflight := p.Gauges.WithLabelValues(q.name + "_inflight")
	inflight.Inc()
	return func() {
		inflight.Dec()
		<-q.slots
	}, nil
}
