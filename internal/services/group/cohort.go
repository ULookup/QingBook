package group

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
)

// New checks may wait for an in-flight query, but must not share its result.
// Join only a batch whose SQL has not started. This differs from singleflight:
// a client arriving after removal cannot receive an older in-flight grant.
type lookupQueue struct {
	sync.Mutex
	name  string
	slots chan struct{}
	tail  map[string]*lookup
}

type lookup struct {
	started bool
	callers int
	waiting int
	cancel  context.CancelFunc
	users   map[string]struct{}
	done    chan struct{}
	grants  map[string]*commonpb.Grant
	err     error
}

func (s *Service) lookupOne(ctx context.Context, q *lookupQueue, cid, uid string) (*commonpb.Grant, error) {
	q.Lock()
	if q.tail == nil {
		q.tail = make(map[string]*lookup)
	}
	prev := q.tail[cid]
	if prev != nil && !prev.started {
		if prev.callers >= 128 {
			q.Unlock()
			// Overflow still goes through the same bounded authorization pool.
			rows, err := s.currentGrants(ctx, q, cid, []string{uid})
			return rows[uid], err
		}
		prev.callers++
		prev.waiting++
		prev.users[uid] = struct{}{}
		q.Unlock()
		return q.await(ctx, prev, uid)
	}
	current := &lookup{started: prev == nil, callers: 1, waiting: 1, users: map[string]struct{}{uid: {}}, done: make(chan struct{}), err: p.Unavailable}
	q.tail[cid] = current
	q.Unlock()
	if prev == nil {
		// A lone request needs neither an extra goroutine nor a batching delay.
		s.runLookup(ctx, q, cid, current, nil)
		return current.grants[uid], current.err
	}
	// The next cohort must survive its creator's cancellation while peers
	// still need the lookup. Waiting callers never occupy a SQL permit.
	go s.runLookup(context.WithoutCancel(ctx), q, cid, current, prev.done)
	return q.await(ctx, current, uid)
}

func (q *lookupQueue) await(ctx context.Context, current *lookup, uid string) (*commonpb.Grant, error) {
	select {
	case <-ctx.Done():
		q.Lock()
		current.waiting--
		if current.waiting == 0 && current.cancel != nil {
			current.cancel()
		}
		q.Unlock()
		return nil, ctx.Err()
	case <-current.done:
		return current.grants[uid], current.err
	}
}

func (s *Service) runLookup(ctx context.Context, q *lookupQueue, cid string, current *lookup, prev <-chan struct{}) {
	defer func() {
		q.Lock()
		if q.tail[cid] == current {
			delete(q.tail, cid)
		}
		close(current.done)
		q.Unlock()
	}()
	if prev != nil {
		<-prev
	}
	query, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if prev != nil {
		q.Lock()
		current.started = true
		current.cancel = cancel
		active := current.waiting
		q.Unlock()
		if active == 0 {
			current.err = context.Canceled
			return
		}
	}
	if current.callers > 1 {
		p.Add("group_access_coalesced", current.callers-1)
	}
	current.grants, current.err = s.currentGrants(query, q, cid, slices.Collect(maps.Keys(current.users)))
	if query.Err() != nil {
		current.err = query.Err()
	}
}
