package writequeue

import (
	"crypto/sha256"
	"sync"
	"time"

	p "qingbook/internal/platform"
)

// Admission is an overload guard, never an idempotency or delivery record.
// All producers see the same partition backlog at the next successful probe.
// Each also reserves its own in-flight and newly acknowledged commands while
// the probe is in flight. Per-conversation counts are local soft limits.
type admission struct {
	sync.Mutex
	partitions                              int
	limit, lag, inflight, completed, before int64
	partitionLimit, conversationLimit       int64
	maxAge                                  time.Duration
	validUntil                              time.Time
	heads                                   map[int32]head
	budgets                                 map[int32]*partitionBudget
}

type head struct {
	next  int64
	since time.Time
}

type reservation struct {
	cid       string
	partition int32
	started   time.Time
}

type accepted struct {
	cid       string
	started   time.Time
	offset    int64
	completed int64
}

type partitionBudget struct {
	next, lag, inflight, unsampled int64
	conversations                  map[string]int
	accepted                       []accepted
	// A sampled log end is exclusive. As long as next < end, an
	// unacknowledged record was present by the time of that sample.
	windows   []head
	oldest    time.Time
	sampledAt time.Time
}

func (a *admission) budget(part int32) *partitionBudget {
	if a.budgets == nil {
		a.budgets = make(map[int32]*partitionBudget)
	}
	b := a.budgets[part]
	if b == nil {
		b = &partitionBudget{conversations: make(map[string]int)}
		a.budgets[part] = b
	}
	return b
}

// Keep a separate head-stall clock, which resets even on a single commit.
// Age, in contrast, also detects a progressing but falling-behind partition.
func (a *admission) stalled(now time.Time, pending map[int32]int64) time.Duration {
	var longest time.Duration
	heads := make(map[int32]head, len(pending))
	for part, next := range pending {
		h, seen := a.heads[part]
		if !seen || h.next != next {
			h = head{next: next, since: now}
		}
		heads[part] = h
		longest = max(longest, now.Sub(h.since))
	}
	a.heads = heads
	return longest
}

func (a *admission) reserve(cid string) (reservation, int, error) {
	if !p.ValidID(cid) {
		return reservation{}, 0, p.Invalid
	}
	key := sha256.Sum256([]byte(cid))
	a.Lock()
	defer a.Unlock()
	now := time.Now()
	if a.partitions < 1 || !now.Before(a.validUntil) {
		return reservation{}, 0, p.Unavailable
	}
	if a.lag >= a.limit || a.inflight+(a.completed-a.before) >= a.limit-a.lag {
		return reservation{}, 0, p.Limited
	}
	part := partition(key[:], a.partitions)
	b := a.budget(part)
	switch {
	case a.maxAge > 0 && b.age(now) >= a.maxAge:
		p.Count("write_queue_age_backpressure")
		return reservation{}, 0, p.Limited
	case a.partitionLimit > 0 && b.inflight+b.unsampled >= a.partitionLimit-b.lag:
		p.Count("write_queue_partition_backpressure")
		return reservation{}, 0, p.Limited
	case a.conversationLimit > 0 && int64(b.conversations[cid]) >= a.conversationLimit:
		p.Count("write_queue_conversation_backpressure")
		return reservation{}, 0, p.Limited
	}
	b.conversations[cid]++
	b.inflight++
	a.inflight++
	p.Gauges.WithLabelValues("write_queue_inflight").Inc()
	return reservation{cid: cid, partition: part, started: now}, a.partitions, nil
}

// An ambiguous callback (-1) remains charged through the next probe. A
// successful publish stays charged to its conversation until the sampled
// group position advances past the assigned offset. Failed encodes and
// explicit local buffer rejections release their reservation immediately.
func (a *admission) finish(r reservation, submitted bool, offset int64) {
	a.Lock()
	defer a.Unlock()
	b := a.budget(r.partition)
	b.inflight--
	a.inflight--
	if submitted {
		a.completed++
		seen := r.started.Before(b.sampledAt) && b.covered(offset)
		if seen {
			// A callback can arrive after the probe has already seen this
			// record in the log. Do not charge the same command twice.
			a.before++
		} else {
			b.unsampled++
		}
		if seen && offset < b.next {
			b.release(r.cid)
		} else {
			b.accepted = append(b.accepted, accepted{r.cid, r.started, offset, a.completed})
			b.observe(r.started)
		}
	} else {
		b.release(r.cid)
	}
	p.Gauges.WithLabelValues("write_queue_inflight").Dec()
}

// The broker only supplies a committed position for non-empty partitions.
// With zero lag, retain concurrent ACKs until the next complete probe.
func (b *partitionBudget) covered(offset int64) bool {
	return b.lag > 0 && offset >= 0 && offset < b.next+b.lag
}

func (b *partitionBudget) release(cid string) {
	b.conversations[cid]--
	if b.conversations[cid] == 0 {
		delete(b.conversations, cid)
	}
}

func (b *partitionBudget) observe(t time.Time) {
	if b.oldest.IsZero() || t.Before(b.oldest) {
		b.oldest = t
	}
}

func (b *partitionBudget) age(now time.Time) time.Duration {
	if b.oldest.IsZero() {
		return 0
	}
	return max(0, now.Sub(b.oldest))
}

// Use both local ACK timestamps and broker watermark history. The latter is
// a lower bound for records from other publishers or before process startup.
// It needs no payload reads or extra Kafka permissions. No identity is
// exported in metrics, and both the ledger and history shrink as offsets move.
func (b *partitionBudget) sample(now time.Time, before, next, lag int64) time.Duration {
	b.next, b.lag, b.unsampled, b.oldest = next, lag, 0, time.Time{}
	b.sampledAt = now
	if lag == 0 {
		b.windows = nil
	} else {
		for len(b.windows) > 0 && b.windows[0].next <= next {
			b.windows = b.windows[1:]
		}
		end := next + lag
		if len(b.windows) == 0 || end > b.windows[len(b.windows)-1].next {
			b.windows = append(b.windows, head{next: end, since: now})
		}
		b.observe(b.windows[0].since)
	}
	pending := b.accepted[:0]
	for _, cmd := range b.accepted {
		if cmd.completed > before && !b.covered(cmd.offset) {
			b.unsampled++
		} else if lag == 0 || cmd.offset < next {
			b.release(cmd.cid)
			continue
		}
		pending = append(pending, cmd)
		b.observe(cmd.started)
	}
	clear(b.accepted[len(pending):])
	b.accepted = pending
	return b.age(now)
}
