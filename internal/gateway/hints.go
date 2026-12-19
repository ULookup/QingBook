package gateway

import (
	"sync"
	"time"

	"qingbook/internal/events"
	p "qingbook/internal/platform"
)

const hintLimit = 64

type queuedHint struct {
	value events.Hint
	since time.Time
}

// Only pending conversation high-water marks are replaceable. A message for
// an offline device is recovered by scanning from its own durable cursor.
type hintQueue struct {
	ready   chan *queuedHint
	recheck chan struct{}
	mu      sync.Mutex
	heads   map[string]*queuedHint
}

func newHintQueue() hintQueue {
	return hintQueue{ready: make(chan *queuedHint, hintLimit), recheck: make(chan struct{}, 1)}
}

func (q *hintQueue) enqueue(h events.Hint) bool {
	if h.Kind == "session.changed" {
		// This signal is consumed locally. A pending signal will read the
		// current token from Auth even if more revocations arrive meanwhile.
		select {
		case q.recheck <- struct{}{}:
		default:
		}
		return true
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	head := h.Kind == "conversation.changed" && h.CID != "" && h.Seq > 0
	if head {
		if pending := q.heads[h.CID]; pending != nil {
			if h.Seq > pending.value.Seq {
				pending.value, pending.since = h, time.Now()
			}
			p.Count("ws_hint_merged")
			return true
		}
	}
	pending := &queuedHint{value: h, since: time.Now()}
	select {
	case q.ready <- pending:
		if head {
			if q.heads == nil {
				q.heads = make(map[string]*queuedHint)
			}
			q.heads[h.CID] = pending
		}
		p.Gauges.WithLabelValues("queued_hints").Inc()
		return true
	default:
		return false
	}
}

func (q *hintQueue) take(pending *queuedHint) events.Hint {
	q.mu.Lock()
	if q.heads[pending.value.CID] == pending {
		delete(q.heads, pending.value.CID)
	}
	q.mu.Unlock()
	p.Gauges.WithLabelValues("queued_hints").Dec()
	p.Observe("hint_queue_wait", time.Since(pending.since))
	return pending.value
}
