package events

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	p "qingbook/internal/platform"
)

type Hint struct {
	Parent   string `json:"traceparent,omitempty"`
	Kind     string `json:"kind"`
	CID      string `json:"conversation_id,omitempty"`
	Seq      int64  `json:"seq,string,omitempty"`
	Revision int64  `json:"revision,string,omitempty"`
	Time     int64  `json:"occurred_at,omitempty"`
	Trace    string `json:"trace_id,omitempty"`
}
type Bus interface {
	Subscribe(uid string, fn func(Hint)) (unsubscribe func(), err error)
	Publish(uid string, h Hint) error
	Flush(context.Context) error
	Close()
}

// MemoryBus is only used by the self-contained local runner and tests.
type MemoryBus struct {
	mu          sync.RWMutex
	subscribers map[string]map[string]func(Hint)
}

func Memory() *MemoryBus { return &MemoryBus{subscribers: map[string]map[string]func(Hint){}} }
func (b *MemoryBus) Subscribe(uid string, fn func(Hint)) (func(), error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	id := p.Random(8)
	if b.subscribers[uid] == nil {
		b.subscribers[uid] = map[string]func(Hint){}
	}
	b.subscribers[uid][id] = fn
	return func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		delete(b.subscribers[uid], id)
		if len(b.subscribers[uid]) == 0 {
			delete(b.subscribers, uid)
		}
	}, nil
}

func (b *MemoryBus) Publish(uid string, h Hint) error {
	var listeners []func(Hint)
	b.mu.RLock()
	for _, fn := range b.subscribers[uid] {
		listeners = append(listeners, fn)
	}
	b.mu.RUnlock()
	for _, fn := range listeners {
		fn(h)
	}
	return nil
}
func (b *MemoryBus) Flush(context.Context) error { return nil }
func (b *MemoryBus) Close()                      {}

type NATS struct {
	nc      *nats.Conn
	done    chan struct{}
	buckets [groupBuckets]bucketInterest
}

var errOffline = errors.New("nats offline")

func NewNATS(url string, onReconnect func()) (*NATS, error) {
	done := make(chan struct{})
	nc, e := nats.Connect(url, nats.Name("qingbook"), nats.RetryOnFailedConnect(true), nats.MaxReconnects(-1), nats.ReconnectWait(time.Second),
		nats.Timeout(2*time.Second), nats.DrainTimeout(4*time.Second), nats.ReconnectBufSize(-1),
		nats.DisconnectErrHandler(func(_ *nats.Conn, _ error) { p.Count("nats_disconnected") }),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, _ error) { p.Count("nats_error") }),
		nats.ReconnectHandler(func(conn *nats.Conn) {
			p.Count("nats_reconnected")
			if onReconnect != nil {
				// nats.go schedules this callback before its reconnect flush
				// completes. Wait for SUB commands to reach the server before
				// asking clients to catch up, just as on initial subscription.
				if conn.FlushTimeout(2*time.Second) != nil {
					p.Count("subscribe_degraded")
				}
				onReconnect()
			}
		}),
		nats.ClosedHandler(func(_ *nats.Conn) { close(done) }))
	if e != nil {
		return nil, e
	}
	return &NATS{nc: nc, done: done}, nil
}

func (b *NATS) Subscribe(uid string, fn func(Hint)) (func(), error) {
	sub, e := b.nc.Subscribe("notify.u."+uid, func(msg *nats.Msg) {
		var h Hint
		if json.Unmarshal(msg.Data, &h) == nil {
			fn(h)
		} else {
			p.Count("bad_hint")
		}
	})
	if e != nil {
		return nil, e
	}
	// Install both interests before the gateway announces sync.required.
	// One local bucket subscription may cover many per-user subscriptions.
	bucket := bucketFor(uid)
	if e = b.buckets[bucket].add(b.nc, bucket, uid, sub, fn); e != nil {
		_ = sub.Unsubscribe()
		return nil, e
	}
	// A disconnected client retains the subscription for automatic reconnect.
	// The gateway still requests a full resync when the connection comes back.
	if b.nc.FlushTimeout(600*time.Millisecond) != nil {
		p.Count("subscribe_degraded")
	}
	return func() {
		b.buckets[bucket].remove(uid, sub)
		_ = sub.Unsubscribe()
	}, nil
}

func (b *NATS) Publish(uid string, h Hint) error {
	if !b.nc.IsConnected() {
		return errOffline
	}
	body, err := json.Marshal(h)
	if err != nil {
		return err
	}
	return b.nc.Publish("notify.u."+uid, body)
}
func (b *NATS) Flush(ctx context.Context) error { return b.nc.FlushWithContext(ctx) }
func (b *NATS) Close() {
	if b.nc.Drain() != nil {
		b.nc.Close()
		return
	}
	select {
	case <-b.done:
	case <-time.After(5 * time.Second):
		b.nc.Close()
	}
}
