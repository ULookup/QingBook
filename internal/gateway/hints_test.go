package gateway

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"qingbook/internal/events"
	authpb "qingbook/internal/services/auth/proto"
)

func timeline(cid string, seq int64) events.Hint {
	return events.Hint{Kind: "conversation.changed", CID: cid, Seq: seq}
}

func TestHintQueuePreservesControlAndHighWaterMarks(t *testing.T) {
	q := newHintQueue()
	h := timeline("g-a", 11)
	h.Trace = "most-recent"
	input := []events.Hint{
		timeline("g-a", 1),
		{Kind: "member.changed", CID: "g-a", Revision: 2},
		timeline("g-b", 5),
		h,
		{Kind: "session.changed"},
		{Kind: "receipt.changed", CID: "g-a", Revision: 4},
		timeline("g-a", 3),
		{Kind: "sync.required"},
	}
	for _, v := range input {
		if !q.enqueue(v) {
			t.Fatal("unexpected overflow")
		}
	}
	want := []events.Hint{h, input[1], input[2], input[5], input[7]}
	if len(q.ready) != len(want) || len(q.recheck) != 1 {
		t.Fatal("missing control signal or wrong queue size")
	}
	for _, v := range want {
		if got := q.take(<-q.ready); got != v {
			t.Fatalf("got %+v, want %+v", got, v)
		}
	}
	if len(q.heads) != 0 {
		t.Fatal("drained entries remain in index")
	}
}

func TestHintQueueBoundedUnderLoad(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := client{hints: newHintQueue(), cancel: cancel}
	for i := range hintLimit {
		c.enqueue(timeline(fmt.Sprintf("g-%d", i), 1))
	}
	var wg sync.WaitGroup
	for i := range 64 {
		wg.Go(func() { c.enqueue(timeline("g-0", int64(i+2))) })
	}
	wg.Wait()
	c.enqueue(events.Hint{Kind: "session.changed"})
	if len(c.hints.recheck) != 1 || ctx.Err() != nil || len(c.hints.ready) != hintLimit {
		t.Fatal("merging a full queue dropped a control or disconnected the device")
	}
	c.enqueue(timeline("g-overflow", 1))
	if ctx.Err() == nil {
		t.Fatal("slow connection was not closed")
	}
	if got := c.hints.take(<-c.hints.ready); got.Seq != 65 {
		t.Fatalf("expected latest pending sequence, got %d", got.Seq)
	}
	for len(c.hints.ready) != 0 {
		c.hints.take(<-c.hints.ready)
	}
}

func TestTwoDeviceRevocationAndBatchRecovery(t *testing.T) {
	var revoked atomic.Bool
	auth := validationProbe{lookup: func(_ context.Context, tokens []string) ([]*authpb.Session, error) {
		results := make([]*authpb.Session, len(tokens))
		for i, token := range tokens {
			results[i] = session(token)
			if token == "desktop" && revoked.Load() {
				results[i] = new(authpb.Session)
			}
		}
		return results, nil
	}}
	bus := events.Memory()
	g := testGateway(t, auth, bus)
	srv := httptest.NewServer(g.Handler())
	t.Cleanup(srv.Close)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		g.Drain(ctx)
	})
	connect := func(token string) *websocket.Conn {
		t.Helper()
		ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/ws",
			http.Header{"Authorization": {"Bearer " + token}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ws.Close() })
		_ = ws.SetReadDeadline(time.Now().Add(5 * time.Second))
		var ready events.Hint
		if err = ws.ReadJSON(&ready); err != nil || ready.Kind != "sync.required" {
			t.Fatalf("missing initial synchronization: %v", err)
		}
		return ws
	}
	phone, desktop := connect("phone"), connect("desktop")
	revoked.Store(true)
	if err := bus.Publish("user", events.Hint{Kind: "session.changed"}); err != nil {
		t.Fatal(err)
	}
	if err := bus.Publish("user", timeline("g", 12)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := desktop.ReadMessage(); !websocket.IsCloseError(err, 1008) {
		t.Fatalf("revoked device received a hint or an unexpected close %v", err)
	}
	var h events.Hint
	if err := phone.ReadJSON(&h); err != nil || h != timeline("g", 12) {
		t.Fatalf("active device received %+v, err %v", h, err)
	}
	g.Resync()
	h = events.Hint{}
	if err := phone.ReadJSON(&h); err != nil || h.Kind != "sync.required" {
		t.Fatalf("missed resync signal %+v, err %v", h, err)
	}
}

type unavailableSubscriptions struct{ events.Bus }

func (unavailableSubscriptions) Subscribe(string, func(events.Hint)) (func(), error) {
	return nil, context.DeadlineExceeded
}

func TestHubDoesNotKeepBrokenSubscriptions(t *testing.T) {
	c := &client{id: "c", session: session("desktop"), hints: newHintQueue()}
	h := newHub(unavailableSubscriptions{})
	if h.attach(c) || len(h.users) != 0 {
		t.Fatal("failed subscription leaked into hub")
	}
	h.bus = events.Memory()
	if !h.attach(c) {
		t.Fatal("could not recover socket on retry")
	}
	h.detach(c)
}

type countedSubscriptions struct {
	events.Bus
	active atomic.Int64
}

func (b *countedSubscriptions) Subscribe(uid string, fn func(events.Hint)) (func(), error) {
	un, err := b.Bus.Subscribe(uid, fn)
	if err != nil {
		return nil, err
	}
	b.active.Add(1)
	return func() {
		un()
		b.active.Add(-1)
	}, nil
}

func TestConcurrentDeviceInterests(t *testing.T) {
	const accounts, devices = 1000, 1999
	bus := &countedSubscriptions{Bus: events.Memory()}
	h := newHub(bus)
	clients := make([]*client, devices)
	var wg sync.WaitGroup
	for i := range clients {
		wg.Go(func() {
			id := fmt.Sprint(i)
			c := &client{id: id, session: &authpb.Session{UserId: fmt.Sprint(i % accounts)}, hints: newHintQueue()}
			if !h.attach(c) {
				t.Error("failed to subscribe")
			}
			clients[i] = c
		})
	}
	wg.Wait()
	if bus.active.Load() != accounts || len(h.users) != accounts {
		t.Fatal("expected one subscription per local account")
	}
	for i := range accounts {
		if err := bus.Publish(fmt.Sprint(i), timeline("g", 8)); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range clients {
		wg.Go(func() {
			if len(c.hints.ready) != 1 || c.hints.take(<-c.hints.ready).Seq != 8 {
				t.Errorf("missing or duplicate hint for device %s", c.id)
			}
			h.detach(c)
		})
	}
	wg.Wait()
	if bus.active.Load() != 0 || len(h.users) != 0 {
		t.Fatal("subscriptions leaked after last devices disconnected")
	}
}
