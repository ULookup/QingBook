package group

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	grouppb "qingbook/internal/services/group/proto"
)

func holdAuthorizations(t *testing.T, q *lookupQueue) func() {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	var held []func()
	release := sync.OnceFunc(func() {
		for _, f := range held {
			f()
		}
	})
	t.Cleanup(release)
	for range cap(q.slots) {
		f, err := q.acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, f)
	}
	for _, metric := range []string{"_inflight", "_limit"} {
		if testutil.ToFloat64(p.Gauges.WithLabelValues(q.name+metric)) != float64(cap(q.slots)) {
			t.Fatal("incorrect budget metric", q.name, metric)
		}
	}
	return release
}

func TestAuthorizationBudgetsIsolateIngressAndWriter(t *testing.T) {
	s, _ := accessService(t, true)
	pool, err := s.DB.DB.DB()
	if err != nil {
		t.Fatal(err)
	}
	pool.SetMaxOpenConns(20)
	front, writer := s.authorization(false), s.authorization(true)
	if cap(front.slots) != 15 || cap(writer.slots) != 5 || front.slots == writer.slots {
		t.Fatal("incorrect pool split")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	sender := p.WithIdentity(ctx, p.Identity{UID: "u-b"})
	client := p.WithIdentity(ctx, p.Identity{UID: "u-b", Session: "s-test", Device: "phone"})
	batch := &grouppb.SendAccessBatch{ConversationId: "g-a", Senders: []*grouppb.SendAccess{{UserId: "u-b", MembershipEpoch: 2}}}
	check := &commonpb.AccessQuery{ConversationId: "g-a", MembershipEpoch: 2, Action: "send"}

	freeFront := holdAuthorizations(t, front)
	if _, err := s.BatchCheckGroupAccess(sender, batch); err != nil {
		t.Fatal("ordinary clients blocked the writer", err)
	}
	if _, err := s.CheckGroupAccess(sender, check); err != nil {
		t.Fatal("ordinary clients blocked an individual queued check", err)
	}
	short, stop := context.WithTimeout(client, 20*time.Millisecond)
	if _, err := s.BatchCheckReaders(short, batch); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("reader escaped its exhausted budget", err)
	}
	stop()
	freeFront()
	freeWriter := holdAuthorizations(t, writer)
	if _, err := s.CheckGroupAccess(client, check); err != nil {
		t.Fatal("writer blocked ordinary sender", err)
	}
	if _, err := s.BatchCheckReaders(client, batch); err != nil {
		t.Fatal("writer blocked readers", err)
	}
	short, stop = context.WithTimeout(sender, 20*time.Millisecond)
	if _, err := s.BatchCheckGroupAccess(short, batch); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("writer escaped its exhausted budget", err)
	}
	stop()
	freeWriter()
	for _, q := range []*lookupQueue{front, writer} {
		if len(q.slots) != 0 || testutil.ToFloat64(p.Gauges.WithLabelValues(q.name+"_inflight")) != 0 {
			t.Fatal("leaked authorization permit", q.name)
		}
	}
}

func TestSingleConnectionCoalescingAndCancellation(t *testing.T) {
	s, _ := accessService(t, false)
	q, writer := s.authorization(false), s.authorization(true)
	if cap(q.slots) != 1 || q.slots != writer.slots {
		t.Fatal("one physical connection requires a shared permit")
	}
	release := holdAuthorizations(t, writer)
	query := &commonpb.AccessQuery{ConversationId: "g-a", MembershipEpoch: 2, Action: "read"}
	call := func(ctx context.Context) <-chan error {
		done := make(chan error, 1)
		go func() { _, err := s.CheckGroupAccess(ctx, query); done <- err }()
		return done
	}
	waitFor := func(started bool, callers int) {
		t.Helper()
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			q.Lock()
			tail := q.tail["g-a"]
			found := tail != nil && tail.started == started && tail.callers == callers
			q.Unlock()
			if found {
				return
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatal("checks blocked before joining a cohort")
	}
	ctx := identity(t, "u-b")
	first := call(ctx)
	waitFor(true, 1)
	cancelled, cancel := context.WithCancel(ctx)
	leader := call(cancelled)
	waitFor(false, 1)
	follower := call(ctx)
	waitFor(false, 2)
	cancel()
	select {
	case err := <-leader:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancelled leader remained behind the occupied permit")
	}
	release()
	for _, result := range []<-chan error{first, follower} {
		select {
		case err := <-result:
			if err != nil {
				t.Fatal("one cancellation aborted a different request", err)
			}
		case <-time.After(time.Second):
			t.Fatal("single-connection authorization deadlocked")
		}
	}
	if len(q.slots) != 0 {
		t.Fatal("shared permit leaked")
	}
}
