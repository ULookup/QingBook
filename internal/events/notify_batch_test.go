package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/grpc"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	grouppb "qingbook/internal/services/group/proto"
)

type currentAudience struct {
	grouppb.GroupClient
	members []string
}

func (g *currentAudience) ListMemberIDs(context.Context, *commonpb.ConversationID, ...grpc.CallOption) (*commonpb.IDs, error) {
	return &commonpb.IDs{UserIds: g.members}, nil
}

func audienceOf(n int) []string {
	users := make([]string, n)
	for i := range users {
		users[i] = "u-" + strconv.Itoa(i)
	}
	return users
}

type muxBus struct {
	Bus
	direct           []string
	groups           []groupHint
	pending, flushes int
	offline          bool
}

func (b *muxBus) Publish(uid string, _ Hint) error {
	b.direct = append(b.direct, uid)
	b.pending++
	return nil
}
func (b *muxBus) publishGroup(group groupHint) error {
	b.groups = append(b.groups, group)
	if b.offline {
		return errOffline
	}
	b.pending += len(group.Users)
	return nil
}
func (b *muxBus) Flush(context.Context) error {
	if b.pending > fanoutLimit {
		panic("unbounded recipients")
	}
	b.flushes++
	b.pending = 0
	return nil
}

func TestPushLargeGroupsUseOnlyCurrentMembers(t *testing.T) {
	g := &currentAudience{members: audienceOf(2000)}
	bus := &muxBus{}
	s := Push{Group: g, Bus: bus}
	var events []p.Event
	for i := range 5 {
		cid := fmt.Sprintf("g-%d", i)
		for _, seq := range []int64{4, 1, 7, 3} {
			events = append(events, p.Event{Kind: "conversation.changed", CID: cid, Seq: seq})
		}
	}
	events = append(events, p.Event{Kind: "receipt.changed", CID: "g-0", Users: []string{"reader"}})
	if err := s.Process(t.Context(), events); err != nil {
		t.Fatal(err)
	}
	if len(bus.groups) != 5 || bus.flushes != 3 || len(bus.direct) != 1 || bus.direct[0] != "reader" {
		t.Fatalf("groups=%d flushes=%d direct=%d", len(bus.groups), bus.flushes, len(bus.direct))
	}
	for _, group := range bus.groups {
		if group.Hint.Seq != 7 || len(group.Users) != 2000 || group.Hint.Kind != "conversation.changed" {
			t.Fatal("lost high water mark or audience")
		}
	}
	// On a retry, a user who has left the group no longer gets its hints.
	g.members = g.members[1 : groupThreshold+1]
	if err := s.Process(t.Context(), events[:1]); err != nil {
		t.Fatal(err)
	}
	if len(bus.groups) != 6 || bus.groups[5].Users[0] != "u-1" {
		t.Fatal("previous audience retained")
	}
	g.members = g.members[1:]
	if err := s.Process(t.Context(), events[:1]); err != nil {
		t.Fatal(err)
	}
	if len(bus.groups) != 6 || len(bus.direct) != groupThreshold {
		t.Fatal("small group did not retain per-user publication")
	}
	g.members = audienceOf(2000)
	bus.offline = true
	if err := s.Process(t.Context(), events[:20]); err != nil || len(bus.groups) != 7 {
		t.Fatal("stale disconnected group retried beyond the first degraded flush")
	}
}

func sameBucket(uid string) string {
	for i := 0; ; i++ {
		candidate := fmt.Sprintf("other-%d", i)
		if bucketFor(candidate) == bucketFor(uid) && candidate != uid {
			return candidate
		}
	}
}

func TestBatchInterestRequiresExactRecipients(t *testing.T) {
	const uid = "u-1"
	a, b, wrong := 0, 0, 0
	sub, direct := new(nats.Subscription), new(nats.Subscription)
	i := bucketInterest{sub: sub, users: map[string][]bucketListener{
		uid: {
			{direct, func(Hint) { a++ }},
			{new(nats.Subscription), func(Hint) { b++ }},
		},
		sameBucket(uid): {{new(nats.Subscription), func(Hint) { wrong++ }}},
	}}
	call := func(h Hint, from *nats.Subscription) {
		buf, err := json.Marshal(groupHint{Hint: h, Users: []string{uid, uid}})
		if err != nil {
			t.Fatal(err)
		}
		i.receive(&nats.Msg{Data: buf, Sub: from})
	}
	h := Hint{Kind: "conversation.changed", Seq: 3, CID: "g-7"}
	call(h, sub)
	i.remove(uid, direct)
	call(h, sub)
	call(h, new(nats.Subscription))
	call(Hint{Kind: "session.changed", Seq: 4, CID: "g-7"}, sub)
	call(Hint{Kind: "conversation.changed", Seq: 5, CID: "d-1"}, sub)
	if a != 1 || b != 2 || wrong != 0 {
		t.Fatalf("recipient counts %d %d %d", a, b, wrong)
	}
}

// Use a private loopback server when the standalone NATS binary is present.
func TestNATSInterestReconnect(t *testing.T) {
	path, err := exec.LookPath("nats-server")
	if err != nil {
		t.Skip("nats-server not installed")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	port := strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
	_ = listener.Close()
	waitFor := func(ready func() bool) {
		t.Helper()
		until := time.Now().Add(8 * time.Second)
		for !ready() {
			if time.Now().After(until) {
				t.Fatal("NATS did not reach the expected state")
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	start := func() func() {
		t.Helper()
		cmd := exec.Command(path, "-a", "127.0.0.1", "-p", port)
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		stop := func() {
			if cmd.ProcessState == nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		}
		t.Cleanup(stop)
		waitFor(func() bool {
			conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
			if err != nil {
				return false
			}
			_ = conn.Close()
			return true
		})
		return stop
	}
	stop := start()
	reconnected := make(chan struct{}, 8)
	connect := func() *NATS {
		t.Helper()
		client, err := NewNATS("nats://"+addr, func() { reconnected <- struct{}{} })
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(client.Close)
		return client
	}
	publisher, a, b := connect(), connect(), connect()
	uid := "u-1"
	subscribe := func(bus *NATS, id string) (chan Hint, func()) {
		t.Helper()
		out := make(chan Hint, 8)
		un, err := bus.Subscribe(id, func(h Hint) { out <- h })
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(un)
		return out, un
	}
	a1, remove := subscribe(a, uid)
	a2, _ := subscribe(a, uid)
	b1, _ := subscribe(b, uid)
	outsider, _ := subscribe(a, sameBucket(uid))
	if a.nc.NumSubscriptions() != 4 || b.nc.NumSubscriptions() != 2 {
		t.Fatal("local bucket interest should be shared")
	}
	group := &currentAudience{members: audienceOf(2000)}
	s := Push{Bus: publisher, Group: group}
	send := func(seq int64) {
		t.Helper()
		before := publisher.nc.Stats().OutMsgs
		if err := s.Process(t.Context(), []p.Event{{Kind: "conversation.changed", CID: "g-burst", Seq: seq, Time: p.Now()}}); err != nil {
			t.Fatal(err)
		}
		if frames := publisher.nc.Stats().OutMsgs - before; frames != groupBuckets {
			t.Fatalf("sent %d frames for 2000 members", frames)
		}
	}
	check := func(in chan Hint, seq int64) {
		t.Helper()
		select {
		case h := <-in:
			if h.CID != "g-burst" || h.Seq != seq {
				t.Fatalf("unexpected hint %+v", h)
			}
		case <-time.After(4 * time.Second):
			t.Fatal("missing group hint")
		}
	}
	send(7)
	for _, ch := range []chan Hint{a1, a2, b1} {
		check(ch, 7)
	}
	stop()
	waitFor(func() bool { return !publisher.nc.IsConnected() && !a.nc.IsConnected() && !b.nc.IsConnected() })
	if err := publisher.publishGroup(groupHint{}); !errors.Is(err, errOffline) {
		t.Fatalf("disconnected publish returned %v", err)
	}
	remove()
	start()
	for range 3 {
		select {
		case <-reconnected:
		case <-time.After(8 * time.Second):
			t.Fatal("missing reconnect callback")
		}
	}
	send(8)
	check(a2, 8)
	check(b1, 8)
	// Removal from the authoritative member list takes effect without
	// changing the gateway's interests, even after a network interruption.
	group.members = group.members[2:]
	sentinel, _ := subscribe(a, "u-2")
	send(9)
	check(sentinel, 9)
	select {
	case <-a1:
		t.Fatal("old subscription received after unsubscribe")
	case <-outsider:
		t.Fatal("a non-member in the same bucket received a hint")
	case <-a2:
		t.Fatal("a former member received a hint")
	case <-b1:
		t.Fatal("a former member on the other gateway received a hint")
	case <-time.After(100 * time.Millisecond):
	}
}
