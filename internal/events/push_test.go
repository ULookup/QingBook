package events

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc"
	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	grouppb "qingbook/internal/services/group/proto"
)

type memberSource struct {
	grouppb.GroupClient
	lookups int
}

func (g *memberSource) ListMemberIDs(_ context.Context, cid *commonpb.ConversationID, _ ...grpc.CallOption) (*commonpb.IDs, error) {
	g.lookups++
	users := make([]string, 2000)
	for i := range users {
		users[i] = fmt.Sprintf("u-%d", i)
	}
	return &commonpb.IDs{UserIds: users}, nil
}

type countingBus struct {
	t *testing.T
	Bus
	published, flushed, outstanding int
	offline                         bool
	disconnects                     int
}

func (b *countingBus) Publish(_ string, h Hint) error {
	b.published++
	if b.published <= b.disconnects {
		return errOffline
	}
	if b.offline {
		return errors.New("test bus offline")
	}
	b.outstanding++
	if b.outstanding > fanoutLimit || h.Seq != 7 || h.Kind != "conversation.changed" {
		b.t.Fatal("unbounded fanout or stale hint")
	}
	return nil
}

func TestReconnectGraceAppliesOnlyToFreshHints(t *testing.T) {
	bus := &countingBus{t: t, disconnects: 3}
	s := Push{Bus: bus}
	updates := map[target]Hint{
		{uid: "reader"}: {Seq: 7, Kind: "conversation.changed", Time: p.Now()},
	}
	if err := s.send(t.Context(), updates); err != nil || bus.published != 4 || bus.flushed != 1 {
		t.Fatalf("lost hint during reconnect: attempts=%d flushes=%d err=%v", bus.published, bus.flushed, err)
	}
	bus.published = 0
	updates[target{uid: "reader"}] = Hint{Seq: 7, Kind: "conversation.changed", Time: time.Now().Add(-time.Minute).UnixMilli()}
	if err := s.send(t.Context(), updates); !errors.Is(err, errOffline) || bus.published != 1 {
		t.Fatalf("stale hints delayed the next poll: attempts=%d err=%v", bus.published, err)
	}
}

func (b *countingBus) Flush(context.Context) error {
	b.flushed++
	b.outstanding = 0
	return nil
}

func TestPushCoalescesHeadsBeforeExpansion(t *testing.T) {
	var batch []p.Event
	for _, cid := range []string{"g-a", "g-b", "g-c"} {
		for _, seq := range []int64{2, 7, 4, 7} {
			batch = append(batch, p.Event{Kind: "conversation.changed", CID: cid, Seq: seq})
		}
	}
	group := &memberSource{}
	bus := &countingBus{t: t}
	s := Push{Group: group, Bus: bus}
	if err := s.Process(t.Context(), batch); err != nil {
		t.Fatal(err)
	}
	if group.lookups != 3 || bus.published != 6000 || bus.flushed != 2 || bus.outstanding != 0 {
		t.Fatalf("%d lookups, %d publishes, %d flushes, %d pending", group.lookups, bus.published, bus.flushed, bus.outstanding)
	}
	// A disconnected bus gets a bounded retry budget for the entire poll.
	bus.offline = true
	bus.published = 0
	if err := s.Process(t.Context(), batch); err != nil || bus.published != 3 {
		t.Fatalf("expected one bounded degraded batch, calls %d, error %v", bus.published, err)
	}
}

func TestGroupReceiptsOnlyInvalidateReader(t *testing.T) {
	bus := Memory()
	var me, other int
	_, _ = bus.Subscribe("me", func(Hint) { me++ })
	_, _ = bus.Subscribe("other", func(Hint) { other++ })
	s := Push{Bus: bus}
	err := s.Process(t.Context(), []p.Event{
		{Kind: "receipt.changed", CID: "g-a", Users: []string{"me"}},
		{Kind: "receipt.changed", CID: "g-a", Users: []string{"me"}},
	})
	if err != nil || me != 1 || other != 0 {
		t.Fatalf("me=%d, other=%d, err=%v", me, other, err)
	}
}
