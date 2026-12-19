package message

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	authpb "qingbook/internal/services/auth/proto"
	grouppb "qingbook/internal/services/group/proto"
	messagepb "qingbook/internal/services/message/proto"
)

type batchAccounts struct {
	authpb.AuthClient
	calls   int
	senders []string
	failure error
}

func (a *batchAccounts) ExistingUsers(_ context.Context, in *authpb.UserLookup, _ ...grpc.CallOption) (*commonpb.IDs, error) {
	a.calls++
	a.senders = in.UserIds
	return &commonpb.IDs{UserIds: []string{"u-a", "u-b"}}, a.failure
}

type batchGroups struct {
	grouppb.GroupClient
	mu      sync.Mutex
	calls   int
	batches int
	checked int
	blocked bool
}

func (g *batchGroups) BatchCheckGroupAccess(ctx context.Context, in *grouppb.SendAccessBatch, _ ...grpc.CallOption) (*grouppb.SendDecisions, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.batches++
	g.checked += len(in.Senders)
	if p.UID(ctx) != in.Senders[0].UserId {
		return nil, p.Forbidden
	}
	out := &grouppb.SendDecisions{ConversationId: in.ConversationId}
	for _, sender := range in.Senders {
		result := grouppb.SendDecision_ALLOW
		if sender.MembershipEpoch != 2 {
			result = grouppb.SendDecision_EPOCH_STALE
		} else if sender.UserId == "u-b" || g.blocked {
			result = grouppb.SendDecision_NOT_MEMBER
		}
		out.Decisions = append(out.Decisions, &grouppb.SendDecision{Sender: sender, Result: result})
	}
	return out, nil
}

func (g *batchGroups) CheckGroupAccess(ctx context.Context, in *commonpb.AccessQuery, _ ...grpc.CallOption) (*commonpb.Grant, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.calls++
	switch {
	case in.MembershipEpoch != 2:
		return nil, p.Stale
	case len(in.MentionIds) != 0:
		return nil, p.Invalid
	case p.UID(ctx) == "u-b" || g.blocked:
		return nil, p.NotMember
	default:
		return &commonpb.Grant{}, nil
	}
}

func TestQueuedAuthorizationScopeAndExpiry(t *testing.T) {
	accounts, groups := new(batchAccounts), new(batchGroups)
	s := &Service{Auth: accounts, Group: groups}
	item := func(uid, key string, epoch int64) QueuedCheck {
		return QueuedCheck{
			Context: p.WithIdentity(t.Context(), p.Identity{UID: uid}),
			Request: &messagepb.Send{ConversationId: "g-1", ClientMsgId: key, Text: "message", MembershipEpoch: epoch},
		}
	}
	batch := []QueuedCheck{item("u-a", "1", 2), item("u-b", "2", 2), item("u-a", "3", 2),
		item("u-a", "4", 1), item("u-a", "5", 1), item("u-b", "6", 2), item("u-off", "7", 2),
		item("u-a", "8", 2), item("u-a", "9", 2), item("u-a", "10", 2)}
	batch[7].Request.MentionIds = []string{"u-c"}
	batch[8].Request.Text = ""
	batch[9].Request.ConversationId = "g-2"
	if err := s.CheckQueued(batch, time.Second); err != nil {
		t.Fatal(err)
	}
	if accounts.calls != 1 || !slices.Equal(accounts.senders, []string{"u-a", "u-b", "u-off"}) || groups.calls != 1 || groups.batches != 2 || groups.checked != 5 {
		t.Fatalf("unexpected revalidation: accounts=%d users=%v individual=%d batches=%d senders=%d", accounts.calls, accounts.senders, groups.calls, groups.batches, groups.checked)
	}
	for i, want := range []error{nil, p.NotMember, nil, p.Stale, p.Stale, p.NotMember, p.Missing, p.Invalid, p.Invalid, nil} {
		if !errors.Is(batch[i].Err, want) {
			t.Fatalf("item %d: got %v, want %v", i, batch[i].Err, want)
		}
	}
	groups.blocked = true
	if err := s.CheckQueued(batch[:3], time.Second); err != nil || !errors.Is(batch[0].Err, p.NotMember) || !errors.Is(batch[2].Err, p.NotMember) {
		t.Fatal("grants reused across transactions")
	}
	accounts.failure = p.Unavailable
	if err := s.CheckQueued(batch, time.Second); !errors.Is(err, p.Unavailable) {
		t.Fatal("account lookup failure must keep the batch pending")
	}
	if err := s.CheckQueued([]QueuedCheck{{}}, time.Second); !errors.Is(err, p.Invalid) {
		t.Fatal("absent identity accepted", err)
	}
}

type faultyGroup struct {
	grouppb.GroupClient
	response *grouppb.SendDecisions
	err      error
}

func (g faultyGroup) BatchCheckGroupAccess(context.Context, *grouppb.SendAccessBatch, ...grpc.CallOption) (*grouppb.SendDecisions, error) {
	return g.response, g.err
}

func TestQueuedBatchFailsClosed(t *testing.T) {
	f := func(uid string, epoch int64, v grouppb.SendDecision_Result) *grouppb.SendDecision {
		return &grouppb.SendDecision{Sender: &grouppb.SendAccess{UserId: uid, MembershipEpoch: epoch}, Result: v}
	}
	ok := f("u-a", 2, grouppb.SendDecision_ALLOW)
	item := QueuedCheck{Context: p.WithIdentity(t.Context(), p.Identity{UID: "u-a"}), Request: &messagepb.Send{ConversationId: "g-1", ClientMsgId: "c", Text: "text", MembershipEpoch: 2}}
	for _, bad := range []faultyGroup{
		{err: p.Unavailable},
		{},
		{response: &grouppb.SendDecisions{ConversationId: "g-2", Decisions: []*grouppb.SendDecision{ok}}},
		{response: &grouppb.SendDecisions{ConversationId: "g-1", Decisions: []*grouppb.SendDecision{ok, ok}}},
		{response: &grouppb.SendDecisions{ConversationId: "g-1", Decisions: []*grouppb.SendDecision{nil}}},
		{response: &grouppb.SendDecisions{ConversationId: "g-1", Decisions: []*grouppb.SendDecision{f("u-a", 3, grouppb.SendDecision_ALLOW)}}},
		{response: &grouppb.SendDecisions{ConversationId: "g-1", Decisions: []*grouppb.SendDecision{f("u-b", 2, grouppb.SendDecision_ALLOW)}}},
		{response: &grouppb.SendDecisions{ConversationId: "g-1", Decisions: []*grouppb.SendDecision{f("u-a", 2, grouppb.SendDecision_UNKNOWN)}}},
	} {
		s := &Service{Auth: new(batchAccounts), Group: bad}
		if err := s.CheckQueued([]QueuedCheck{item}, time.Second); err != p.Unavailable {
			t.Fatalf("ambiguous result must abort, got %v, reply %v", err, bad.response)
		}
	}
	muted := f("u-a", 2, grouppb.SendDecision_MUTED)
	s := &Service{Auth: new(batchAccounts), Group: faultyGroup{response: &grouppb.SendDecisions{ConversationId: "g-1", Decisions: []*grouppb.SendDecision{muted}}}}
	items := []QueuedCheck{item, item}
	if err := s.CheckQueued(items, time.Second); err != nil || p.Code(items[0].Err) != "MUTED" || p.Code(items[1].Err) != "MUTED" {
		t.Fatalf("permanent rejection not propagated: %v, %v", err, items)
	}
}

// Block one group lookup until Auth observes concurrent work and fails.
// The other queued mentions must not consume the Kafka drain deadline.
type knownFailure struct {
	authpb.AuthClient
	started chan struct{}
}

func (a knownFailure) ExistingUsers(ctx context.Context, in *authpb.UserLookup, _ ...grpc.CallOption) (*commonpb.IDs, error) {
	if !in.RequireKnown {
		return nil, p.Invalid
	}
	select {
	case <-a.started:
		return nil, p.Unavailable
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type slowChecks struct {
	grouppb.GroupClient
	started chan struct{}
	once    sync.Once
	mu      sync.Mutex
	calls   int
}

func (g *slowChecks) CheckGroupAccess(ctx context.Context, _ *commonpb.AccessQuery, _ ...grpc.CallOption) (*commonpb.Grant, error) {
	g.mu.Lock()
	g.calls++
	g.mu.Unlock()
	g.once.Do(func() { close(g.started) })
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestQueuedFailureCancelsInFlightLookups(t *testing.T) {
	g := &slowChecks{started: make(chan struct{})}
	s := &Service{Auth: knownFailure{started: g.started}, Group: g}
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "u-a"})
	var batch []QueuedCheck
	for range 64 {
		batch = append(batch, QueuedCheck{Context: ctx, Request: &messagepb.Send{ConversationId: "g-1", ClientMsgId: p.ID("c"), Text: "msg", MembershipEpoch: 1, MentionIds: []string{"u-b"}}})
	}
	if err := s.CheckQueued(batch, 2*time.Second); !errors.Is(err, p.Unavailable) {
		t.Fatal("failed lookup must be retried", err)
	}
	if g.calls < 1 || g.calls > 3 {
		t.Fatalf("started %d mentions despite a failed account lookup", g.calls)
	}
}
