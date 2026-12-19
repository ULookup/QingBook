package message_test

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"

	"qingbook/internal/cache"
	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	"qingbook/internal/services/auth"
	authpb "qingbook/internal/services/auth/proto"
	"qingbook/internal/services/group"
	grouppb "qingbook/internal/services/group/proto"
	"qingbook/internal/services/message"
	messagestore "qingbook/internal/services/message-store"
	messagepb "qingbook/internal/services/message/proto"
	"qingbook/internal/writequeue"
)

// Pause after admission without a broker. Resume with the same identity the
// writer reconstructs from each record. All policy and storage calls below
// run the service implementations against separate temporary stores.
type pausedQueue struct {
	message.WriteQueue
	pending []writequeue.Command
}

func (q *pausedQueue) Enqueue(ctx context.Context, req *messagepb.Send) (writequeue.Receipt, error) {
	cmd := writequeue.Command{UID: p.UID(ctx), Send: req, CreatedAt: p.Now()}
	q.pending = append(q.pending, cmd)
	return writequeue.Receipt{CreatedAt: cmd.CreatedAt, Token: "test"}, nil
}

type queueAccounts struct {
	authpb.AuthClient
	service *auth.Service
}

func (a queueAccounts) ExistingUsers(ctx context.Context, ids *authpb.UserLookup, _ ...grpc.CallOption) (*commonpb.IDs, error) {
	return a.service.ExistingUsers(ctx, ids)
}

type queueGroup struct {
	grouppb.GroupClient
	service *group.Service
}

func (g queueGroup) CheckGroupAccess(ctx context.Context, q *commonpb.AccessQuery, _ ...grpc.CallOption) (*commonpb.Grant, error) {
	return g.service.CheckGroupAccess(ctx, q)
}

func (g queueGroup) BatchCheckGroupAccess(ctx context.Context, q *grouppb.SendAccessBatch, _ ...grpc.CallOption) (*grouppb.SendDecisions, error) {
	return g.service.BatchCheckGroupAccess(ctx, q)
}

func TestQueuedPolicyChangesBetweenAcceptanceAndCommit(t *testing.T) {
	ctx := t.Context()
	db := func(name string, models []any) *p.DB {
		d, err := p.Open(ctx, name, "", t.TempDir(), 1)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { d.Close() })
		if err := d.Migrate(ctx, models); err != nil {
			t.Fatal(err)
		}
		return d
	}
	client := func() *redis.Client {
		c := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr(), MaxRetries: -1})
		t.Cleanup(func() { c.Close() })
		return c
	}
	accounts := &auth.Service{Redis: client(), AccessTTL: time.Minute, RefreshTTL: time.Hour, Cost: 4, RegisterLimit: 10}
	cached, err := cache.New(client(), make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	groups := &group.Service{DB: db("group", group.Models), Cache: cached, MaxMembers: 2000}
	store := &messagestore.Service{DB: db("message-store", messagestore.Models), AppendBatch: 64}
	q := &pausedQueue{}
	s := &message.Service{Auth: queueAccounts{service: accounts}, Group: queueGroup{service: groups}, Queue: q}
	const cid = "g-queued"
	if err := groups.DB.Create(&group.Group{CID: cid, Name: "queued", MemberCount: 4, Version: 4}).Error; err != nil {
		t.Fatal(err)
	}
	var users []context.Context
	for i, name := range []string{"owner", "disabled", "leaving", "muted"} {
		tokens, err := accounts.Register(ctx, &authpb.Credentials{Account: name, DeviceId: "phone", Password: "test-password"})
		if err != nil {
			t.Fatal(err)
		}
		users = append(users, p.WithIdentity(ctx, p.Identity{UID: tokens.UserId, Session: tokens.SessionId, Device: "phone"}))
		m := group.Member{CID: cid, UID: tokens.UserId, Epoch: int64(i + 1), MemberRole: "member"}
		if i == 0 {
			m.MemberRole = "owner"
		}
		if err := groups.DB.Create(&m).Error; err != nil {
			t.Fatal(err)
		}
	}
	for _, i := range []int{0, 1, 2, 3, 0} {
		r := &messagepb.Send{ConversationId: cid, MembershipEpoch: int64(i + 1), ClientMsgId: p.ID("c"), Text: "queued"}
		got, err := s.EnqueueMessage(users[i], r)
		if err != nil || got.GetStatus() != "ACCEPTED" {
			t.Fatalf("admission %d failed: %v, %v", i, got, err)
		}
	}
	change := func(actor, target int, action string, version int64) {
		t.Helper()
		_, err := groups.ChangeMember(users[actor], &grouppb.MemberChange{
			ConversationId: cid, UserId: p.UID(users[target]), Action: action, MembershipEpoch: int64(actor + 1),
			ExpectedVersion: version, OperationId: p.ID("op"),
		})
		if err != nil {
			t.Fatal(action, err)
		}
	}
	if err := accounts.SetEnabled(ctx, p.UID(users[1]), false); err != nil {
		t.Fatal(err)
	}
	// An empty but reachable Redis primary is not evidence that a known
	// sender was disabled. Leave the Kafka offset pending for recovery.
	real := s.Auth
	s.Auth = queueAccounts{service: &auth.Service{Redis: client()}}
	first := q.pending[0]
	if err := s.CheckQueued([]message.QueuedCheck{{Context: first.Context(ctx), Request: first.Send}}, time.Second); p.Code(err) != "UNAVAILABLE" {
		t.Fatal("accepted send with missing account index", err)
	}
	s.Auth = real
	change(2, 2, "leave", 4)
	change(0, 3, "mute", 5)

	deliver := func(want []string) {
		t.Helper()
		checks := make([]message.QueuedCheck, len(q.pending))
		for i, cmd := range q.pending {
			checks[i] = message.QueuedCheck{Context: cmd.Context(ctx), Request: cmd.Send}
		}
		if err := s.CheckQueued(checks, time.Second); err != nil {
			t.Fatal(err)
		}
		entries := make([]messagestore.QueuedSend, len(checks))
		for i, c := range checks {
			if got := p.Code(c.Err); got != want[i] {
				t.Fatalf("decision %d got %s, want %s", i, got, want[i])
			}
			entries[i] = messagestore.QueuedSend{Context: c.Context, Request: c.Request, PolicyError: c.Err, AcceptedAt: q.pending[i].CreatedAt}
		}
		if err := store.AppendQueued(ctx, entries); err != nil {
			t.Fatal(err)
		}
	}
	deliver([]string{"OK", "NOT_FOUND", "NOT_MEMBER", "MUTED", "OK"})
	// Replay after losing the offset commit. Policy now admits previously
	// rejected records and denies a committed sender. Outcomes remain final.
	if err := accounts.SetEnabled(ctx, p.UID(users[1]), true); err != nil {
		t.Fatal(err)
	}
	change(0, 3, "unmute", 6)
	if err := accounts.SetEnabled(ctx, p.UID(users[0]), false); err != nil {
		t.Fatal(err)
	}
	deliver([]string{"NOT_FOUND", "OK", "NOT_MEMBER", "OK", "NOT_FOUND"})
	for i, want := range []string{"", "NOT_FOUND", "NOT_MEMBER", "MUTED", ""} {
		cmd := q.pending[i]
		got, err := store.InspectSend(cmd.Context(ctx), cmd.Send)
		seq := []int64{1, 0, 0, 0, 2}[i]
		if err != nil || got.FailureCode != want || got.Seq != seq || (got.Status == "FAILED") != (want != "") {
			t.Fatalf("durable result %d got %v, %v", i, got, err)
		}
	}
}
