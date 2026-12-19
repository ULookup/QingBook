package group

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"

	"qingbook/internal/cache"
	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	grouppb "qingbook/internal/services/group/proto"
)

func accessService(t *testing.T, cached bool) (*Service, *miniredis.Miniredis) {
	t.Helper()
	db, err := p.Open(t.Context(), "group", "", t.TempDir(), 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if err := db.Migrate(t.Context(), Models); err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&[]Group{
		{CID: "g-a", Name: "alpha", Version: 3, MemberCount: 3},
		{CID: "g-b", Name: "beta", Version: 4, MemberCount: 1},
	}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&[]Member{
		{CID: "g-a", UID: "u-a", Epoch: 1, MemberRole: "owner"},
		{CID: "g-a", UID: "u-b", Epoch: 2, MemberRole: "member", JoinedSeq: 8},
		{CID: "g-a", UID: "u-c", Epoch: 3, MemberRole: "member", Muted: true},
		{CID: "g-b", UID: "u-b", Epoch: 4, MemberRole: "member", JoinedSeq: 40},
	}).Error; err != nil {
		t.Fatal(err)
	}
	s := &Service{DB: db, MaxMembers: 2000}
	if !cached {
		return s, nil
	}
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr(), MaxRetries: -1})
	t.Cleanup(func() { client.Close() })
	s.Cache, err = cache.New(client, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	return s, server
}

func identity(t *testing.T, uid string) context.Context {
	return p.WithIdentity(t.Context(), p.Identity{UID: uid})
}

func TestBatchGroupDecisions(t *testing.T) {
	for _, cached := range []bool{false, true} {
		s, _ := accessService(t, cached)
		ctx := identity(t, "u-b")
		req := &grouppb.SendAccessBatch{ConversationId: "g-a", Senders: []*grouppb.SendAccess{
			{UserId: "u-b", MembershipEpoch: 2},
			{UserId: "u-c", MembershipEpoch: 3},
			{UserId: "u-c", MembershipEpoch: 2},
			{UserId: "u-absent", MembershipEpoch: 1},
			{UserId: "u-a", MembershipEpoch: 1},
		}}
		got, err := s.BatchCheckGroupAccess(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		want := []grouppb.SendDecision_Result{grouppb.SendDecision_ALLOW, grouppb.SendDecision_MUTED, grouppb.SendDecision_EPOCH_STALE, grouppb.SendDecision_NOT_MEMBER, grouppb.SendDecision_ALLOW}
		if len(got.Decisions) != len(want) || got.ConversationId != "g-a" {
			t.Fatal(got)
		}
		for i, d := range got.Decisions {
			if d.Result != want[i] || d.Sender.UserId != req.Senders[i].UserId || d.Sender.MembershipEpoch != req.Senders[i].MembershipEpoch {
				t.Fatalf("wrong decision for sender %d: %v", i, d)
			}
		}
		if _, err := s.BatchCheckGroupAccess(identity(t, "u-a"), req); err != p.Invalid {
			t.Fatal("writer identity mismatch was accepted")
		}
		session := p.WithIdentity(ctx, p.Identity{UID: "u-b", Session: "s1"})
		if _, err := s.BatchCheckGroupAccess(session, req); err != p.Forbidden {
			t.Fatal("accepted client supplied batch")
		}
		readers, err := s.BatchCheckReaders(session, req)
		if err != nil || readers.Decisions[1].Result != grouppb.SendDecision_ALLOW || readers.Decisions[2].Result != grouppb.SendDecision_EPOCH_STALE || readers.Decisions[3].Result != grouppb.SendDecision_NOT_MEMBER {
			t.Fatalf("muted reader, stale epoch or outsider decision incorrect: %v, %v", readers, err)
		}
		if _, err := s.BatchCheckGroupAccess(ctx, &grouppb.SendAccessBatch{ConversationId: "g-a", Senders: []*grouppb.SendAccess{nil}}); err != p.Invalid {
			t.Fatal("nil sender accepted")
		}
		read := &grouppb.ReadScopes{Scopes: []*commonpb.Scope{
			{ConversationId: "g-b", MembershipEpoch: 4},
			{ConversationId: "g-a", MembershipEpoch: 2},
			{ConversationId: "g-b", MembershipEpoch: 4},
		}}
		view, err := s.BatchCheckGroupRead(ctx, read)
		if err != nil || len(view.Grants) != 3 || view.Grants[0].Name != "beta" || view.Grants[1].JoinedAtSeq != 8 || view.Grants[2].JoinedAtSeq != 40 {
			t.Fatalf("unexpected read grants: %v, %v", view, err)
		}
		if _, err := s.BatchCheckGroupRead(identity(t, "u-a"), read); err != p.NotMember {
			t.Fatal("returned a partial result to nonmember")
		}
		read.Scopes[2].MembershipEpoch = 3
		if _, err := s.BatchCheckGroupRead(ctx, read); err != p.Stale {
			t.Fatal("missed stale second occurrence")
		}
		read.Scopes[2] = nil
		if _, err := s.BatchCheckGroupRead(ctx, read); err != p.Invalid {
			t.Fatal("nil scope accepted")
		}
	}
}

func TestGroupVersionedCache(t *testing.T) {
	s, redis := accessService(t, true)
	owner := identity(t, "u-a")
	member := identity(t, "u-b")
	req := &commonpb.AccessQuery{ConversationId: "g-a", MembershipEpoch: 2, Action: "send", MentionIds: []string{"u-c"}}
	audience := &commonpb.ConversationID{ConversationId: "g-a"}
	scope := &commonpb.Scope{ConversationId: "g-a", MembershipEpoch: 2}
	var joins atomic.Int32
	if err := s.DB.Callback().Query().Before("gorm:query").Register("test:count_lookups", func(tx *gorm.DB) {
		if tx.Statement.Table == (Member{}).TableName() {
			joins.Add(1)
		}
	}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if g, err := s.CheckGroupAccess(member, req); err != nil || g.MemberVersion != 3 || !g.CanSend {
			t.Fatalf("wrong grant %v, %v", g, err)
		}
		if ids, err := s.ListMemberIDs(t.Context(), audience); err != nil || !slices.Equal(ids.UserIds, []string{"u-a", "u-b", "u-c"}) {
			t.Fatalf("wrong audience %v, %v", ids, err)
		}
		if v, err := s.ListMembers(member, scope); err != nil || len(v.Members) != 3 || v.MemberVersion != 3 {
			t.Fatalf("wrong reader version %v, %v", v, err)
		}
	}
	if joins.Load() != 2 {
		t.Fatalf("expected one grant and one roster origin read, got %d", joins.Load())
	}
	req.MentionIds = []string{"u-c", "u-c"}
	if _, err := s.CheckGroupAccess(member, req); p.Code(err) != "MENTION_INVALID" {
		t.Fatal("duplicate mention", err)
	}
	req.MentionIds = nil
	change := func(action, target string, version int64) {
		t.Helper()
		_, err := s.ChangeMember(owner, &grouppb.MemberChange{ConversationId: "g-a", MembershipEpoch: 1, ExpectedVersion: version, Action: action, UserId: target, OperationId: p.ID("op")})
		if err != nil {
			t.Fatal(err)
		}
	}
	change("mute", "u-b", 3)
	if _, err := s.CheckGroupAccess(member, req); p.Code(err) != "MUTED" {
		t.Fatal("cached grant survived mute", err)
	}
	req.Action = "read"
	if g, err := s.CheckGroupAccess(member, req); err != nil || g.CanSend || g.MemberVersion != 4 {
		t.Fatal("mute denied reading", g, err)
	}
	// Substitute the old encrypted value. Keys include the current version.
	old, err := redis.Get(groupKey("g-a", 3) + ":grant:u-b")
	if err != nil {
		t.Fatal(err)
	}
	redis.Set(groupKey("g-a", 4)+":grant:u-b", old)
	req.Action = "send"
	if _, err := s.CheckGroupAccess(member, req); p.Code(err) != "MUTED" {
		t.Fatal("cache substitution bypassed mute", err)
	}
	change("remove", "u-b", 4)
	if _, err := s.CheckGroupAccess(member, req); err != p.NotMember {
		t.Fatal("cached grant survived removal", err)
	}
	if _, err := s.ListMembers(member, scope); err != p.NotMember {
		t.Fatal("cached reader scope survived removal", err)
	}
	if ids, err := s.ListMemberIDs(t.Context(), audience); err != nil || !slices.Equal(ids.UserIds, []string{"u-a", "u-c"}) {
		t.Fatalf("old audience reused: %v, %v", ids, err)
	}
	redis.Close()
	if _, err := s.CheckGroupAccess(owner, &commonpb.AccessQuery{ConversationId: "g-a", MembershipEpoch: 1, Action: "send"}); err != nil {
		t.Fatal("redis outage should query DB", err)
	}
	change("dissolve", "", 5)
	if ids, err := s.ListMemberIDs(t.Context(), audience); err != nil || len(ids.UserIds) != 0 {
		t.Fatalf("dissolved audience %v, %v", ids, err)
	}
}

func TestCachedGroupFailsClosedOnAuthorityFailure(t *testing.T) {
	s, _ := accessService(t, true)
	ctx := identity(t, "u-a")
	req := &commonpb.AccessQuery{ConversationId: "g-a", MembershipEpoch: 1, Action: "send"}
	id := &commonpb.ConversationID{ConversationId: "g-a"}
	if _, err := s.CheckGroupAccess(ctx, req); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ListMemberIDs(ctx, id); err != nil {
		t.Fatal(err)
	}
	unavailable := errors.New("primary unavailable")
	if err := s.DB.Callback().Query().Before("gorm:query").Register("test:stop_primary", func(tx *gorm.DB) { tx.AddError(unavailable) }); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CheckGroupAccess(ctx, req); !errors.Is(err, unavailable) {
		t.Fatalf("used cached permission: %v", err)
	}
	if _, err := s.ListMemberIDs(ctx, id); !errors.Is(err, unavailable) {
		t.Fatalf("used cached list: %v", err)
	}
}

func TestCoalescedLookupDoesNotReuseInFlightGrant(t *testing.T) {
	s, _ := accessService(t, false)
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "u-b", Session: "s-test", Device: "phone"})
	req := &commonpb.AccessQuery{ConversationId: "g-a", MembershipEpoch: 2, Action: "send"}
	// Pause just after the first caller has read a valid grant. Other calls
	// start after a committed mute, so all must observe the new version.
	first := make(chan struct{})
	allow := make(chan struct{})
	resume := sync.OnceFunc(func() { close(allow) })
	defer resume()
	var lookups atomic.Int32
	if err := s.DB.Callback().Query().After("gorm:after_query").Register("test:pause_old_grant", func(tx *gorm.DB) {
		if tx.Statement.Table == (Member{}).TableName() && lookups.Add(1) == 1 {
			close(first)
			<-allow
		}
	}); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { _, err := s.CheckGroupAccess(ctx, req); result <- err }()
	select {
	case <-first:
	case <-time.After(5 * time.Second):
		t.Fatal("first lookup did not reach barrier")
	}
	if err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		if err := tx.Model(&Member{}).Where(p.Fields{"uid": "u-b", "cid": "g-a"}).Update("muted", true).Error; err != nil {
			return err
		}
		return tx.Model(&Group{}).Where(p.Fields{"cid": "g-a"}).Update("version", 4).Error
	}); err != nil {
		t.Fatal(err)
	}
	const n = 24
	decisions := make(chan error, n)
	for range n {
		go func() { _, err := s.CheckGroupAccess(ctx, req); decisions <- err }()
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		s.lookups.Lock()
		current := s.lookups.tail["g-a"]
		full := current != nil && !current.started && current.callers == n
		s.lookups.Unlock()
		if full {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("checks failed to coalesce")
		}
		time.Sleep(time.Millisecond)
	}
	resume()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	for range n {
		if err := <-decisions; err != muted {
			t.Fatalf("new check reused pre-mute grant: %v", err)
		}
	}
	if lookups.Load() != 2 || len(s.lookups.tail) != 0 {
		t.Fatal("redundant queries or retained cohort", lookups.Load())
	}
}
