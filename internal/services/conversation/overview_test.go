package conversation

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	"qingbook/internal/cache"
	p "qingbook/internal/platform"
	"qingbook/internal/platform/media"
	commonpb "qingbook/internal/rpc/proto"
	conversationpb "qingbook/internal/services/conversation/proto"
	friendpb "qingbook/internal/services/friend/proto"
	grouppb "qingbook/internal/services/group/proto"
	store "qingbook/internal/services/message-store"
	storepb "qingbook/internal/services/message-store/proto"
	messagepb "qingbook/internal/services/message/proto"
	receiptpb "qingbook/internal/services/receipt/proto"
)

type overviewGroups struct {
	grouppb.GroupClient
	grants *commonpb.Grants
}

func (g *overviewGroups) ListMemberships(context.Context, *commonpb.Empty, ...grpc.CallOption) (*commonpb.Grants, error) {
	return proto.CloneOf(g.grants), nil
}

type overviewFriend struct{ friendpb.FriendClient }

func (f overviewFriend) ListDirects(context.Context, *commonpb.Empty, ...grpc.CallOption) (*commonpb.Grants, error) {
	return &commonpb.Grants{Grants: []*commonpb.Grant{{ConversationId: "d-direct"}}}, nil
}

type overviewReceipts struct {
	receiptpb.ReceiptClient
	readVersion      int64
	race             bool
	fail             error
	versions, ranges int
	last             int
}

func (r *overviewReceipts) BatchGetReadState(_ context.Context, req *receiptpb.ReadScopes, _ ...grpc.CallOption) (*receiptpb.ReadStates, error) {
	if r.fail != nil {
		return nil, r.fail
	}
	r.last = len(req.Scopes)
	if req.VersionsOnly {
		r.versions++
	} else {
		r.ranges++
		if r.race {
			r.readVersion++
			r.race = false
		}
	}
	out := &receiptpb.ReadStates{}
	for _, scope := range req.Scopes {
		v := &receiptpb.Viewed{}
		if scope.ConversationId == "g-001" && scope.MembershipEpoch == 1 {
			v.Version = r.readVersion
			if !req.VersionsOnly && v.Version > 0 {
				v.Ranges = []*commonpb.Span{{Start: 1, End: v.Version}}
			}
		}
		out.States = append(out.States, v)
	}
	return out, nil
}

type overviewStore struct {
	storepb.MessageStoreClient
	db                   *store.Service
	heads, batches, last int
}

func (s *overviewStore) GetHeads(ctx context.Context, b *storepb.Conversations, _ ...grpc.CallOption) (*storepb.Heads, error) {
	s.heads++
	return s.db.GetHeads(ctx, b)
}
func (s *overviewStore) BatchSummarize(ctx context.Context, b *storepb.SummaryQueries, _ ...grpc.CallOption) (*storepb.Summaries, error) {
	s.batches++
	s.last = len(b.Queries)
	return s.db.BatchSummarize(ctx, b)
}

func overviewFixture(t *testing.T) (*Service, *overviewGroups, *overviewReceipts, *overviewStore, *miniredis.Miniredis) {
	t.Helper()
	open := func(domain string, models []any) *p.DB {
		db, err := p.Open(t.Context(), domain, "", t.TempDir(), 1)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		if err = db.Migrate(t.Context(), models); err != nil {
			t.Fatal(err)
		}
		return db
	}
	groups := &overviewGroups{grants: &commonpb.Grants{}}
	receipt := &overviewReceipts{}
	storage := &overviewStore{db: &store.Service{DB: open("message-store", store.Models), Objects: media.Local(t.TempDir())}}
	s := &Service{DB: open("conversation", Models), Friend: overviewFriend{}, Group: groups, Store: storage, Receipt: receipt}
	r := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: r.Addr(), MaxRetries: -1})
	t.Cleanup(func() { client.Close() })
	var err error
	s.Cache, err = cache.New(client, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	return s, groups, receipt, storage, r
}

func TestOverviewBatchesAndPageOrder(t *testing.T) {
	s, g, reads, storage, r := overviewFixture(t)
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "viewer"})
	var rows []store.Message
	var heads []store.TimelineHead
	body, err := proto.Marshal(&messagepb.Item{Text: "test"})
	if err != nil {
		t.Fatal(err)
	}
	for i := 52; i >= 1; i-- {
		cid := fmt.Sprintf("g-%03d", i)
		g.grants.Grants = append(g.grants.Grants, &commonpb.Grant{ConversationId: cid, MembershipEpoch: 1})
		rows = append(rows, store.Message{CID: cid, Seq: 1, MID: "m" + cid, ClientID: cid, Sender: "another", Body: body, CreatedAt: int64(i)})
		heads = append(heads, store.TimelineHead{CID: cid, Seq: 1})
	}
	if err = storage.db.DB.Create(&rows).Error; err != nil {
		t.Fatal(err)
	}
	if err = storage.db.DB.Create(&heads).Error; err != nil {
		t.Fatal(err)
	}
	if err = s.DB.Create(&[]Setting{{UID: "viewer", CID: "g-001", Epoch: 1, Pinned: true, Muted: true}, {UID: "viewer", CID: "g-002", Epoch: 1, Cleared: 1}, {UID: "viewer", CID: "g-003", Epoch: 2, Pinned: true}}).Error; err != nil {
		t.Fatal(err)
	}
	var selects atomic.Int32
	err = s.DB.Callback().Query().Before("gorm:query").Register("test:overview_queries", func(*gorm.DB) { selects.Add(1) })
	if err != nil {
		t.Fatal(err)
	}
	cursor := &commonpb.Cursor{Limit: 50}
	first, err := s.SyncOverview(ctx, cursor)
	if err != nil {
		t.Fatal(err)
	}
	if first.Next != "g-049" || len(first.Conversations) != 50 || first.Conversations[0].Grant.ConversationId != "g-001" || !first.Conversations[0].Muted || first.Conversations[1].Grant.ConversationId != "g-049" || first.Conversations[49].Grant.ConversationId != "d-direct" {
		t.Fatalf("pagination mismatch: %v", first)
	}
	for _, i := range first.Conversations {
		want := int64(1)
		if i.Grant.ConversationId == "g-002" || i.Head.Seq == 0 {
			want = 0
		}
		if i.Unread != want || i.Last.GetClientMsgId() != "" {
			t.Fatal(i)
		}
	}
	if selects.Load() != 3 || reads.versions != 1 || reads.last != 49 || reads.ranges != 0 || storage.heads != 1 || storage.batches != 1 || storage.last != 49 {
		t.Fatalf("excessive queries: %d %+v %+v", selects.Load(), reads, storage)
	}
	page, err := s.SyncOverview(ctx, cursor)
	if err != nil || !proto.Equal(first, page) || storage.batches != 1 || reads.versions != 2 {
		t.Fatalf("warm page %v, batches %d: %v", err, storage.batches, page)
	}
	next, err := s.SyncOverview(ctx, &commonpb.Cursor{Limit: 50, Cursor: first.Next})
	if err != nil || next.Next != "" || len(next.Conversations) != 3 || next.Conversations[0].Grant.ConversationId != "g-052" || storage.last != 3 {
		t.Fatal("next page", err, next)
	}
	r.Close()
	page, err = s.SyncOverview(ctx, cursor)
	if err != nil || !proto.Equal(first, page) || storage.batches != 3 {
		t.Fatal("Redis outage", err, page)
	}
	s.Cache = nil
	page, err = s.SyncOverview(ctx, cursor)
	if err != nil || !proto.Equal(first, page) || reads.ranges != 1 || storage.batches != 4 {
		t.Fatal("cache disabled", err, page)
	}
}

func TestOverviewCurrentVersionsOverrideWarmCache(t *testing.T) {
	s, g, reads, storage, _ := overviewFixture(t)
	owner := p.WithIdentity(t.Context(), p.Identity{UID: "owner"})
	peer := p.WithIdentity(t.Context(), p.Identity{UID: "peer"})
	const cid = "g-001"
	g.grants.Grants = append(g.grants.Grants, &commonpb.Grant{ConversationId: cid, MembershipEpoch: 1})
	send := func(id string) *messagepb.Commit {
		m, err := storage.db.Append(owner, &messagepb.Send{ConversationId: cid, ClientMsgId: id, Text: id, Type: "text"})
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	send("one")
	second := send("two")
	open := func(ctx context.Context) *conversationpb.OverviewItem {
		t.Helper()
		o, err := s.SyncOverview(ctx, &commonpb.Cursor{})
		if err != nil || len(o.Conversations) != 2 || o.Conversations[0].Grant.ConversationId != cid {
			t.Fatal(err, o)
		}
		return o.Conversations[0]
	}
	if i := open(owner); i.Unread != 0 || i.Last.GetClientMsgId() != "two" {
		t.Fatal("owner", i)
	}
	if i := open(peer); i.Unread != 2 || i.Last.GetClientMsgId() != "" {
		t.Fatal("peer", i)
	}
	if i := open(peer); i.Unread != 2 || storage.batches != 2 {
		t.Fatal("cache miss", i, storage.batches)
	}
	// The authoritative read version advances before the account projection.
	reads.readVersion = 1
	reads.race = true
	if i := open(peer); i.Unread != 0 || reads.readVersion != 2 || reads.ranges != 1 {
		t.Fatal("racing report", i)
	}
	if i := open(peer); i.Unread != 0 || storage.batches != 3 {
		t.Fatal("wrong read version cached", i)
	}
	g.grants.Grants[0].MembershipEpoch = 2
	if i := open(peer); i.Unread != 2 || storage.batches != 4 {
		t.Fatal("membership changed", i)
	}
	if err := s.DB.Create(&HiddenMessage{UID: "peer", CID: cid, MID: second.MessageId, Seq: second.Seq, Revision: 1}).Error; err != nil {
		t.Fatal(err)
	}
	if i := open(peer); i.Unread != 1 || i.Last.GetText() != "one" {
		t.Fatal("hidden", i)
	}
	if err := s.DB.Create(&Setting{UID: "peer", CID: cid, Epoch: 2, Cleared: 2}).Error; err != nil {
		t.Fatal(err)
	}
	if i := open(peer); i.Unread != 0 || i.Last.GetText() != "one" {
		t.Fatal("clear badge", i)
	}
	last := send("three")
	if i := open(peer); i.Unread != 1 || i.Last.GetText() != "three" {
		t.Fatal("new head", i)
	}
	if _, err := storage.db.ApplyMutation(owner, &storepb.MutationRequest{Mutation: &messagepb.Mutation{ConversationId: cid, OperationId: "recall", MessageId: last.MessageId}, Recall: true}); err != nil {
		t.Fatal(err)
	}
	if i := open(peer); i.Unread != 0 || !i.Last.GetRecalled() || i.Last.GetText() != "" {
		t.Fatal("stale recall", i)
	}
	reads.fail = p.NotMember
	if o, err := s.SyncOverview(peer, &commonpb.Cursor{}); err != p.NotMember || o != nil {
		t.Fatal("cached protected item after loss of access", o, err)
	}
	reads.fail = nil
	// An archive commit can leave seq unchanged. Its new storage boundary
	// prevents a hot preview from hiding an unavailable archive.
	send("four")
	if i := open(peer); i.Last.GetText() != "four" {
		t.Fatal(i)
	}
	if ok, err := storage.db.ArchiveOnce(owner, p.Now(), 100, false); err != nil || !ok {
		t.Fatal("archive", err)
	}
	local := storage.db.Objects
	if i := open(peer); i.Last.GetText() != "four" {
		t.Fatal(i)
	}
	storage.db.Objects = media.Local(t.TempDir())
	if i := open(peer); !i.PreviewRetryable || i.Last.GetText() != "" {
		t.Fatal("archive failure", i)
	}
	storage.db.Objects = local
	if i := open(peer); i.PreviewRetryable || i.Last.GetText() != "four" {
		t.Fatal("archive recovery", i)
	}
}

func TestBatchViewerHiddenExactPairs(t *testing.T) {
	s, _, _, _, _ := overviewFixture(t)
	rows := []HiddenMessage{{UID: "a", CID: "g-main", MID: "m1"}, {UID: "b", CID: "g-main", MID: "m3"}, {UID: "a", CID: "g-other", MID: "m2"}}
	if err := s.DB.Create(&rows).Error; err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	var offline atomic.Bool
	err := s.DB.Callback().Query().Before("gorm:query").Register("test:check_visibility", func(tx *gorm.DB) {
		calls.Add(1)
		if offline.Load() {
			tx.AddError(errors.New("hidden state unavailable"))
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	target := func(uid string, ids ...string) *conversationpb.ViewerTarget {
		return &conversationpb.ViewerTarget{UserId: uid, MessageIds: ids}
	}
	req := &conversationpb.ViewerTargets{ConversationId: "g-main", Viewers: []*conversationpb.ViewerTarget{
		target("a", "m2", "m1"), target("a", "m2"), target("b", "m1"), target("b", "m3"), target("a", "m1"), target("a", "m3"),
	}}
	got, err := s.BatchViewerHidden(t.Context(), req)
	if err != nil || calls.Load() != 1 || !slices.Equal(got.Hidden, []bool{true, false, false, true, true, false}) {
		t.Fatal("mask", err, got)
	}
	req.Viewers = []*conversationpb.ViewerTarget{target("a", "m2")}
	if got, err := s.BatchViewerHidden(t.Context(), req); err != nil || got.Hidden[0] {
		t.Fatal("other conversation", got, err)
	}
	offline.Store(true)
	if got, err := s.BatchViewerHidden(t.Context(), req); err == nil || got != nil {
		t.Fatal("outage", got, err)
	}
	offline.Store(false)
	for _, invalid := range [][]*conversationpb.ViewerTarget{nil, {nil}, {target("a")}, {target("a", "invalid key")}, {target("", "m1")}, make([]*conversationpb.ViewerTarget, 129)} {
		req.Viewers = invalid
		if got, err := s.BatchViewerHidden(t.Context(), req); err != p.Invalid || got != nil {
			t.Fatal("invalid", got, err)
		}
	}
	req.Viewers = nil
	for i := range 11 {
		req.Viewers = append(req.Viewers, target(fmt.Sprintf("v%d", i), slices.Repeat([]string{"m1"}, 100)...))
	}
	if _, err = s.BatchViewerHidden(t.Context(), req); err != p.Invalid {
		t.Fatal("oversized mask", err)
	}
}
