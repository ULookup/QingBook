package messagestore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	"qingbook/internal/cache"
	p "qingbook/internal/platform"
	"qingbook/internal/platform/media"
	commonpb "qingbook/internal/rpc/proto"
	storepb "qingbook/internal/services/message-store/proto"
	messagepb "qingbook/internal/services/message/proto"
)

func TestSummaryBatchReadsBoundedQueries(t *testing.T) {
	s := testStore(t)
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "viewer"})
	queries := &storepb.SummaryQueries{}
	text := strings.Repeat("书", 123)
	body, err := proto.Marshal(&messagepb.Item{Text: text, MentionIds: []string{"viewer"}})
	if err != nil {
		t.Fatal(err)
	}
	var rows []Message
	for i := range 100 {
		cid := fmt.Sprintf("g-%d", 99-i)
		query := &storepb.SummaryQuery{ConversationId: cid, ThroughSeq: 3}
		queries.Queries = append(queries.Queries, query)
		for seq := int64(1); seq <= 3; seq++ {
			id := fmt.Sprintf("%s-%d", cid, seq)
			sender := "other"
			if seq == 1 || i%3 == 0 && seq == 3 {
				sender = "viewer"
			}
			rows = append(rows, Message{CID: cid, Seq: seq, MID: id, Sender: sender, ClientID: id, Body: body, StateSeq: 5})
		}
	}
	if err = s.DB.CreateInBatches(&rows, 100).Error; err != nil {
		t.Fatal(err)
	}
	var selects atomic.Int32
	err = s.DB.Callback().Query().Before("gorm:query").Register("test:batch_queries", func(tx *gorm.DB) {
		if tx.DryRun {
			return
		}
		if tx.Statement.Table == "reactions" {
			tx.AddError(errors.New("overview must skip reaction aggregation"))
		}
		selects.Add(1)
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.BatchSummarize(ctx, queries)
	if err != nil {
		t.Fatal(err)
	}
	if n := selects.Load(); n > 4 || n < 2 {
		t.Fatalf("expected 2-4 SQL reads for 100 chats, got %d", n)
	}
	if len(got.Summaries) != 100 {
		t.Fatal("missing results")
	}
	for i, row := range got.Summaries {
		want := int64(2)
		id := queries.Queries[i].ConversationId + "-3"
		client := ""
		if i%3 == 0 {
			want = 1
			client = id
		}
		if row.Unread != want || row.Last.GetMessageId() != id || row.Last.ClientMsgId != client || len([]rune(row.Last.Text)) != 100 || len(row.Last.MentionIds) != 0 {
			t.Fatalf("conversation %d, got %+v", i, row)
		}
	}
	queries.Queries[1] = queries.Queries[0]
	if _, err = s.BatchSummarize(ctx, queries); err != p.Invalid {
		t.Fatal("duplicate conversation", err)
	}
}

func TestSummaryBatchDisjointSparseWindows(t *testing.T) {
	s := testStore(t)
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "viewer"})
	body, err := proto.Marshal(&messagepb.Item{Text: "body"})
	if err != nil {
		t.Fatal(err)
	}
	var rows []Message
	read := map[int64]bool{}
	q := &storepb.SummaryQuery{ConversationId: "g-chat", AfterSeq: 18, ThroughSeq: 20000}
	for _, interval := range []interval{{19998, 20500}, {506, 517}, {507, 609}, {2, 30}, {2101, 2101}} {
		q.Viewed = append(q.Viewed, &commonpb.Span{Start: interval.start, End: interval.end})
		for i := interval.start; i <= interval.end; i++ {
			read[i] = true
		}
	}
	for i := int64(2); i <= 1900; i += 3 {
		read[i] = true
		q.Viewed = append(q.Viewed, &commonpb.Span{Start: i, End: i})
	}
	var wantUnread, wantLast int64
	for seq := int64(1); seq <= 20001; seq++ {
		if seq%11 == 0 {
			continue
		} // non-message events
		id := fmt.Sprintf("m%d", seq)
		m := Message{CID: q.ConversationId, Seq: seq, MID: id, Sender: "other", ClientID: id, Body: body, Recalled: seq%29 == 0}
		if seq%17 == 0 {
			m.Sender = "viewer"
		}
		rows = append(rows, m)
		if seq%13 == 0 || seq >= 19995 {
			q.HiddenSeq = append(q.HiddenSeq, seq)
			continue
		}
		if seq <= q.ThroughSeq {
			wantLast = seq
			if seq > q.AfterSeq && !read[seq] && m.Sender != "viewer" && !m.Recalled {
				wantUnread++
			}
		}
	}
	if err = s.DB.CreateInBatches(&rows, 200).Error; err != nil {
		t.Fatal(err)
	}
	var transferred atomic.Int64
	err = s.DB.Callback().Query().After("gorm:query").Register("test:count_transfer", func(tx *gorm.DB) {
		if !tx.DryRun {
			transferred.Add(tx.RowsAffected)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := s.summarizeOne(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	if result.Unread != wantUnread || result.Last.GetSeq() != wantLast {
		t.Fatalf("want %d unread, last %d, got %v", wantUnread, wantLast, result)
	}
	if n := transferred.Load(); n > 60 {
		t.Fatalf("too many rows returned to the application: %d", n)
	}
}

func TestSummaryAcrossShardsUsesCurrentVisibleState(t *testing.T) {
	dbs := shardPrimaries(t, 2)
	s := shardedStore(t, dbs, 2)
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "viewer"})
	sender := p.WithIdentity(t.Context(), p.Identity{UID: "author"})
	batch := &storepb.SummaryQueries{}
	for i, cid := range sampleConversations(t, s.Shards) {
		first := exerciseTimeline(t, s, sender, cid)
		q := &storepb.SummaryQuery{ConversationId: cid, ThroughSeq: 3}
		switch i {
		case 0:
			q.AfterSeq = 3
		case 1:
			q.ThroughSeq = 1
		case 2:
			q.HiddenSeq = []int64{first.Seq}
		case 3:
			q.Viewed = []*commonpb.Span{{Start: 1, End: 2}}
		}
		batch.Queries = append(batch.Queries, q)
	}
	got, err := s.BatchSummarize(ctx, batch)
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []int64{0, 1, 1, 0} {
		last := int64(2)
		if i == 1 {
			last = 1
		}
		if row := got.Summaries[i]; row.Unread != want || row.Last.GetSeq() != last || len(row.Last.GetReactions()) > 0 {
			t.Fatalf("shard %d: %v", i, row)
		}
	}
	if err = dbs[1].Close(); err != nil {
		t.Fatal(err)
	}
	if out, err := s.BatchSummarize(ctx, batch); err == nil || out != nil {
		t.Fatal("partial sharded summaries", err)
	}
}

func TestHotWindowIsSharedOnlyBeforePersonalization(t *testing.T) {
	r := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: r.Addr(), MaxRetries: -1})
	t.Cleanup(func() { client.Close() })
	s := shardedStore(t, shardPrimaries(t, 1), 1)
	var err error
	s.Cache, err = cache.New(client, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	owner := p.WithIdentity(t.Context(), p.Identity{UID: "owner"})
	peer := p.WithIdentity(t.Context(), p.Identity{UID: "peer"})
	const cid = "g-hot:1"
	m := exerciseTimeline(t, s, owner, cid)
	var timelineReads atomic.Int32
	var outage atomic.Bool
	err = s.Route(cid).DB.Callback().Query().Before("gorm:query").Register("test:cache_windows", func(tx *gorm.DB) {
		switch tx.Statement.Table {
		case "conversation_events":
			timelineReads.Add(1)
		case "timeline_heads":
			if outage.Load() {
				tx.AddError(errors.New("offline"))
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	check := func(ctx context.Context, epoch int64, own bool, backwards bool) {
		t.Helper()
		page, err := s.ReadRange(ctx, &storepb.RangeRequest{Page: &messagepb.Page{ConversationId: cid, MembershipEpoch: epoch, ThroughSeq: 3}, Backwards: backwards})
		if err != nil || len(page.Messages) != 2 || page.MembershipEpoch != epoch {
			t.Errorf("bad page: %v %v", page, err)
			return
		}
		first := page.Messages[0]
		if first.Text != "first" || first.Reactions["👍"] != 1 || (first.ClientMsgId == "original") != own || (first.MyReaction == "👍") != own || (first.ReactionVersion > 0) != own || (page.Messages[1].ClientMsgId == "reply") != own {
			t.Errorf("personalization mismatch: %v %v", own, page.Messages)
		}
	}
	check(owner, 12, true, false)
	check(peer, 21, false, false)
	if len(r.Keys()) != 1 || timelineReads.Load() != 1 {
		t.Fatal("timeline cache not shared", r.Keys(), timelineReads.Load())
	}
	shared := &messagepb.Timeline{}
	if err = proto.Unmarshal(cache.Get(peer, s.Cache, r.Keys()[0]), shared); err != nil || shared.MembershipEpoch != 0 || len(shared.Messages) != 2 {
		t.Fatal(shared, err)
	}
	for _, v := range shared.Messages {
		if v.ClientMsgId != "" || v.MyReaction != "" || v.ReactionVersion > 0 || len(v.Reactions) > 0 {
			t.Fatalf("viewer data in public page %v", v)
		}
	}
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Go(func() {
			if i%2 == 0 {
				check(owner, int64(i+1), true, true)
			} else {
				check(peer, int64(i+1), false, true)
			}
		})
	}
	wg.Wait()
	outage.Store(true)
	if page, err := s.ReadRange(peer, &storepb.RangeRequest{Page: &messagepb.Page{ConversationId: cid}}); err == nil || page != nil {
		t.Fatal("served page during authoritative outage")
	}
	outage.Store(false)
	if _, err = s.ApplyMutation(owner, &storepb.MutationRequest{Mutation: &messagepb.Mutation{ConversationId: cid, MessageId: m.MessageId, OperationId: "recall"}, Recall: true}); err != nil {
		t.Fatal(err)
	}
	req := &storepb.RangeRequest{Page: &messagepb.Page{ConversationId: cid, ThroughSeq: 3}}
	page, err := s.ReadRange(peer, req)
	if err != nil || len(page.Messages) != 2 || !page.Messages[0].Recalled || page.Messages[0].Text != "" || len(page.Messages[0].Reactions) > 0 {
		t.Fatal("fixed page returned stale recalled content", page, err)
	}
	if ok, err := s.ArchiveOnce(owner, p.Now(), 100, false); err != nil || !ok {
		t.Fatal("archive", err)
	}
	if page, err = s.ReadRange(peer, req); err != nil || page.Messages[1].Text != "second" {
		t.Fatal("archive lookup", page, err)
	}
	s.Objects = media.Local(t.TempDir())
	if page, err = s.ReadRange(peer, req); err != p.ArchiveUnavailable || page != nil {
		t.Fatal("cache concealed object outage", page, err)
	}
}

func TestHotWindowCacheDropAndBypass(t *testing.T) {
	s := testStore(t)
	r := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: r.Addr(), MaxRetries: -1})
	t.Cleanup(func() { client.Close() })
	var err error
	s.Cache, err = cache.New(client, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	owner := p.WithIdentity(t.Context(), p.Identity{UID: "owner"})
	const cid = "g:legacy"
	exerciseTimeline(t, s, owner, cid)
	req := &storepb.RangeRequest{Page: &messagepb.Page{ConversationId: cid}}
	first, err := s.ReadRange(owner, req)
	if err != nil {
		t.Fatal(err)
	}
	r.Set(r.Keys()[0], "not a cache entry")
	for i := range 2 {
		if i == 1 {
			r.Close()
		}
		got, err := s.ReadRange(owner, req)
		if err != nil || !proto.Equal(got, first) {
			t.Fatalf("fallback %d: %v %v", i, got, err)
		}
	}
}

func (s *Service) summarizeOne(ctx context.Context, q *storepb.SummaryQuery) (*storepb.Summary, error) {
	page, err := s.BatchSummarize(ctx, &storepb.SummaryQueries{Queries: []*storepb.SummaryQuery{q}})
	if err != nil {
		return nil, err
	}
	return page.Summaries[0], nil
}
