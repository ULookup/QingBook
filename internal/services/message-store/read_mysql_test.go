package messagestore

import (
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	storepb "qingbook/internal/services/message-store/proto"
	messagepb "qingbook/internal/services/message/proto"
)

// Use a disposable MySQL 8 schema on an isolated server. Timings are for
// MessageStore only (no RPC or Redis), with a warm InnoDB working set.
func TestMySQLBatchSummary(t *testing.T) {
	dsn := os.Getenv("QS_TEST_SUMMARY_MYSQL_DSN")
	if dsn == "" {
		t.Skip("[requires:mysql] set QS_TEST_SUMMARY_MYSQL_DSN to an isolated MySQL test schema")
	}
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: p.ID("viewer")})
	db, err := p.Open(ctx, "message-store", dsn, "", 20)
	if err != nil {
		t.Fatal("cannot open the summary test database")
	}
	defer db.Close()
	if err = db.Migrate(ctx, Models); err != nil {
		t.Fatal(err)
	}
	s := &Service{DB: db}
	allIDs := make([]string, 51)
	for i := range allIDs {
		allIDs[i] = p.ID("g")
	}
	defer func() {
		if err := db.Where(p.Fields{"cid": allIDs}).Delete(&Message{}).Error; err != nil {
			t.Error(err)
		}
	}()
	body, err := proto.Marshal(&messagepb.Item{Text: "one visible message"})
	if err != nil {
		t.Fatal(err)
	}
	sender := p.ID("other")
	var bulk []Message
	for i, cid := range allIDs {
		size := 100
		if i == 0 {
			size = 20000
		}
		for n := range size {
			seq := int64(n + 1)
			bulk = append(bulk, Message{CID: cid, Seq: seq, MID: p.ID("m"), Sender: sender, ClientID: p.ID("client"), Digest: p.Hash(body), CreatedAt: p.Now(), MsgType: "text", Body: body, StateSeq: seq})
		}
	}
	if err := db.CreateInBatches(&bulk, 256).Error; err != nil {
		t.Fatal(err)
	}
	const rounds = 20
	measure := func(label string, request *storepb.SummaryQueries, expected int64) {
		t.Helper()
		var elapsed []time.Duration
		var total time.Duration
		for i := -2; i < rounds; i++ {
			start := time.Now()
			response, err := s.BatchSummarize(ctx, request)
			d := time.Since(start)
			if err != nil || len(response.GetSummaries()) != len(request.Queries) {
				t.Fatalf("%s: %v", label, err)
			}
			for j, result := range response.Summaries {
				if result.GetUnread() != expected || result.Last.GetSeq() != request.Queries[j].ThroughSeq || result.Last.GetText() != "one visible message" {
					t.Fatalf("%s[%d]: %v", label, j, result)
				}
			}
			if i >= 0 {
				elapsed = append(elapsed, d)
				total += d
			}
		}
		slices.Sort(elapsed)
		t.Logf("%s (%d samples), mean %s, p50 %s, p95 %s", label, rounds, total/rounds, elapsed[rounds/2], elapsed[rounds*95/100])
	}
	for _, points := range []int{0, 199, 200, 2000} {
		q := &storepb.SummaryQuery{ConversationId: allIDs[0], ThroughSeq: 20000}
		for i := range points {
			seq := int64(2*i + 2)
			q.Viewed = append(q.Viewed, &commonpb.Span{Start: seq, End: seq})
		}
		measure(fmt.Sprintf("20000 rows, unread gaps=%d", points+1), &storepb.SummaryQueries{Queries: []*storepb.SummaryQuery{q}}, int64(20000-points))
	}
	page := &storepb.SummaryQueries{}
	for _, id := range allIDs[1:] {
		page.Queries = append(page.Queries, &storepb.SummaryQuery{ConversationId: id, ThroughSeq: 100})
	}
	measure("50 active chats of 100 rows", page, 100)

	// The summary must use the same unread gaps as the badge, without
	// allowing hidden, viewed or emoji rows to crowd out eligible text.
	if err = db.Model(&Message{}).Where(p.Fields{"cid": allIDs[0]}).Where(p.Gt("seq", 19900)).Update("msg_type", "emoji").Error; err != nil {
		t.Fatal(err)
	}
	unread := &storepb.SummaryQuery{ConversationId: allIDs[0], ThroughSeq: 20000, RecentSince: bulk[0].CreatedAt,
		Viewed: []*commonpb.Span{{Start: 19898, End: 19899}}, HiddenSeq: []int64{19897}}
	recent, err := s.BatchSummarize(ctx, &storepb.SummaryQueries{Queries: []*storepb.SummaryQuery{unread}})
	if err != nil || len(recent.GetSummaries()) != 1 {
		t.Fatalf("recent batch failed: %v", err)
	}
	ids := recent.Summaries[0].RecentIds
	if len(ids) != 100 || ids[0] != bulk[19899].MID || ids[1] != bulk[19895].MID || ids[99] != bulk[19797].MID || recent.Summaries[0].Unread != 19997 {
		t.Fatalf("unexpected recent unread IDs (%d) or count (%d)", len(ids), recent.Summaries[0].Unread)
	}

	// Exercise the fallback seek on MySQL too. Here the head is a non-message
	// event and each viewer has hidden the last actual message.
	for i, q := range page.Queries {
		q.ThroughSeq = 101
		q.AfterSeq = int64(i)
		q.HiddenSeq = []int64{100}
	}
	got, err := s.BatchSummarize(ctx, page)
	if err != nil || len(got.GetSummaries()) != 50 {
		t.Fatalf("fallback batch failed: %v", err)
	}
	for i, row := range got.Summaries {
		if row.Last.GetSeq() != 99 || row.Unread != 99-int64(i) {
			t.Fatalf("fallback[%d]: %v", i, row)
		}
	}
}

// Exercise the missing-head insert race and the existing-head locking read
// with independent pools. Each logical send arrives twice, once through a
// writer and once through the synchronous retry path.
func TestMySQLConcurrentFirstAppend(t *testing.T) {
	dsn := os.Getenv("QS_TEST_SUMMARY_MYSQL_DSN")
	if dsn == "" {
		t.Skip("[requires:mysql] requires an isolated MySQL test schema")
	}
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: p.ID("sender")})
	var replicas [2]*Service
	for i := range replicas {
		db, err := p.Open(ctx, "message-store", dsn, "", 12)
		if err != nil {
			t.Fatal("cannot open append test database")
		}
		defer db.Close()
		if err := db.Migrate(ctx, Models); err != nil {
			t.Fatal(err)
		}
		replicas[i] = &Service{DB: db, AppendBatch: 1}
	}
	cid := p.ID("g")
	const n = 32
	db := replicas[0].DB
	defer func() {
		for _, model := range []any{&Message{}, &ConversationEvent{}, &TimelineHead{}} {
			if err := db.Where(p.Fields{"cid": cid}).Delete(model).Error; err != nil {
				t.Error(err)
			}
		}
		if err := db.Where(p.Fields{"aggregate_id": cid}).Delete(&p.Outbox{}).Error; err != nil {
			t.Error(err)
		}
	}()
	var wg sync.WaitGroup
	start := make(chan struct{})
	var results [n]*messagepb.Commit
	for i := range n {
		for side, s := range replicas {
			wg.Go(func() {
				key := fmt.Sprintf("race-%d", i)
				req := &messagepb.Send{ConversationId: cid, ClientMsgId: key, Type: "text", Text: key}
				<-start
				if side == 1 {
					err := s.AppendQueued(ctx, []QueuedSend{{Context: ctx, Request: req, AcceptedAt: p.Now()}})
					if err != nil {
						t.Error("queued append", err)
					}
					return
				}
				result, err := s.Append(ctx, req)
				if err != nil {
					t.Error("sync append", err)
					return
				}
				results[i] = result
			})
		}
	}
	close(start)
	wg.Wait()
	var head TimelineHead
	if err := db.Where(p.Fields{"cid": cid}).Take(&head).Error; err != nil || head.Seq != n {
		t.Fatalf("incorrect head after racing inserts %d: %v", head.Seq, err)
	}
	sequences := make(map[int64]bool)
	for i, r := range results {
		if r.GetStatus() != "COMMITTED" || r.MessageId == "" || r.Seq < 1 || r.Seq > n || sequences[r.Seq] || r.ClientMsgId != fmt.Sprintf("race-%d", i) {
			t.Fatalf("missing or conflicting result for %d: %v", i, r)
		}
		sequences[r.Seq] = true
	}
	for model, column := range map[any]string{&Message{}: "cid", &ConversationEvent{}: "cid", &p.Outbox{}: "aggregate_id"} {
		var rows int64
		if err := db.Model(model).Where(p.Fields{column: cid}).Count(&rows).Error; err != nil || rows != n {
			t.Errorf("%T count %d, err %v", model, rows, err)
		}
	}
}
