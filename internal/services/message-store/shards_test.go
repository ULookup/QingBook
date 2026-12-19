package messagestore

import (
	"context"
	"fmt"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/protobuf/proto"

	p "qingbook/internal/platform"
	"qingbook/internal/platform/media"
	storepb "qingbook/internal/services/message-store/proto"
	messagepb "qingbook/internal/services/message/proto"
)

func shardPrimaries(t *testing.T, count int) []*p.DB {
	t.Helper()
	dbs := make([]*p.DB, count)
	dir := t.TempDir()
	for i := range dbs {
		db, err := p.Open(t.Context(), fmt.Sprintf("store-%d", i), "", dir, 1)
		if err != nil {
			t.Fatal(err)
		}
		dbs[i] = db
		t.Cleanup(func() { _ = db.Close() })
	}
	return dbs
}

func shardedStore(t *testing.T, primaries []*p.DB, tables int) *Service {
	t.Helper()
	router, err := OpenShards(t.Context(), primaries, tables, true)
	if err != nil {
		t.Fatal(err)
	}
	// No Service.DB fallback. Any path accidentally using it must fail.
	return &Service{Shards: router, Objects: media.Local(t.TempDir()), AppendBatch: 16}
}

func sampleConversations(t *testing.T, r *Shards) []string {
	t.Helper()
	ids := make([]string, len(r.physical))
	remaining := len(ids)
	for i := 0; i < 10000; i++ {
		cid := fmt.Sprintf("g-%d", i)
		sh := r.Route(cid)
		pos := sh.Database*r.tables + sh.Table
		if ids[pos] == "" {
			ids[pos] = cid
			remaining--
			if remaining == 0 {
				return ids
			}
		}
	}
	t.Fatal("did not cover all shards")
	return nil
}

func TestPersistentShardLayout(t *testing.T) {
	ctx := t.Context()
	if Slot("g-example") != 1061 || Slot("d-pair") != 2490 {
		t.Fatal("slot format changed")
	}
	for _, pair := range [][2]int{{-1, 1}, {1, 0}, {3, 1}, {1, 3}, {1, 128}, {128, 1}} {
		if ValidateLayout(pair[0], pair[1]) == nil {
			t.Fatalf("invalid layout accepted %v", pair)
		}
	}
	a, b := shardPrimaries(t, 2), shardPrimaries(t, 2)
	s := shardedStore(t, a, 4)
	shardedStore(t, b, 4)
	if sh := s.Route("g-example"); sh.DB != a[1] || sh.Table != 2 || sh.Name("messages") != "messages_02" {
		t.Fatal("unexpected shard mapping")
	}
	for _, migrate := range []bool{false, true} {
		if _, err := OpenShards(ctx, a, 4, migrate); err != nil {
			t.Fatal(err)
		}
		for _, wrong := range [][]*p.DB{{a[0], a[0]}, {a[1], a[0]}, {a[0], b[1]}, {a[0]}, {a[0], shardPrimaries(t, 1)[0]}} {
			if _, err := OpenShards(ctx, wrong, 4, migrate); err == nil {
				t.Fatalf("accepted missing, reordered or unrelated primary, migrate=%v", migrate)
			}
		}
		if _, err := OpenShards(ctx, a, 2, migrate); err == nil {
			t.Fatal("accepted layout change")
		}
	}
	for _, db := range a {
		if db.Migrator().HasTable(&Message{}) {
			t.Fatal("created shadow unsharded table")
		}
		for i := range 4 {
			q := db.Table(fmt.Sprintf("messages_%02d", i))
			if !q.Migrator().HasTable(&Message{}) {
				t.Fatal("missing physical message table")
			}
			row := Message{CID: "group", Seq: 1, MID: "m1", Sender: "u", ClientID: "id"}
			if err := q.Create(&row).Error; err != nil {
				t.Fatal(err)
			}
			row.Seq, row.MID = 2, "m2"
			if err := db.Table(fmt.Sprintf("messages_%02d", i)).Create(&row).Error; !p.Unique(err) {
				t.Fatalf("send key uniqueness lost: %v", err)
			}
		}
	}
}

func TestUnmarkedLayoutOnlyUpgradesInPlace(t *testing.T) {
	dbs := shardPrimaries(t, 1)
	db := dbs[0]
	if err := db.Migrate(t.Context(), []any{&Message{}, &TimelineHead{}}); err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&TimelineHead{CID: "cid", Seq: 9}).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := OpenShards(t.Context(), dbs, 2, true); err == nil {
		t.Fatal("unmarked data would be lost")
	}
	if _, err := OpenShards(t.Context(), dbs, 1, false); err == nil {
		t.Fatal("unmigrated schema accepted")
	}
	s := shardedStore(t, dbs, 1)
	heads, err := s.GetHeads(t.Context(), &storepb.Conversations{ConversationIds: []string{"cid"}})
	if err != nil || heads.Heads[0].Seq != 9 || s.Route("cid").Name("messages") != "messages" {
		t.Fatalf("legacy data missing: %v %v", heads, err)
	}
}

func exerciseTimeline(t *testing.T, s *Service, ctx context.Context, cid string) *messagepb.Commit {
	t.Helper()
	send := &messagepb.Send{ConversationId: cid, ClientMsgId: "original", Text: "first", Type: "text"}
	orig, err := s.Append(ctx, send)
	if err != nil || orig.Seq != 1 {
		t.Fatalf("append: %v %v", orig, err)
	}
	if replay, err := s.Append(ctx, send); err != nil || !proto.Equal(orig, replay) {
		t.Fatal("append replay", err)
	}
	send.Text = "conflict"
	if _, err := s.Append(ctx, send); err != p.Duplicate {
		t.Fatal("append conflict", err)
	}
	reply := &messagepb.Send{ConversationId: cid, ClientMsgId: "reply", Text: "second", Type: "text", ReplyTo: orig.MessageId}
	failed := &messagepb.Send{ConversationId: cid, ClientMsgId: "blocked", Text: "reject", Type: "text"}
	entries := []QueuedSend{{Context: ctx, Request: failed, PolicyError: p.Forbidden, AcceptedAt: p.Now()}, {Context: ctx, Request: reply, AcceptedAt: p.Now()}}
	for range 2 {
		if err := s.AppendQueued(ctx, entries); err != nil {
			t.Fatal(err)
		}
	}
	if result, err := s.InspectSend(ctx, failed); err != nil || result.Status != "FAILED" || result.FailureCode != "FORBIDDEN" {
		t.Fatal("missing failure", err)
	}
	if result, err := s.LookupCommit(ctx, &messagepb.Lookup{ConversationId: cid, ClientMsgId: "reply"}); err != nil || result.Seq != 2 {
		t.Fatal("missing reply", err)
	}
	m := &storepb.MutationRequest{Mutation: &messagepb.Mutation{ConversationId: cid, MessageId: orig.MessageId, OperationId: "react-" + cid, Emoji: "👍"}}
	for range 2 {
		result, err := s.ApplyMutation(ctx, m)
		if err != nil || result.Seq != 3 || result.Reactions["👍"] != 1 {
			t.Fatalf("reaction: %v %v", result, err)
		}
	}
	return orig
}

func TestShardedTimelineAndArchive(t *testing.T) {
	dbs := shardPrimaries(t, 2)
	s := shardedStore(t, dbs, 2)
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "u1"})
	other := p.WithIdentity(t.Context(), p.Identity{UID: "u2"})
	ids := sampleConversations(t, s.Shards)
	commits := make([]*messagepb.Commit, len(ids))
	for i, cid := range ids {
		commits[i] = exerciseTimeline(t, s, ctx, cid)
		target := &messagepb.Targets{ConversationId: cid, MessageIds: []string{commits[i].MessageId}}
		if meta, err := s.ReadMetadata(ctx, target); err != nil || len(meta.Messages) != 1 || meta.Messages[0].Seq != 1 {
			t.Fatal("metadata", err)
		}
		if _, err := s.LookupCommit(other, &messagepb.Lookup{ConversationId: cid, ClientMsgId: "reply"}); err != p.Missing {
			t.Fatal("receipt leaked", err)
		}
		sh := s.Route(cid)
		var count int64
		if err := sh.DB.Model(&p.Outbox{}).Where(p.Fields{"aggregate_id": cid}).Count(&count).Error; err != nil || count != 4 {
			t.Fatal("events did not land in the same database", count, err)
		}
		page, err := s.ReadRange(ctx, &storepb.RangeRequest{Page: &messagepb.Page{ConversationId: cid}})
		if err != nil || len(page.Events) != 3 || page.ScannedThrough != 3 || len(page.Messages) != 2 {
			t.Fatal("forward page", err)
		}
	}
	// Preserve order and duplicates even when one requested head is empty.
	order := []string{ids[3], ids[0], "unknown", ids[3], ids[1], ids[2]}
	heads, err := s.GetHeads(ctx, &storepb.Conversations{ConversationIds: order})
	if err != nil || len(heads.Heads) != len(order) || len(heads.LastMutationSeq) != len(order) {
		t.Fatal("heads", err)
	}
	for i, cid := range order {
		var want int64 = 3
		if cid == "unknown" {
			want = 0
		}
		if h := heads.Heads[i]; h.ConversationId != cid || h.Seq != want || heads.LastMutationSeq[i] != want {
			t.Fatal("wrong head order", i, h)
		}
	}
	if err := s.PendingArchives(ctx, p.Now()); err != nil {
		t.Fatal(err)
	}
	for i := range ids {
		if ok, err := s.ArchiveOnce(ctx, p.Now(), 10, true); !ok || err != nil {
			t.Fatalf("archive %d: %v", i, err)
		}
	}
	if ok, err := s.ArchiveOnce(ctx, p.Now(), 10, true); ok || err != nil {
		t.Fatal("redundant archive", err)
	}
	for i, cid := range ids {
		if _, err := s.ReadRange(ctx, &storepb.RangeRequest{Page: &messagepb.Page{ConversationId: cid}}); err != snapshotRequired {
			t.Fatal("compacted page exposed", err)
		}
		history, err := s.ReadRange(ctx, &storepb.RangeRequest{Page: &messagepb.Page{ConversationId: cid}, Backwards: true})
		if err != nil || len(history.Messages) != 2 || history.Messages[0].Reactions["👍"] != 1 || history.Messages[1].ReplyTo != commits[i].MessageId || history.Messages[1].Text != "second" {
			t.Fatal("archive/history", err)
		}
		summary, err := s.summarizeOne(other, &storepb.SummaryQuery{ConversationId: cid, ThroughSeq: 3})
		if err != nil || summary.Unread != 2 || summary.Last.Text != "second" {
			t.Fatal("summary", err)
		}
		revoked := &storepb.MutationRequest{Mutation: &messagepb.Mutation{ConversationId: cid, MessageId: commits[i].MessageId, OperationId: "revoke-" + cid}, Recall: true}
		if result, err := s.ApplyMutation(ctx, revoked); err != nil || result.Seq != 4 {
			t.Fatal("recall", err)
		}
		heads, err := s.GetHeads(ctx, &storepb.Conversations{ConversationIds: []string{cid}})
		if err != nil || heads.LastMutationSeq[0] != 4 || heads.ArchivedThrough[0] != 3 {
			t.Fatal("recall after archive", heads, err)
		}
		page, err := s.ReadRange(ctx, &storepb.RangeRequest{Page: &messagepb.Page{ConversationId: cid, AfterSeq: 3}})
		if err != nil || len(page.Messages) != 1 || !page.Messages[0].Recalled || page.Messages[0].Text != "" {
			t.Fatal("recall visibility", err)
		}
	}
	if err := dbs[1].Close(); err != nil {
		t.Fatal(err)
	}
	if result, err := s.GetHeads(ctx, &storepb.Conversations{ConversationIds: order}); err == nil || result != nil {
		t.Fatal("partial heads on database failure")
	}
}

func TestPerDatabaseBudgetAndCrossShardOperationKeys(t *testing.T) {
	dbs := shardPrimaries(t, 2)
	s := shardedStore(t, dbs, 2)
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "u1"})
	ids := sampleConversations(t, s.Shards)
	a, b := ids[0], ids[2]
	orig := exerciseTimeline(t, s, ctx, a)
	if err := s.RefreshBudget(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if testutil.ToFloat64(shardPending.WithLabelValues("0")) != 1 || testutil.ToFloat64(shardPending.WithLabelValues("1")) != 0 {
		t.Fatal("per-primary backlog metrics do not reflect the admission threshold")
	}
	if _, err := s.Append(ctx, &messagepb.Send{ConversationId: ids[1], ClientMsgId: "blocked", Text: "wait"}); err != p.Unavailable {
		t.Fatal("budget not shared between tables", err)
	}
	if result, err := s.Append(ctx, &messagepb.Send{ConversationId: a, ClientMsgId: "original", Text: "first", Type: "text"}); err != nil || !proto.Equal(orig, result) {
		t.Fatal("replay blocked", err)
	}
	next, err := s.Append(ctx, &messagepb.Send{ConversationId: b, ClientMsgId: "other", Text: "available"})
	if err != nil {
		t.Fatal("unrelated primary blocked", err)
	}
	if _, err := s.ApplyMutation(ctx, &storepb.MutationRequest{Mutation: &messagepb.Mutation{ConversationId: b, MessageId: next.MessageId, OperationId: "react-" + a, Emoji: "👍"}}); err != p.Duplicate {
		t.Fatal("reused operation ID on another database", err)
	}
}

func TestShardLookupMetrics(t *testing.T) {
	dbs := shardPrimaries(t, 2)
	s := shardedStore(t, dbs, 2)
	sh := s.Route("g-example")
	ok := shardOperations.WithLabelValues(sh.label(), "lookup", "ok")
	failed := shardOperations.WithLabelValues(sh.label(), "lookup", "error")
	beforeOK, beforeErr := testutil.ToFloat64(ok), testutil.ToFloat64(failed)
	lookup := &messagepb.Lookup{ConversationId: "g-example", ClientMsgId: "unknown"}
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "u1"})
	if _, err := s.LookupCommit(ctx, lookup); err != p.Missing {
		t.Fatal("expected a missing receipt", err)
	}
	if testutil.ToFloat64(ok) != beforeOK+1 || testutil.ToFloat64(failed) != beforeErr {
		t.Fatal("normal receipt miss reported as a database error")
	}
	if err := sh.DB.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.LookupCommit(ctx, lookup); err == nil || testutil.ToFloat64(failed) != beforeErr+1 {
		t.Fatal("database failure not recorded")
	}
}

func TestReadyLayoutsDoNotRecreateLostData(t *testing.T) {
	for _, name := range []string{"outbox", "command_results", "messages_01", "timeline_heads_00"} {
		t.Run(name, func(t *testing.T) {
			dbs := shardPrimaries(t, 2)
			shardedStore(t, dbs, 2)
			if err := dbs[1].Migrator().DropTable(name); err != nil {
				t.Fatal(err)
			}
			for _, migrate := range []bool{true, false} {
				if _, err := OpenShards(t.Context(), dbs, 2, migrate); err == nil {
					t.Fatal("incomplete layout admitted")
				}
				if dbs[1].Migrator().HasTable(name) {
					t.Fatal("created a replacement table")
				}
			}
		})
	}
}
