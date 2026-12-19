package messagestore

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	storepb "qingbook/internal/services/message-store/proto"
	messagepb "qingbook/internal/services/message/proto"
)

func publishFixture(t *testing.T, dbs []*p.DB) {
	t.Helper()
	for _, db := range dbs {
		if err := db.Model(&p.Outbox{}).Where(p.Fields{"published_at": 0}).Update("published_at", p.Now()).Error; err != nil {
			t.Fatal(err)
		}
	}
}

func migrateFixture(t *testing.T, source, targets []*p.DB, sourceTables, targetTables int) {
	t.Helper()
	src := shardedStore(t, source, sourceTables)
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "u1"})
	ids := sampleConversations(t, src.Shards)
	original := make([]*messagepb.Commit, len(ids))
	for i, cid := range ids {
		original[i] = exerciseTimeline(t, src, ctx, cid)
	}
	if ok, err := src.ArchiveOnce(ctx, p.Now(), 10, true); err != nil || !ok {
		t.Fatalf("archive: %v %v", ok, err)
	}
	// Force several pages, including a page split within a 3-column key.
	for _, reject := range []bool{true, false} {
		for batch := range 2 {
			entries := make([]QueuedSend, copyPage)
			for i := range entries {
				entry := QueuedSend{Context: ctx, AcceptedAt: p.Now(), Request: &messagepb.Send{
					ConversationId: ids[0], ClientMsgId: fmt.Sprintf("extra-%t-%03d", reject, batch*copyPage+i), Text: "extra", Type: "text"}}
				if reject {
					entry.PolicyError = p.NotMember
				}
				entries[i] = entry
			}
			if err := src.AppendQueued(ctx, entries); err != nil {
				t.Fatal(err)
			}
		}
	}
	publishFixture(t, source)
	n := int64(len(ids))
	want := Report{Conversations: n, Messages: 2*n + 2*copyPage, Events: 3*n - 3 + 2*copyPage, Reactions: n, Segments: 1, Failures: n + 2*copyPage, Commands: n}
	report, err := Reshard(ctx, source, sourceTables, targets, targetTables)
	if err != nil || report != want || ReshardStage(err) != "complete" {
		t.Fatalf("migration: got %+v, want %+v: %v", report, want, err)
	}
	t.Logf("verified %+v", report)
	router, err := OpenShards(ctx, targets, targetTables, false)
	if err != nil {
		t.Fatal(err)
	}
	dst := &Service{Shards: router, Objects: src.Objects, AppendBatch: 16}
	for i, cid := range ids {
		for _, s := range []*Service{src, dst} {
			heads, err := s.GetHeads(ctx, &storepb.Conversations{ConversationIds: []string{cid}})
			if err != nil || len(heads.GetLastMutationSeq()) != 1 || heads.LastMutationSeq[0] != 3 {
				t.Fatal("mutation cursor changed during append, archive or resharding", heads, err)
			}
			commit, err := s.LookupCommit(ctx, &messagepb.Lookup{ConversationId: cid, ClientMsgId: "original"})
			if err != nil || !proto.Equal(commit, original[i]) {
				t.Fatalf("receipt readback failed: %v", err)
			}
			failure, err := s.LookupCommit(ctx, &messagepb.Lookup{ConversationId: cid, ClientMsgId: "blocked"})
			if err != nil || failure.Status != "FAILED" {
				t.Fatalf("rejection readback failed: %v", err)
			}
			items, err := s.ReadTargets(ctx, &messagepb.Targets{ConversationId: cid, MessageIds: []string{commit.MessageId}})
			if err != nil || len(items.Messages) != 1 || items.Messages[0].Text != "first" || items.Messages[0].Reactions["👍"] != 1 {
				t.Fatalf("content readback failed: %v", err)
			}
		}
		old := &storepb.MutationRequest{Mutation: &messagepb.Mutation{ConversationId: cid, MessageId: original[i].MessageId, OperationId: "react-" + cid, Emoji: "👍"}}
		replay, err := dst.ApplyMutation(ctx, old)
		if err != nil || replay.Seq != 3 || replay.Version != 1 {
			t.Fatal("replay after migration", err)
		}
		// A conflicting operation in another conversation must not poison
		// replay of the original, including receipts imported from 1x1.
		altered := proto.Clone(old).(*storepb.MutationRequest)
		altered.Mutation.ConversationId = cid + "-other"
		if _, err := dst.ApplyMutation(ctx, altered); err != p.Duplicate {
			t.Fatalf("accepted conflicting operation: %v", err)
		}
		if again, err := dst.ApplyMutation(ctx, old); err != nil || !proto.Equal(again, replay) {
			t.Fatal("lost original operation", err)
		}
	}
	for _, db := range targets {
		var n int64
		if err := db.Model(&p.Outbox{}).Count(&n).Error; err != nil || n != 0 {
			t.Fatal("historical event re-enqueued", err)
		}
	}
	next, err := dst.Append(ctx, &messagepb.Send{ConversationId: ids[0], ClientMsgId: "after", Text: "next"})
	if err != nil || next.Seq != 4+2*copyPage {
		t.Fatal("broken timeline after migration", err)
	}
}

func TestOfflineReshard(t *testing.T) {
	t.Run("legacy to multi", func(t *testing.T) { migrateFixture(t, shardPrimaries(t, 1), shardPrimaries(t, 2), 1, 4) })
	t.Run("merge databases", func(t *testing.T) { migrateFixture(t, shardPrimaries(t, 2), shardPrimaries(t, 1), 2, 1) })
	t.Run("new slot map", func(t *testing.T) { migrateFixture(t, shardPrimaries(t, 2), shardPrimaries(t, 4), 4, 2) })
}

func TestReshardRefusesUnsafeTargets(t *testing.T) {
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "u1"})
	src, dst := shardPrimaries(t, 1), shardPrimaries(t, 2)
	if got := ReshardStage(fmt.Errorf("private driver diagnostic")); got != "configuration_or_connection" {
		t.Fatal("unexpected diagnostic stage")
	}
	if _, err := Reshard(ctx, src, 1, dst, 2); ReshardStage(err) != "source_layout" {
		t.Fatal("accepted a source with no layout")
	}
	s := shardedStore(t, src, 1)
	exerciseTimeline(t, s, ctx, "g-abc")
	if _, err := Reshard(ctx, src, 1, dst, 2); ReshardStage(err) != "source_drain" {
		t.Fatal("accepted pending outbox")
	}
	publishFixture(t, src)
	if _, err := Reshard(ctx, src, 1, src, 2); ReshardStage(err) != "target_preflight" {
		t.Fatal("accepted source as target")
	}
	if err := dst[1].Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := Reshard(ctx, src, 1, dst, 2); err == nil {
		t.Fatal("accepted nonempty target")
	}
	tables, err := dst[0].Migrator().GetTables()
	if err != nil || len(tables) != 0 {
		t.Fatal("touched destination before preflight", tables, err)
	}
}

func TestReshardPreflightsCommandsBeforeCreatingTargets(t *testing.T) {
	for _, problem := range []string{"empty key", "non-hex digest", "empty receipt", "bad receipt", "unreadable receipt", "conflicting claim", "conflicting result"} {
		t.Run(problem, func(t *testing.T) {
			ctx := t.Context()
			src, dst := shardPrimaries(t, 2), shardPrimaries(t, 2)
			shardedStore(t, src, 1)
			row := p.CommandResult{CmdKey: p.Hash([]byte("key")), Digest: p.Hash([]byte("digest")), Result: []byte{8, 1}}
			other := row
			switch problem {
			case "empty key":
				row.CmdKey = ""
			case "non-hex digest":
				row.Digest = strings.Repeat("z", 64)
			case "empty receipt":
				row.Result = []byte{}
			case "bad receipt":
				row.Result = []byte{8, 0}
			case "unreadable receipt":
				row.Result = []byte{8}
			case "conflicting claim":
				row.Digest = p.Hash([]byte("other"))
				row.Result = nil
			case "conflicting result":
				row.Result = []byte{8, 2}
			}
			if err := src[0].Create(&row).Error; err != nil {
				t.Fatal(err)
			}
			if strings.HasPrefix(problem, "conflicting") {
				if err := src[1].Create(&other).Error; err != nil {
					t.Fatal(err)
				}
			}
			_, err := Reshard(ctx, src, 1, dst, 2)
			if got := ReshardStage(fmt.Errorf("context: %w", err)); got != "source_commands" {
				t.Fatalf("wrong failure stage %s: %v", got, err)
			}
			for _, db := range dst {
				names, err := db.Migrator().GetTables()
				if err != nil || len(names) != 0 {
					t.Fatalf("target changed on invalid source: %v %v", names, err)
				}
			}
		})
	}
}

func TestReshardLeavesFailedCopyIsolated(t *testing.T) {
	for _, problem := range []string{"orphan", "mismatch", "gap", "outside"} {
		t.Run(problem, func(t *testing.T) {
			ctx := p.WithIdentity(t.Context(), p.Identity{UID: "u1"})
			src, dst := shardPrimaries(t, 2), shardPrimaries(t, 2)
			s := shardedStore(t, src, 1)
			exerciseTimeline(t, s, ctx, "g-abc")
			publishFixture(t, src)
			switch problem {
			case "gap", "outside":
				events := s.Route("g-abc").DB.Where(p.Fields{"cid": "g-abc", "seq": 2})
				var err error
				if problem == "gap" {
					err = events.Delete(&ConversationEvent{}).Error
				} else {
					// Same number of events, with a missing and an extra seq.
					err = events.Model(&ConversationEvent{}).Update("seq", 4).Error
				}
				if err != nil {
					t.Fatal(err)
				}
			case "orphan":
				if err := src[0].Create(&Reaction{MID: "missing", UID: "u"}).Error; err != nil {
					t.Fatal(err)
				}
			case "mismatch":
				// Return a changed value on the verification pass, with
				// exactly the same number of rows and primary keys.
				for _, db := range dst {
					err := db.Callback().Query().After("gorm:query").Register("test:corrupt", func(q *gorm.DB) {
						rows, ok := q.Statement.Dest.(*[]Message)
						if ok && len(*rows) > 0 {
							(*rows)[0].CreatedAt++
						}
					})
					if err != nil {
						t.Fatal(err)
					}
				}
			}
			wantStage := "copy"
			if problem == "outside" || problem == "mismatch" {
				wantStage = "verify"
			}
			_, err := Reshard(ctx, src, 1, dst, 2)
			if got := ReshardStage(fmt.Errorf("operator context: %w", err)); got != wantStage {
				t.Fatalf("failure stage %s, want %s", got, wantStage)
			}
			for _, migrate := range []bool{false, true} {
				if _, err := OpenShards(ctx, dst, 2, migrate); err == nil || !strings.Contains(err.Error(), "incomplete offline copy") {
					t.Fatalf("incomplete copies must never serve traffic: %v", err)
				}
			}
		})
	}
}

// Optional integration fixture: four dedicated empty schemas, one DSN per
// line. The test deliberately leaves them intact for post-test verification.
func TestMySQLReshard(t *testing.T) {
	path := os.Getenv("QS_TEST_RESHARD_DSN_FILE")
	if path == "" {
		t.Skip("[requires:replication] no disposable MySQL schemas configured")
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	names := strings.Split(strings.TrimSpace(string(b)), "\n")
	if len(names) != 4 {
		t.Fatal("expected four empty MySQL schemas")
	}
	dbs := make([]*p.DB, 4)
	for i, dsn := range names {
		if strings.TrimSpace(dsn) == "" {
			t.Fatal("empty DSN")
		}
		db, err := p.Open(t.Context(), "message-store", dsn, "", 4)
		if err != nil {
			t.Fatalf("open schema %d: %T", i, err)
		}
		t.Cleanup(func() { _ = db.Close() })
		names, err := db.Migrator().GetTables()
		if err != nil || len(names) != 0 {
			t.Fatal("expected empty test schema", i)
		}
		dbs[i] = db
	}
	migrateFixture(t, dbs[:2], dbs[2:], 2, 4)
}

func TestReshardUncommittedClaimAndOldResult(t *testing.T) {
	source, targets := shardPrimaries(t, 2), shardPrimaries(t, 4)
	src := shardedStore(t, source, 2)
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "u1"})
	cid := "g-original"
	sh := src.Route(cid)
	m, err := src.Append(ctx, &messagepb.Send{ConversationId: cid, ClientMsgId: "first", Text: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	// Choose two operation keys that require a cross-database claim.
	ops := []string{}
	for i := 0; len(ops) < 2; i++ {
		id := fmt.Sprintf("op-%d", i)
		if src.Route(p.CommandKey("u1", "mutation", id)).DB != sh.DB {
			ops = append(ops, id)
		}
	}
	first := &storepb.MutationRequest{Mutation: &messagepb.Mutation{ConversationId: cid, MessageId: m.MessageId, OperationId: ops[0], Emoji: "👍"}}
	prior, err := src.ApplyMutation(ctx, first)
	if err != nil || prior.Seq != 2 {
		t.Fatalf("initial mutation %v %v", prior, err)
	}
	// Abort after the claim commits but before its effect can be committed.
	if err := sh.DB.Callback().Create().After("gorm:create").Register("test:disk_full", func(q *gorm.DB) {
		if q.Statement.Table == "outbox" {
			q.AddError(p.Unavailable)
		}
	}); err != nil {
		t.Fatal(err)
	}
	recall := &storepb.MutationRequest{Mutation: &messagepb.Mutation{ConversationId: cid, MessageId: m.MessageId, OperationId: ops[1]}, Recall: true}
	if _, err := src.ApplyMutation(ctx, recall); err == nil {
		t.Fatal("injected failure was ignored")
	}
	publishFixture(t, source)
	report, err := Reshard(ctx, source, 2, targets, 2)
	if err != nil || report.Commands != 2 || report.Events != 2 {
		t.Fatalf("copy claims %+v: %v", report, err)
	}
	dst := shardedStore(t, targets, 2)
	// A digest reservation is not a successful recall. The failure must be
	// retried and its receipt must be tied to a real timeline event.
	for range 2 {
		ack, err := dst.ApplyMutation(ctx, recall)
		if err != nil || ack.Seq != 3 {
			t.Fatalf("resuming claimed recall %v %v", ack, err)
		}
	}
	meta, err := dst.ReadMetadata(ctx, &messagepb.Targets{ConversationId: cid, MessageIds: []string{m.MessageId}})
	if err != nil || len(meta.Messages) != 1 || !meta.Messages[0].Recalled {
		t.Fatalf("recall not committed: %v", err)
	}
	if replay, err := dst.ApplyMutation(ctx, first); err != nil || !proto.Equal(replay, prior) {
		t.Fatalf("pre-recall result changed %v %v", replay, err)
	}
}

func TestReshardCommandMergeAcrossPages(t *testing.T) {
	ctx := t.Context()
	source, targets := shardPrimaries(t, 2), shardPrimaries(t, 2)
	shardedStore(t, source, 1)
	rows := make([]p.CommandResult, 2*copyPage+1)
	for i := range rows {
		id := fmt.Sprintf("op-%d", i)
		rows[i] = p.CommandResult{CmdKey: p.CommandKey("sender", "mutation", id), Digest: p.Hash([]byte(id))}
	}
	// Each command has a nil claim in one primary and a result in the other.
	for index, db := range source {
		for i := range rows {
			rows[i].Result = nil
			if i%2 == index {
				rows[i].Result = []byte{8, byte(i%127 + 1)}
			}
		}
		if err := db.CreateInBatches(rows, copyPage).Error; err != nil {
			t.Fatal(err)
		}
	}
	report, err := Reshard(ctx, source, 1, targets, 1)
	if err != nil || report.Commands != int64(len(rows)) {
		t.Fatalf("merged commands %v: %v", report, err)
	}
	router, err := OpenShards(ctx, targets, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	for i, row := range rows {
		var got p.CommandResult
		err := router.Route(row.CmdKey).DB.Where(p.Fields{"cmd_key": row.CmdKey}).Take(&got).Error
		if err != nil || len(got.Result) != 2 || got.Result[1] != byte(i%127+1) {
			t.Fatalf("lost merged receipt %d: %v", i, err)
		}
	}
}
