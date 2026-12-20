package assistant

import (
	"testing"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	assistantpb "qingbook/internal/services/assistant/proto"
)

func TestThreadPagesUseOnlyVisibleTurns(t *testing.T) {
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "owner"})
	db, err := p.Open(ctx, "assistant", "", t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if err = db.Migrate(ctx, Models); err != nil {
		t.Fatal(err)
	}
	s := &Service{DB: db}
	now := p.Now()
	turns := []Turn{
		{UID: "owner", ThreadID: "a", OperationID: "1", CreatedAt: now - 2, ExpiresAt: now + 60000},
		{UID: "owner", ThreadID: "a", OperationID: "2", CreatedAt: now - 1, ExpiresAt: now - 1, Question: "legacy"},
		{UID: "owner", ThreadID: "b", OperationID: "3", CreatedAt: now - 1, ExpiresAt: now + 60000, ActionID: "ref"},
		{UID: "other", ThreadID: "a", OperationID: "1", CreatedAt: now, ExpiresAt: now + 60000},
		{UID: "owner", ThreadID: "c", OperationID: "abandoned", ExpiresAt: now - 1},
	}
	threads := []Thread{
		{UID: "owner", ThreadID: "a", UpdatedAt: now - 1},
		{UID: "owner", ThreadID: "b", UpdatedAt: now - 1},
		{UID: "owner", ThreadID: "c"},
		{UID: "other", ThreadID: "c", LeaseUntil: now + 60000},
	}
	for _, rows := range []any{&turns, &threads, &Action{UID: "owner", ThreadID: "b", ActionID: "ref", ActionStatus: "confirmed", ResultID: "schedule"}} {
		if err = db.Create(rows).Error; err != nil {
			t.Fatal(err)
		}
	}
	first, err := s.ListAssistantThreads(ctx, &commonpb.Cursor{Limit: 1})
	if err != nil || len(first.Threads) != 1 || first.Threads[0].ThreadId != "b" || first.Next == "" {
		t.Fatalf("first page %v, %v", first, err)
	}
	second, err := s.ListAssistantThreads(ctx, &commonpb.Cursor{Limit: 1, Cursor: first.Next})
	if err != nil || len(second.Threads) != 1 || second.Threads[0].ThreadId != "a" || second.Threads[0].UpdatedAt != now-1 || second.Next != "" {
		t.Fatalf("second page %v, %v", second, err)
	}
	history, err := s.GetAssistantHistory(ctx, &assistantpb.ThreadQuery{ThreadId: "b"})
	if err != nil || len(history.Turns) != 1 || history.Turns[0].GetAction().GetResultId() != "schedule" {
		t.Fatalf("history %v, %v", history, err)
	}
	if err = s.Cleanup(ctx); err != nil {
		t.Fatal(err)
	}
	history, err = s.GetAssistantHistory(ctx, &assistantpb.ThreadQuery{ThreadId: "a"})
	if err != nil || len(history.Turns) != 2 || history.Turns[0].Question != "legacy" || history.Turns[0].ExpiresAt != 0 {
		t.Fatalf("legacy history %v, %v", history, err)
	}
	sources, err := s.GetTurnMemories(ctx, &assistantpb.TurnQuery{ThreadId: "a", OperationId: "2"})
	if err != nil || sources.Status != "unrecorded" || len(sources.Memories) != 0 {
		t.Fatalf("invented provenance for legacy turn %v, %v", sources, err)
	}
	for model, want := range map[any]int64{&Thread{}: 3, &Turn{}: 4} {
		var n int64
		if err = db.Model(model).Count(&n).Error; err != nil || n != want {
			t.Fatalf("cleanup %T count %d, %v", model, n, err)
		}
	}
}

func TestTurnSourcesRequireOwnerThreadAndLiveVersion(t *testing.T) {
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "owner"})
	db, err := p.Open(ctx, "assistant", "", t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if err = db.Migrate(ctx, Models); err != nil {
		t.Fatal(err)
	}
	s := &Service{DB: db}
	now := p.Now()
	for _, row := range []any{
		&Turn{UID: "owner", ThreadID: "first", OperationID: "op", CreatedAt: now, Question: "question", MemoryRevision: 1},
		&TurnMemory{UID: "owner", ThreadID: "first", OperationID: "op", Links: []memoryLink{
			{ID: "exposed", Version: 1, ProvidedAt: now},
			{ID: "changed", Version: 1, ProvidedAt: now},
			{ID: "inherited", Version: 1},
		}},
		&Memory{UID: "owner", MemoryID: "exposed", Version: 1, BodyText: "current", ContentHash: "a"},
		&Memory{UID: "owner", MemoryID: "changed", Version: 2, BodyText: "new", ContentHash: "b"},
		&Memory{UID: "owner", MemoryID: "inherited", Version: 1, BodyText: "indirect", ContentHash: "c"},
		&Memory{UID: "other", MemoryID: "exposed", Version: 1, BodyText: "private", ContentHash: "a"},
	} {
		if err := db.Create(row).Error; err != nil {
			t.Fatal(err)
		}
	}
	query := &assistantpb.TurnQuery{ThreadId: "first", OperationId: "op"}
	got, err := s.GetTurnMemories(ctx, query)
	if err != nil || got.Question != "question" || got.Status != "provided" || len(got.Memories) != 1 ||
		got.Memories[0].Memory.Text != "current" || got.Memories[0].ProvidedAt != now {
		t.Fatalf("provided records %v, %v", got, err)
	}
	if _, err := s.GetTurnMemories(p.WithIdentity(ctx, p.Identity{UID: "other"}), query); err != p.Missing {
		t.Fatalf("other owner returned %v", err)
	}
	query.ThreadId = "second"
	if _, err := s.GetTurnMemories(ctx, query); err != p.Missing {
		t.Fatalf("other thread returned %v", err)
	}
}

func TestAIClaimRecoveryAfterWorkerExit(t *testing.T) {
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "owner"})
	db, err := p.Open(ctx, "assistant", "", t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if err = db.Migrate(ctx, Models); err != nil {
		t.Fatal(err)
	}
	s := &Service{DB: db}
	req := &assistantpb.GroupSummaryRequest{OperationId: "first", ConversationId: "g-one", MembershipEpoch: 1}
	old, _, err := s.reserveAI(ctx, req.OperationId, req)
	if err != nil {
		t.Fatal(err)
	}
	expire := func(row *AIResult) {
		t.Helper()
		if err := db.Model(row).Update("lease_until", 1).Error; err != nil {
			t.Fatal(err)
		}
	}
	expire(old)
	fresh, _, err := s.reserveAI(ctx, req.OperationId, req)
	if err != nil || fresh.RecordID == old.RecordID {
		t.Fatal("no replacement for expired claim", err)
	}
	result := &assistantpb.AIRecord{Kind: "summary", ConversationId: "g-one", MembershipEpoch: 1, SourceIds: []string{"msg"}}
	if _, err = s.saveAI(ctx, old, result); err != obsolete {
		t.Fatal("old worker accepted", err)
	}
	s.releaseAI(ctx, old)
	if _, err = s.saveAI(ctx, fresh, result); err != nil {
		t.Fatal(err)
	}
	req.OperationId = "abandoned"
	abandoned, _, err := s.reserveAI(ctx, req.OperationId, req)
	if err != nil {
		t.Fatal(err)
	}
	expire(abandoned)
	if err = s.Cleanup(ctx); err != nil {
		t.Fatal(err)
	}
	var rows []AIResult
	if err = db.Find(&rows).Error; err != nil || len(rows) != 1 || rows[0].RecordID != fresh.RecordID || len(rows[0].Payload) == 0 {
		t.Fatalf("lost completed history or retained unfinished claim: %v", err)
	}
}
