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
	for _, rows := range []any{&turns, &threads, &Action{UID: "owner", ThreadID: "b", ActionID: "ref", ActionKind: "create_schedule", ActionStatus: "confirmed", ResultID: "schedule"}} {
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
	if err == nil || sources != nil {
		t.Fatalf("invented provenance for legacy turn %v, %v", sources, err)
	}
	for model, want := range map[any]int64{&Thread{}: 3, &Turn{}: 4} {
		var n int64
		if err = db.Model(model).Count(&n).Error; err != nil || n != want {
			t.Fatalf("cleanup %T count %d, %v", model, n, err)
		}
	}
}

func TestLegacyMemoryActionsStayPrivate(t *testing.T) {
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
		&Turn{UID: "owner", ThreadID: "first", OperationID: "op", CreatedAt: now, ActionID: "proposal", ToolsUsed: "current_time,prepare_memory"},
		&Action{UID: "owner", ActionID: "proposal", ThreadID: "first", ActionKind: "save_memory", Version: 1, ActionStatus: "confirmed", ResultID: "hidden"},
	} {
		if err = db.Create(row).Error; err != nil {
			t.Fatal(err)
		}
	}
	h, err := s.GetAssistantHistory(ctx, &assistantpb.ThreadQuery{ThreadId: "first", OperationId: "op"})
	if err != nil || len(h.Turns) != 1 || h.Turns[0].Action != nil || len(h.Turns[0].Tools) != 1 || h.Turns[0].Tools[0] != "current_time" {
		t.Fatalf("exposed old action: %v %v", h, err)
	}
	if _, err = s.ConfirmAssistantAction(ctx, &assistantpb.ActionDecision{ActionId: "proposal", ExpectedVersion: 1}); err != p.Missing {
		t.Fatal("legacy action permitted", err)
	}
	if _, err = s.RejectAssistantAction(ctx, &assistantpb.ActionDecision{ActionId: "proposal", ExpectedVersion: 1}); err != p.Missing {
		t.Fatal("legacy action lookup permitted", err)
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
