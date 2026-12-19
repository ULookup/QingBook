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
	defer db.Close()
	if err = db.Migrate(ctx, Models); err != nil {
		t.Fatal(err)
	}
	s := &Service{DB: db}
	now := p.Now()
	turns := []Turn{
		{UID: "owner", ThreadID: "a", OperationID: "1", CreatedAt: now - 1, ExpiresAt: now + 60000},
		{UID: "owner", ThreadID: "a", OperationID: "2", CreatedAt: now, ExpiresAt: now - 1},
		{UID: "owner", ThreadID: "b", OperationID: "3", CreatedAt: now - 1, ExpiresAt: now + 60000, ActionID: "ref"},
		{UID: "other", ThreadID: "a", OperationID: "1", CreatedAt: now, ExpiresAt: now + 60000},
	}
	threads := []Thread{{UID: "owner", ThreadID: "a"}, {UID: "owner", ThreadID: "b"}, {UID: "owner", ThreadID: "c"}, {UID: "other", ThreadID: "c", LeaseUntil: now + 60000}}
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
	for _, model := range []any{&Thread{}, &Turn{}} {
		var n int64
		if err = db.Model(model).Count(&n).Error; err != nil || n != 3 {
			t.Fatalf("cleanup %T count %d, %v", model, n, err)
		}
	}
}
