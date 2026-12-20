package assistant

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant/memory"
)

func historyFixture(t *testing.T, n int, body func(int) string) (*Service, *reservation) {
	t.Helper()
	ctx := t.Context()
	db, err := p.Open(ctx, "assistant", "", t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err = db.Migrate(ctx, Models); err != nil {
		t.Fatal(err)
	}
	x := &reservation{uid: "owner", thread: "here", lease: "held", usesHistory: true,
		policy: memory.Policy{UID: "owner", Enabled: true, Version: 1, History: 2, Notice: memory.NoticeVersion}}
	x.contextEnabled, x.asOf = true, p.Now()
	x.search = historyIntent{Scope: "other_threads", Topic: "杭州行程", From: x.asOf - 10000, Until: x.asOf + 10000}
	thread := Thread{UID: x.uid, ThreadID: x.thread, LeaseID: x.lease, LeaseUntil: x.asOf + 60000}
	turns, links, index := []Turn{}, []TurnMemory{}, []turnContext{}
	for i := 0; i <= n; i++ {
		// #0 is exactly the immutable cutoff. The first older turn
		// belongs to this thread and still consumes the bounded scan.
		id := fmt.Sprintf("op-%03d", i)
		tid := "other"
		if i == 1 {
			tid = x.thread
		}
		row := Turn{UID: x.uid, ThreadID: tid, OperationID: id, CreatedAt: x.asOf - int64(i),
			MemoryRevision: x.policy.PlainRevision(), Question: body(i), Answer: "not eligible"}
		turns = append(turns, row)
		links = append(links, TurnMemory{UID: x.uid, ThreadID: tid, OperationID: id})
		index = append(index, turnContext{UID: x.uid, ThreadID: tid, OperationID: id, CreatedAt: row.CreatedAt, Kind: sourceKind,
			Epoch: x.policy.Version, History: x.policy.History, Notice: x.policy.Notice, BodyBytes: len(row.Question)})
	}
	for _, rows := range []any{&x.policy, &thread, &turns, &links, &index} {
		if err = db.CreateInBatches(rows, 32).Error; err != nil {
			t.Fatal(err)
		}
	}
	return &Service{DB: db}, x
}

func TestHistoryPoolFixedWindow(t *testing.T) {
	s, x := historyFixture(t, historyCandidates+1, func(i int) string { return fmt.Sprintf("杭州%d", i) })
	q := s.DB.WithContext(t.Context())
	pool, err := x.readHistoryPool(q)
	if err != nil || !pool.partial || len(pool.rows) != historyCandidates-1 {
		t.Fatalf("candidate cap: %v, %d, %v", pool.partial, len(pool.rows), err)
	}
	for _, r := range pool.rows {
		if r.Answer != "" || r.ThreadID == x.thread || r.CreatedAt >= x.asOf || r.OperationID == "op-129" {
			t.Fatalf("outside eligible window: %+v", r)
		}
	}
	x.search.Scope = "thread"
	pool, err = x.readHistoryPool(q)
	if err != nil || pool.partial || len(pool.rows) != 1 || pool.rows[0].OperationID != "op-001" {
		t.Fatalf("same thread selection: %+v, %v", pool, err)
	}
	x.search.Scope = "other_threads"
	x.search.From, x.search.Until = x.asOf-23, x.asOf-20
	pool, err = x.readHistoryPool(q)
	if err != nil || pool.partial || len(pool.rows) != 3 || pool.index["op-023"].CreatedAt != x.search.From {
		t.Fatalf("date window: %+v, %v", pool, err)
	}
}

func TestHistoryPoolByteBudget(t *testing.T) {
	text := strings.Repeat("杭", 4000)
	s, x := historyFixture(t, 60, func(int) string { return text })
	pool, err := x.readHistoryPool(s.DB.WithContext(t.Context()))
	if err != nil || !pool.partial || len(pool.rows) != historyBodyBytes/len(text) {
		t.Fatalf("byte cap: %d rows, partial %v, err %v", len(pool.rows), pool.partial, err)
	}
}

func TestHistoryConnectionWaitUsesSearchBudget(t *testing.T) {
	s, x := historyFixture(t, 2, func(int) string { return "杭州去博物馆。" })
	in := request{Messages: []message{{Role: "assistant", Calls: []toolCall{{ID: "lookup"}}}}}
	query := historyQuery{Query: "杭州", From: x.search.From, Until: x.search.Until, Limit: 1}
	h := &historyRound{x: x, remaining: 40 * time.Millisecond}
	// Hold the only SQLite connection. A queued search must be cancelable
	// without spending the full model timeout or reading any source text.
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	err := s.DB.WithContext(ctx).Connection(func(_ *gorm.DB) error {
		return h.search(ctx, s, time.UTC, &in, query, 4096)
	})
	if err != timedOut || ctx.Err() != nil || h.loaded || h.remaining > 0 {
		t.Fatalf("queued lookup: err=%v parent=%v loaded=%t remaining=%v", err, ctx.Err(), h.loaded, h.remaining)
	}
	h.remaining = historyWorkTime
	if err := h.search(ctx, s, time.UTC, &in, query, 4096); err != nil || len(h.prior) != 1 || s.DB.Stats().InUse != 0 {
		t.Fatalf("lookup did not resume and release its connection: err=%v results=%d", err, len(h.prior))
	}
}

func TestHistoryExchangeWireBudgetAndCancellation(t *testing.T) {
	s, x := historyFixture(t, 6, func(i int) string {
		return fmt.Sprintf("杭州第%d站%s。", i, strings.Repeat("&", 140))
	})
	base := func() request {
		return request{Model: "test", Stream: true, Messages: []message{
			{Role: "user", Content: "查其他助手会话的杭州行程"},
			{Role: "assistant", Calls: []toolCall{{ID: "lookup"}}},
		}}
	}
	wire, _ := json.Marshal(base())
	h := &historyRound{x: x, remaining: historyWorkTime}
	query := historyQuery{Query: "杭州", From: x.search.From, Until: x.search.Until, Order: "newest", Limit: 5}
	in := base()
	if err := h.search(t.Context(), s, time.UTC, &in, query, int32(len(wire)+1)); err != tooLarge || h.loaded {
		t.Fatal("no space for a result should reject before retrieval", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	in = base()
	if err := h.search(ctx, s, time.UTC, &in, query, 4096); err != context.Canceled || h.loaded {
		t.Fatal("canceled lookup read the database", err)
	}
	in = base()
	if err := h.search(t.Context(), s, time.UTC, &in, query, 24576); err != nil {
		t.Fatal(err)
	}
	after, _ := json.Marshal(in)
	var output historyResult
	if err := json.Unmarshal([]byte(in.Messages[2].Content), &output); err != nil {
		t.Fatal(err)
	}
	n := len(output.Hits)
	if output.Status != "partial" || n == 0 || n == 5 || len(after)-len(wire) > 3072 || len(h.prior) != n || len(x.card.Refs) != n || len(x.sources) != n {
		t.Fatalf("incorrect fit: hits=%d bytes=%d prior=%d refs=%d", n, len(after)-len(wire), len(h.prior), len(x.card.Refs))
	}
	for i, hit := range output.Hits {
		if hit.Text != fmt.Sprintf("杭州第%d站%s。", i+2, strings.Repeat("&", 140)) {
			t.Fatal("trimmed a quote instead of a whole result")
		}
	}
	in = base()
	if err := h.search(t.Context(), s, time.UTC, &in, query, int32(len(wire)+200)); err != nil {
		t.Fatal(err)
	}
	if !fits(in, int32(len(wire)+200)) || !strings.Contains(in.Messages[2].Content, `"hits":[]`) || len(x.sources) != n {
		t.Fatal("trimmed candidates became dependencies")
	}
	h.remaining = 0
	in = base()
	if err := h.search(t.Context(), s, time.UTC, &in, query, 4096); err != timedOut {
		t.Fatalf("exhausted local deadline: %v", err)
	}
}

func TestHistoryRejectsChangedProjection(t *testing.T) {
	const original = "杭州去博物馆。"
	s, x := historyFixture(t, 2, func(int) string { return original })
	lookup := turnContext{UID: x.uid, OperationID: "lookup", ThreadID: x.thread, CreatedAt: x.asOf + 1,
		Kind: lookupKind, Scope: x.search.Scope, Epoch: x.policy.Version, History: x.policy.History, Notice: x.policy.Notice, RenderVersion: historyRenderVersion}
	card := sampleCard(original)
	card.Refs[0].OperationID, card.Refs[0].CreatedAt = "op-002", x.asOf-2
	card.Use = []int{1}
	raw, err := json.Marshal(card)
	if err != nil {
		t.Fatal(err)
	}
	lookup.Refs, lookup.Digest = raw, p.Hash(raw)
	if err := s.DB.Create(&lookup).Error; err != nil {
		t.Fatal(err)
	}
	load := func() string {
		t.Helper()
		rows := []Turn{{ThreadID: x.thread, OperationID: lookup.OperationID, CreatedAt: lookup.CreatedAt, Answer: unavailableHistory}}
		if err := restoreHistory(s.DB.WithContext(t.Context()), x.uid, rows); err != nil {
			t.Fatal(err)
		}
		return rows[0].Answer
	}
	if !strings.Contains(load(), original) {
		t.Fatal("valid reference missing")
	}
	// A syntactically valid replacement date must not falsify a citation,
	// even when the quoted text and its digest are unchanged.
	card.Refs[0].Date = "2000-01-01"
	replacement, err := json.Marshal(card)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.DB.Model(&lookup).Update("refs", replacement).Error; err != nil {
		t.Fatal(err)
	}
	if text := load(); text != unavailableHistory {
		t.Fatalf("changed projection rendered: %s", text)
	}
}
