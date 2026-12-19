package messagestore

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	messagepb "qingbook/internal/services/message/proto"
)

func testStore(t *testing.T) *Service {
	t.Helper()
	db, err := p.Open(t.Context(), "message-store", "", t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Migrate(t.Context(), Models); err != nil {
		t.Fatal(err)
	}
	return &Service{DB: db, AppendBatch: 16}
}

type sendTest struct {
	uid, id, text, quote, trace string
	cancelled                   bool
}

type response struct {
	commit *messagepb.Commit
	err    error
}

// Hold the first queue turn until every test request is waiting. This exercises
// the real Append path without depending on scheduler or database timings.
func queued(t *testing.T, s *Service, sends []sendTest) []response {
	t.Helper()
	const cid = "g-test"
	s.writes.enter(cid, new(appendCall))
	out := make([]response, len(sends))
	done := make(chan struct{}, len(sends))
	deadline := time.Now().Add(5 * time.Second)
	for i, test := range sends {
		ctx, cancel := context.WithDeadline(t.Context(), deadline)
		defer cancel()
		if test.cancelled {
			cancel()
		}
		ctx = p.WithIdentity(ctx, p.Identity{UID: test.uid, Trace: test.trace})
		go func() {
			req := &messagepb.Send{ConversationId: cid, ClientMsgId: test.id, Text: test.text, Type: "text", ReplyTo: test.quote}
			out[i].commit, out[i].err = s.Append(ctx, req)
			done <- struct{}{}
		}()
		for {
			s.writes.mu.Lock()
			count := len(s.writes.waiting[cid])
			s.writes.mu.Unlock()
			if count == i+1 {
				break
			}
			if time.Now().After(deadline) {
				s.writes.leave(cid, s.AppendBatch)
				t.Fatal("failed to assemble write batch")
			}
			time.Sleep(time.Millisecond)
		}
	}
	s.writes.leave(cid, s.AppendBatch)
	for range sends {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("queue did not drain")
		}
	}
	s.writes.mu.Lock()
	defer s.writes.mu.Unlock()
	if len(s.writes.waiting) != 0 {
		t.Fatal("idle conversation retained")
	}
	return out
}

func TestBatchIsolationAndTrace(t *testing.T) {
	s := testStore(t)
	input := []sendTest{
		{uid: "u-a", id: "skip", text: "expired", cancelled: true},
		{uid: "u-a", id: "1", text: "one", trace: "trace-a"},
		{uid: "u-a", id: "1", text: "one", trace: "retry"},
		{uid: "u-a", id: "1", text: "conflict"},
		{uid: "u-b", id: "1", text: "two", trace: "trace-b"},
		{uid: "u-c", id: "2", text: "bad quote", quote: "m-not-here"},
	}
	results := queued(t, s, input)
	for i, code := range []string{"CANCELED", "OK", "OK", "IDEMPOTENCY_CONFLICT", "OK", "NOT_FOUND"} {
		if got := p.Code(results[i].err); got != code {
			t.Fatalf("item %d: got %s, want %s", i, got, code)
		}
	}
	if results[1].commit.Seq != 1 || results[4].commit.Seq != 2 || results[1].commit.MessageId != results[2].commit.MessageId {
		t.Fatal("invalid batch mapping")
	}
	// The same keys in the next transaction also return the original results.
	replayed := queued(t, s, input[1:5])
	if replayed[0].commit.MessageId != results[1].commit.MessageId || replayed[3].commit.MessageId != results[4].commit.MessageId {
		t.Fatal("stored results were not reused")
	}
	var rows []p.Outbox
	if err := s.DB.Select("payload").Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	seen := map[int64]string{}
	for _, row := range rows {
		var e p.Event
		if err := json.Unmarshal(row.Payload, &e); err != nil {
			t.Fatal(err)
		}
		if seen[e.Seq] != "" {
			t.Fatal("duplicate event")
		}
		seen[e.Seq] = e.Trace
	}
	if len(seen) != 2 || seen[1] != "trace-a" || seen[2] != "trace-b" {
		t.Fatalf("unexpected outbox traces: %v", seen)
	}
}

func TestBatchFailureRollsBackFollowers(t *testing.T) {
	s := testStore(t)
	// Inject a failure after the outbox batch has actually been written.
	err := s.DB.Callback().Create().After("gorm:create").Register("test:outbox_full", func(tx *gorm.DB) {
		if tx.Statement.Table == (p.Outbox{}).TableName() && tx.RowsAffected > 1 {
			tx.AddError(errors.New("no space"))
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	input := []sendTest{{uid: "u-a", id: "1", text: "one"}, {uid: "u-b", id: "2", text: "two"}, {uid: "u-a", id: "3", text: "three"}}
	for _, r := range queued(t, s, input) {
		if r.err == nil || r.commit != nil {
			t.Fatal("provisional result escaped rollback")
		}
	}
	for _, model := range []any{&TimelineHead{}, &Message{}, &ConversationEvent{}, &p.Outbox{}} {
		var n int64
		if err := s.DB.Model(model).Count(&n).Error; err != nil || n != 0 {
			t.Fatalf("%T remained after rollback: %d, %v", model, n, err)
		}
	}
	if err := s.DB.Callback().Create().Remove("test:outbox_full"); err != nil {
		t.Fatal(err)
	}
	s.AppendBatch = 2
	for i, r := range queued(t, s, input) {
		if r.err != nil || r.commit.GetSeq() != int64(i+1) {
			t.Fatalf("bad sequence after retry: %v", r)
		}
	}
}
