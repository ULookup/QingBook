package messagestore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	messagepb "qingbook/internal/services/message/proto"
)

func queuedSend(ctx context.Context, key string, policy error) QueuedSend {
	return QueuedSend{
		Context:     p.WithIdentity(ctx, p.Identity{UID: "u-a", Trace: "trace-" + key}),
		Request:     &messagepb.Send{ConversationId: "g-test", ClientMsgId: key, Type: "text", Text: "body-" + key},
		PolicyError: policy, AcceptedAt: p.Now(),
	}
}

func TestQueuedAtomicResultsAndRedelivery(t *testing.T) {
	s := testStore(t)
	first := queuedSend(t.Context(), "first", nil)
	denied := queuedSend(t.Context(), "denied", p.Stale)
	last := queuedSend(t.Context(), "last", nil)
	conflict := queuedSend(t.Context(), "first", nil)
	conflict.Request.Text = "different"
	missing := queuedSend(t.Context(), "missing", nil)
	missing.Request.ReplyTo = "absent"
	batch := []QueuedSend{first, denied, conflict, first, missing, last}
	if err := s.DB.Callback().Create().After("gorm:create").Register("test:fail_queued", func(tx *gorm.DB) {
		if tx.Statement.Table == (p.Outbox{}).TableName() && tx.RowsAffected > 0 {
			tx.AddError(errors.New("injected outbox failure"))
		}
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.AppendQueued(t.Context(), batch); err == nil {
		t.Fatal("failed transaction acknowledged")
	}
	for _, model := range []any{TimelineHead{}, Message{}, SendFailure{}, ConversationEvent{}, p.Outbox{}} {
		var n int64
		if err := s.DB.Model(model).Count(&n).Error; err != nil || n != 0 {
			t.Fatalf("after rollback %T = %d, %v", model, n, err)
		}
	}
	if err := s.DB.Callback().Create().Remove("test:fail_queued"); err != nil {
		t.Fatal(err)
	}
	if err := s.AppendQueued(t.Context(), batch); err != nil {
		t.Fatal(err)
	}
	// Simulate an offset commit failure followed by a change of permissions.
	batch[0].PolicyError, batch[1].PolicyError = p.NotMember, nil
	if err := s.AppendQueued(t.Context(), batch); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		entry   QueuedSend
		seq     int64
		failure string
	}{{first, 1, ""}, {last, 2, ""}, {denied, 0, "EPOCH_STALE"}, {missing, 0, "NOT_FOUND"}} {
		got, err := s.InspectSend(test.entry.Context, test.entry.Request)
		if err != nil || got.Seq != test.seq || got.FailureCode != test.failure || (got.Status == "FAILED") != (test.failure != "") {
			t.Fatalf("wrong outcome for %s: %v, %v", test.entry.Request.ClientMsgId, got, err)
		}
	}
	if _, err := s.InspectSend(conflict.Context, conflict.Request); !errors.Is(err, p.Duplicate) {
		t.Fatal("changed digest did not conflict", err)
	}
	if _, err := s.Append(denied.Context, denied.Request); !errors.Is(err, p.Duplicate) {
		t.Fatal("sync retry overwrote rejected result", err)
	}
	if got, err := s.Append(first.Context, first.Request); err != nil || got.Seq != 1 {
		t.Fatal("sync retry lost committed result", err)
	}
	var rows []p.Outbox
	if err := s.DB.Find(&rows).Error; err != nil || len(rows) != 4 {
		t.Fatal("incorrect number of durable notifications", len(rows), err)
	}
	failures := 0
	for _, row := range rows {
		var event p.Event
		if json.Unmarshal(row.Payload, &event) != nil || bytes.Contains(row.Payload, []byte("body-")) {
			t.Fatal("payload leaked or invalid event")
		}
		if event.Kind == "send.failed" {
			failures++
			if len(event.Users) != 1 || event.Users[0] != "u-a" || event.Seq != 0 {
				t.Fatal("rejected send must only notify its sender")
			}
		}
	}
	if failures != 2 {
		t.Fatal("expected exactly two rejections")
	}
}

func TestQueuedRetryableAndInvalidBatches(t *testing.T) {
	s := testStore(t)
	good := queuedSend(t.Context(), "ok", nil)
	other := queuedSend(t.Context(), "other", nil)
	other.Request.ConversationId = "g-other"
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, batch := range [][]QueuedSend{
		nil, {good, {}}, {good, other}, {good, queuedSend(ctx, "canceled", nil)},
		{good, queuedSend(t.Context(), "timeout", context.DeadlineExceeded)},
		{good, queuedSend(t.Context(), "unavailable", p.Unavailable)},
		{good, queuedSend(t.Context(), "unknown", errors.New("RPC failed"))},
	} {
		if err := s.AppendQueued(t.Context(), batch); err == nil {
			t.Fatal("acknowledged an invalid or retryable batch")
		}
	}
	if _, err := s.InspectSend(good.Context, good.Request); !errors.Is(err, p.Missing) {
		t.Fatal("partial commit", err)
	}
}
