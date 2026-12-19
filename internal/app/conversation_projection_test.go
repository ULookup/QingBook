package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"qingbook/internal/events"
	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	"qingbook/internal/services/conversation"
)

func projectionCounts(t *testing.T) map[string]float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]float64{}
	for _, family := range families {
		for _, metric := range family.Metric {
			if len(metric.Label) != 1 {
				continue
			}
			name := metric.Label[0].GetValue()
			switch family.GetName() {
			case "qs_events_total":
				counts[name] = metric.GetCounter().GetValue()
			case "qs_duration_seconds":
				counts[name] = float64(metric.GetHistogram().GetSampleCount())
			}
		}
	}
	return counts
}

func TestProjectConversationBatch(t *testing.T) {
	ctx := t.Context()
	c := Config{DataDir: t.TempDir(), AutoMigrate: true, MaxOpen: 1}
	db, err := c.openDatabase(ctx, "conversation")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	a := &Runtime{Conversation: &conversation.Service{DB: db}}
	project := a.projections()[events.ProjectorGroup]
	if err = project(ctx, nil); err != nil {
		t.Fatal(err)
	}

	prev := otel.GetTracerProvider()
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(tp)
	defer otel.SetTracerProvider(prev)
	defer tp.Shutdown(context.Background())

	batch := []p.Event{
		{Kind: "conversation.changed", CID: "g-b", Seq: 9},
		{Kind: "member.changed", CID: "g-b", Epoch: 7, Users: []string{"u"}},
		{Kind: "conversation.changed", CID: "g-a", Seq: 1},
		{Kind: "receipt.changed", CID: "g-b", Users: []string{"u"}, Ranges: []*commonpb.Span{{Start: 2, End: 4}}},
		{Kind: "conversation.changed", CID: "g-b", Seq: 8},
		{Kind: "conversation.changed", CID: "g-a", Seq: 3},
		{Kind: "conversation.changed", CID: "g-a", Seq: 3},
	}
	wantTraces := make(map[string]int)
	for i := range batch {
		e := &batch[i]
		e.ID = fmt.Sprintf("event-%d", i)
		e.Trace = fmt.Sprintf("%032x", i+1)
		e.Parent = "00-" + e.Trace + "-0000000000000001-01"
		wantTraces[e.Trace] = 1
	}
	original, _ := json.Marshal(batch)
	before := projectionCounts(t)
	if err = project(ctx, batch); err != nil {
		t.Fatal(err)
	}
	after := projectionCounts(t)
	for metric, want := range map[string]float64{"conversation_projected_heads": 2, "conversation_merged_events": 3, "conversation_projection_tx": 1} {
		if got := after[metric] - before[metric]; got != want {
			t.Fatalf("%s delta %v, want %v", metric, got, want)
		}
	}
	raw, _ := json.Marshal(batch)
	if !bytes.Equal(raw, original) {
		t.Fatal("shared event batch was modified")
	}
	gotTraces := make(map[string]int)
	for _, span := range recorder.Ended() {
		if span.Name() == "conversation.project" {
			gotTraces[span.SpanContext().TraceID().String()]++
		}
	}
	if !maps.Equal(gotTraces, wantTraces) {
		t.Fatalf("per-event traces %v", gotTraces)
	}

	// A lost consumer acknowledgement must not duplicate user revisions or hints.
	for _, replay := range [][]p.Event{batch, batch[1:2], batch[2:3]} {
		if err = project(ctx, replay); err != nil {
			t.Fatal(err)
		}
	}
	var heads []conversation.ConversationIndex
	if err = db.Order(p.Asc("cid")).Find(&heads).Error; err != nil || len(heads) != 2 || heads[0].Seq != 3 || heads[1].Seq != 9 {
		t.Fatalf("heads %v, err %v", heads, err)
	}
	page, err := a.Conversation.PullChanges(p.WithIdentity(ctx, p.Identity{UID: "u"}), &commonpb.Cursor{})
	if err != nil || page.Revision != 2 || len(page.Changes) != 2 ||
		page.Changes[0].Kind != "member.changed" || page.Changes[0].MembershipEpoch != 7 ||
		page.Changes[1].Kind != "receipt.changed" || len(page.Changes[1].Viewed) != 1 || page.Changes[1].Viewed[0].End != 4 {
		t.Fatalf("personal changes %v, err %v", page, err)
	}
	var out []p.Outbox
	if err = db.Find(&out).Error; err != nil || len(out) != 2 {
		t.Fatalf("notifications %d, err %v", len(out), err)
	}
	wantNotifications := map[int64]string{1: batch[1].Trace, 2: batch[3].Trace}
	for _, row := range out {
		var e p.Event
		if err = json.Unmarshal(row.Payload, &e); err != nil || e.Kind != "user.changed" || e.Trace != wantNotifications[e.Revision] {
			t.Fatal("lost notification identity")
		}
		delete(wantNotifications, e.Revision)
	}

	// A failed transaction must be visible on every coalesced source trace.
	recorder.Reset()
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	if err = project(stopped, batch); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	if len(recorder.Ended()) != 5 {
		t.Fatalf("failed head spans %d", len(recorder.Ended()))
	}
	for _, span := range recorder.Ended() {
		if span.Status().Code != codes.Error {
			t.Fatal("failed projection trace marked successful")
		}
	}
}
