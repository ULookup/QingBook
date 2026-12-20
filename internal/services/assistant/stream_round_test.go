package assistant

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	p "qingbook/internal/platform"
	assistantpb "qingbook/internal/services/assistant/proto"
	calendarpb "qingbook/internal/services/calendar/proto"
)

// The provider withholds its final event. A preview must arrive anyway,
// and every failure path must interrupt the outstanding HTTP read.
func TestStreamInterruptedRequest(t *testing.T) {
	for _, mode := range []string{"cancel", "send failed", "revoked", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			closed := make(chan struct{})
			stop := make(chan struct{})
			defer close(stop)
			checking := make(chan struct{})
			sent := make(chan struct{})
			s, c := localStreamModel(t, func(w http.ResponseWriter, r *http.Request) {
				defer close(closed)
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "text/event-stream; charset=UTF-8")
				_, _ = io.WriteString(w, strings.ReplaceAll(streamText("首段", ""), "\n", "\r\n"))
				w.(http.Flusher).Flush()
				tick := time.NewTicker(20 * time.Millisecond)
				defer tick.Stop()
				authorization := checking
				for {
					select {
					case <-r.Context().Done():
						return
					case <-stop:
						return
					case <-authorization:
						authorization = nil
						_, _ = io.WriteString(w, streamText("撤权期间", ""))
						w.(http.Flusher).Flush()
						close(sent)
					case <-tick.C:
						_, _ = io.WriteString(w, ": heartbeat\n\n")
						w.(http.Flusher).Flush()
					}
				}
			})
			timeout, want := 3*time.Second, error(context.Canceled)
			switch mode {
			case "send failed":
				want = p.Forbidden
			case "revoked":
				want = obsolete
			case "deadline":
				timeout, want = 250*time.Millisecond, timedOut
			}
			ctx, cancel := context.WithTimeout(t.Context(), timeout)
			defer cancel()
			var events previews
			check := func(ctx context.Context) error {
				if mode == "revoked" && len(events) > 0 {
					close(checking)
					select {
					case <-sent:
						return obsolete
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			}
			emit := func(u *assistantpb.AssistantUpdate) error {
				if err := events.emit(u); err != nil {
					return err
				}
				switch mode {
				case "cancel":
					cancel()
				case "send failed":
					return p.Forbidden
				}
				return nil
			}
			_, err := s.guardedResponse(ctx, c, request{Stream: true}, check, emit)
			if err != want || !slices.Equal(events, []string{"首段"}) {
				t.Fatalf("interruption delivered %q with %v, want %v", events, err, want)
			}
			select {
			case <-closed:
			case <-time.After(time.Second):
				t.Fatal("upstream was left reading")
			}
		})
	}
}

type streamCalendar struct {
	calendarpb.CalendarClient
	queries atomic.Int32
}

func (c *streamCalendar) CheckAvailability(ctx context.Context, q *calendarpb.CalendarQuery, _ ...grpc.CallOption) (*calendarpb.Availability, error) {
	c.queries.Add(1)
	if q.ToTime-q.FromTime != time.Hour.Milliseconds() || q.Limit != 1 {
		return nil, p.Invalid
	}
	return &calendarpb.Availability{Busy: true}, ctx.Err()
}

func TestStreamToolRounds(t *testing.T) {
	first := streamText("暂时结论", "") +
		streamCalls(`{"index":1,"id":"busy","type":"function","function":{"name":"check_","arguments":"{\"start\":\"2099-05-01T12:00:00Z\","}}`, "") +
		streamEvent(`{"content":"内部文本","tool_calls":[{"index":0,"id":"time","type":"function","function":{"name":"current_time","arguments":"{"}}]}`, "") +
		streamCalls(`{"index":1,"function":{"name":"availability","arguments":"\"end\":\"2099-05-01T13:00:00Z\"}"}},{"index":0,"function":{"arguments":"}"}}`, "tool_calls") + streamDone
	var count atomic.Int32
	s, c := localStreamModel(t, func(w http.ResponseWriter, r *http.Request) {
		var in request
		if r.Header.Get("Accept") != "text/event-stream" || r.Header.Get("Authorization") != "Bearer "+streamKey ||
			json.NewDecoder(r.Body).Decode(&in) != nil || !in.Stream || in.Thinking["type"] != "disabled" {
			t.Error("invalid stream configuration")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if count.Add(1) == 1 {
			if len(in.Tools) != 3 || len(in.Messages) != 2 {
				t.Error("invalid tool advertisement")
			}
			_, _ = io.WriteString(w, first)
			return
		}
		if len(in.Tools) != 0 || len(in.Messages) != 5 || in.Messages[2].Role != "assistant" ||
			in.Messages[3].CallID != "time" || in.Messages[4].CallID != "busy" || in.Messages[4].Content != `{"busy":true}` {
			t.Error("mixed up tool responses")
		}
		_, _ = io.WriteString(w, streamText("已有", "")+streamText("安排", "stop")+streamDone)
	})
	c.Settings.ToolRounds = 1
	cal := &streamCalendar{}
	s.RPC.Calendar = cal
	r := &assistantpb.AssistantRequest{ThreadId: "t", OperationId: "op", Text: "查询忙闲", AllowCalendarRead: true}
	f := &frame{system: "test", question: r.Text, tools: toolset(true)}
	var events previews
	turn, err := s.converseStream(t.Context(), c, r, time.UTC, f, func(ctx context.Context) error { return ctx.Err() }, events.emit)
	if err != nil || turn.Answer != "已有安排" || !slices.Equal(turn.Tools, []string{"current_time", "check_availability"}) ||
		!slices.Equal(events, []string{"<writing>", "暂时结论", "<reset>", "<checking_calendar>", "<thinking>", "<writing>", "已有", "安排"}) || count.Load() != 2 || cal.queries.Load() != 1 {
		t.Fatalf("tool turn %v, events %q, %v", turn, events, err)
	}
}

func TestStreamToolValidationAndProposal(t *testing.T) {
	const schedule = `{"index":0,"type":"function","id":"draft","function":{"name":"prepare_schedule","arguments":"{\"title\":\"开会\",\"start\":\"2099-05-01T12:00:00Z\",\"end\":\"2099-05-01T13:00:00Z\",\"time_zone\":\"UTC\",\"reminder\":\"none\",\"minutes_before\":0}"}}`
	const busyCall = `{"index":0,"type":"function","id":"busy","function":{"name":"check_availability","arguments":"{\"start\":\"2099-05-01T12:00:00Z\",\"end\":\"2099-05-01T13:00:00Z\"}"}}`
	const memory = `{"index":1,"type":"function","id":"old","function":{"name":"prepare_memory","arguments":"{\"text\":\"旧记忆\"}"}}`
	for _, tc := range []struct {
		name, calls string
		allowed     bool
		want        error
	}{
		{"draft", schedule, false, nil},
		{"calendar not authorized", busyCall, false, toolRejected},
		{"retired memory", busyCall + "," + memory, true, toolRejected},
		{"invalid arguments", busyCall + "," + strings.Replace(memory, "prepare_memory", "current_time", 1), true, toolRejected},
		{"mixed proposal", busyCall + "," + strings.Replace(schedule, `"index":0`, `"index":1`, 1), true, toolRejected},
		{"duplicate id", busyCall + "," + strings.Replace(busyCall, `"index":0`, `"index":1`, 1), true, toolRejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, c := localStreamModel(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, streamCalls(tc.calls, "tool_calls")+streamDone)
			})
			cal := &streamCalendar{}
			s.RPC.Calendar = cal
			r := &assistantpb.AssistantRequest{Text: "安排会议", AllowCalendarRead: tc.allowed}
			f := &frame{system: "test", question: r.Text, tools: toolset(tc.allowed)}
			var events previews
			turn, err := s.converseStream(t.Context(), c, r, time.UTC, f, func(ctx context.Context) error { return ctx.Err() }, events.emit)
			var want []string
			if tc.want == nil {
				want = []string{"<preparing_schedule>"}
			}
			if err != tc.want || cal.queries.Load() != 0 || !slices.Equal(events, want) {
				t.Fatalf("validation %v, calls %d, events %q", err, cal.queries.Load(), events)
			}
			if err == nil && (turn.Action.GetKind() != "create_schedule" || turn.Action.Status != "pending" || turn.Action.ActionId == "" || turn.Action.ExpiresAt <= p.Now()) {
				t.Fatalf("missing proposal: %v", turn)
			}
		})
	}
}

func TestStreamBudgetAndUnaryCompatibility(t *testing.T) {
	var count atomic.Int32
	s, c := localStreamModel(t, func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		b, _ := io.ReadAll(r.Body)
		for _, forbidden := range []string{`"stream"`, "prepare_memory", "check_availability"} {
			if strings.Contains(string(b), forbidden) {
				t.Errorf("unexpected %s", forbidden)
			}
		}
		_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"确认"},"finish_reason":"stop"}]}`)
	})
	r := &assistantpb.AssistantRequest{Text: "确认"}
	f := &frame{system: "test", question: r.Text, tools: toolset(false)}
	base, err := f.build(c.Settings)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(base)
	c.Settings.ContextBytes = int32(len(body))
	var events previews
	check := func(ctx context.Context) error { return ctx.Err() }
	if _, err = s.converseStream(t.Context(), c, r, time.UTC, f, check, events.emit); err != tooLarge || count.Load() != 0 {
		t.Fatalf("stream field omitted from budget: %v", err)
	}
	turn, err := s.converseStream(t.Context(), c, r, time.UTC, f, check, nil)
	if err != nil || turn.Answer != "确认" || count.Load() != 1 {
		t.Fatalf("unary: %v, %v", turn, err)
	}
}
