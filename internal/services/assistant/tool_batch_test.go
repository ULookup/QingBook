package assistant

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"

	p "qingbook/internal/platform"
	assistantpb "qingbook/internal/services/assistant/proto"
	calendarpb "qingbook/internal/services/calendar/proto"
)

type batchCalendar struct {
	calendarpb.CalendarClient
	check func(context.Context, int) (*calendarpb.Availability, error)
}

func (c batchCalendar) CheckAvailability(ctx context.Context, q *calendarpb.CalendarQuery, _ ...grpc.CallOption) (*calendarpb.Availability, error) {
	if q.Limit != 1 || q.ToTime-q.FromTime != time.Hour.Milliseconds() {
		return nil, p.Invalid
	}
	return c.check(ctx, time.UnixMilli(q.FromTime).UTC().Hour())
}

func batchWindow(id string, hour int) toolCall {
	args := fmt.Sprintf(`{"start":"2099-05-01T%02d:00:00Z","end":"2099-05-01T%02d:00:00Z"}`, hour, hour+1)
	return toolCall{ID: id, Type: "function", Function: functionCall{Name: "check_availability", Arguments: args}}
}

func batchWindows(t *testing.T, n int) ([]toolCall, []toolInput) {
	t.Helper()
	calls := make([]toolCall, n)
	for i := range calls {
		calls[i] = batchWindow(fmt.Sprintf("window-%d", i), 10+i)
	}
	inputs, err := validateTools(calls, map[string]bool{}, toolset(true), true, time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	return calls, inputs
}

func TestReadBatchParallelAndOrdered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls, inputs := batchWindows(t, 4)
		var active atomic.Int32
		finished := make(chan int, 4)
		client := batchCalendar{check: func(ctx context.Context, hour int) (*calendarpb.Availability, error) {
			if active.Add(1) > 2 || p.UID(ctx) != "owner" {
				t.Error("read exceeded per-question limit or lost identity")
			}
			defer active.Add(-1)
			// Hold the first request until the second worker finishes all three.
			if hour == 10 {
				time.Sleep(4 * time.Second)
			} else {
				time.Sleep(time.Second)
			}
			finished <- hour
			return &calendarpb.Availability{Busy: hour%2 == 0}, nil
		}}
		s := New(nil, Clients{Calendar: client}, "", false, 8)
		defer s.Close()
		start := time.Now()
		results, err := s.readBatch(p.WithIdentity(t.Context(), p.Identity{UID: "owner"}), calls, inputs, time.UTC)
		if err != nil || len(results) != 4 || len(finished) != 4 || time.Since(start) != 4*time.Second {
			t.Fatalf("unexpected batch duration %v, %v, %v", time.Since(start), results, err)
		}
		for i, hour := range []int{11, 12, 13, 10} {
			if <-finished != hour || results[i].Role != "tool" || results[i].CallID != calls[i].ID ||
				results[i].Content != fmt.Sprintf(`{"busy":%t}`, i%2 == 0) {
				t.Fatalf("wrong RPC order or tool response at %d: %+v", i, results)
			}
		}
	})
}

func TestReadBatchSharedLimitAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls, inputs := batchWindows(t, 2)
		var starts atomic.Int32
		client := batchCalendar{check: func(ctx context.Context, _ int) (*calendarpb.Availability, error) {
			starts.Add(1)
			<-ctx.Done()
			return nil, ctx.Err()
		}}
		s := New(nil, Clients{Calendar: client}, "", false, 3)
		defer s.Close()
		run := func() context.CancelFunc {
			ctx, cancel := context.WithCancel(t.Context())
			go func() {
				results, err := s.readBatch(ctx, calls, inputs, time.UTC)
				if err != context.Canceled || results != nil {
					t.Errorf("unexpected cancellation %v, %v", results, err)
				}
			}()
			synctest.Wait()
			return cancel
		}
		first := run()
		defer first()
		second := run()
		defer second()
		if starts.Load() != 3 || len(s.readSlots) != 3 {
			t.Fatal("instance limit did not bind concurrent batches")
		}
		second()
		synctest.Wait()
		if starts.Load() != 3 || len(s.readSlots) != 2 {
			t.Fatal("canceled waiter reached calendar or affected a different batch")
		}
		first()
		synctest.Wait()
		if len(s.readSlots) != 0 {
			t.Fatal("read budget leaked")
		}
	})
}

func TestReadBatchFailureCancelsAndJoins(t *testing.T) {
	for _, mode := range []string{"forbidden", "panic", "nil reply", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls, inputs := batchWindows(t, 4)
				var starts, stopped atomic.Int32
				client := batchCalendar{check: func(ctx context.Context, hour int) (*calendarpb.Availability, error) {
					starts.Add(1)
					if hour == 10 && mode != "deadline" {
						time.Sleep(time.Millisecond)
						switch mode {
						case "forbidden":
							return nil, p.Forbidden
						case "panic":
							panic("must not reach caller")
						default:
							return nil, nil
						}
					}
					<-ctx.Done()
					time.Sleep(time.Second) // cleanup must finish before readBatch returns
					stopped.Add(1)
					return nil, ctx.Err()
				}}
				s := New(nil, Clients{Calendar: client}, "", false, 2)
				defer s.Close()
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				results, err := s.readBatch(ctx, calls, inputs, time.UTC)
				want, joined := p.Unavailable, int32(1)
				switch mode {
				case "forbidden":
					want = p.Forbidden
				case "deadline":
					want, joined = timedOut, 2
				}
				if results != nil || err != want || starts.Load() != 2 || stopped.Load() != joined || len(s.readSlots) != 0 {
					t.Fatalf("failure returned %v, %v, started %d stopped %d", results, err, starts.Load(), stopped.Load())
				}
			})
		})
	}
}

func TestReadBatchDeduplicatesOnlyWithinRound(t *testing.T) {
	var provider, reads atomic.Int32
	var allNames []string
	var batches [][]toolCall
	for _, round := range []string{"first-", "next-"} {
		calls := []toolCall{batchWindow(round+"a", 10), batchWindow(round+"b", 11), batchWindow(round+"repeat", 10),
			{ID: round + "clock", Type: "function", Function: functionCall{Name: "current_time", Arguments: "{}"}}}
		calls[2].Function.Arguments = strings.ReplaceAll(calls[2].Function.Arguments, "00Z", "00.000Z")
		batches = append(batches, calls)
		for _, call := range calls {
			allNames = append(allNames, call.Function.Name)
		}
	}
	s, c := localStreamModel(t, func(w http.ResponseWriter, r *http.Request) {
		var in request
		n := int(provider.Add(1)) - 1
		if json.NewDecoder(r.Body).Decode(&in) != nil || len(in.Messages) != 2+5*n || n > 2 {
			t.Error("incorrect request sequence")
			return
		}
		if n > 0 {
			for i, source := range batches[n-1] {
				part := in.Messages[len(in.Messages)-4+i]
				if part.Role != "tool" || part.CallID != source.ID || part.Content == "" ||
					i < 3 && part.Content != fmt.Sprintf(`{"busy":%t}`, i != 1) {
					t.Errorf("lost logical call %q: %v", source.ID, part)
				}
			}
		}
		next := message{Role: "assistant"}
		if n < 2 {
			next.Calls = batches[n]
		} else {
			next.Content = "已查"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"message": next}}})
	})
	s.RPC.Calendar = batchCalendar{check: func(ctx context.Context, hour int) (*calendarpb.Availability, error) {
		reads.Add(1)
		return &calendarpb.Availability{Busy: hour == 10}, ctx.Err()
	}}
	c.Settings.ToolRounds = 2
	r := &assistantpb.AssistantRequest{Text: "查忙闲", AllowCalendarRead: true}
	f := &frame{system: "test", question: r.Text, tools: toolset(true)}
	turn, err := s.converseStream(t.Context(), c, r, time.UTC, f, func(ctx context.Context) error { return ctx.Err() }, nil)
	if err != nil || provider.Load() != 3 || reads.Load() != 4 || turn.Answer != "已查" || !slices.Equal(turn.Tools, allNames) {
		t.Fatalf("turn %v, provider %d, reads %d, err %v", turn, provider.Load(), reads.Load(), err)
	}
}

func TestReadBatchRequiresExactAdvertisement(t *testing.T) {
	read := batchWindow("a", 10)
	clock := toolCall{ID: "clock", Type: "function", Function: functionCall{Name: "current_time", Arguments: "{}"}}
	draft := toolCall{ID: "draft", Type: "function", Function: functionCall{Name: "prepare_schedule", Arguments: "{}"}}
	invalid := batchWindow("bad", 11)
	invalid.Function.Arguments = `{"user_id":"someone-else"}`
	full := toolset(true)
	onlyCalendar := full[2:]
	for _, tc := range []struct {
		name    string
		calls   []toolCall
		offered []tool
		want    error
	}{
		{"calendar withheld", []toolCall{clock, read}, toolset(false), toolRejected},
		{"clock withheld", []toolCall{read, clock}, onlyCalendar, toolRejected},
		{"draft withheld", []toolCall{draft}, onlyCalendar, toolRejected},
		{"mixed draft", []toolCall{read, draft}, full, toolRejected},
		{"invalid second read", []toolCall{read, invalid}, full, toolRejected},
		{"duplicate id", []toolCall{read, read}, full, toolRejected},
		{"read failed", []toolCall{clock, read}, full, p.Forbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var provider, reads atomic.Int32
			s, c := localStreamModel(t, func(w http.ResponseWriter, r *http.Request) {
				provider.Add(1)
				m := message{Role: "assistant", Calls: tc.calls}
				_ = json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"message": m}}})
			})
			s.RPC.Calendar = batchCalendar{check: func(context.Context, int) (*calendarpb.Availability, error) {
				reads.Add(1)
				return nil, p.Forbidden
			}}
			r := &assistantpb.AssistantRequest{Text: "查忙闲", AllowCalendarRead: true}
			f := &frame{system: "test", question: r.Text, tools: tc.offered}
			turn, err := s.converseStream(t.Context(), c, r, time.UTC, f, func(ctx context.Context) error { return ctx.Err() }, nil)
			wantReads := int32(0)
			if tc.want == p.Forbidden {
				wantReads = 1
			}
			if err != tc.want || turn != nil || reads.Load() != wantReads || len(f.exchange) != 0 || provider.Load() != 1 {
				t.Fatalf("turn %v, provider %d, reads %d, exchange %v, err %v", turn, provider.Load(), reads.Load(), f.exchange, err)
			}
		})
	}
}
