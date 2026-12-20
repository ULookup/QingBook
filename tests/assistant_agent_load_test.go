//go:build load

package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/grpc"

	calendarpb "qingbook/internal/services/calendar/proto"
)

type agentReadCounter struct {
	calendarpb.CalendarClient
	calls atomic.Int64
}

func (c *agentReadCounter) CheckAvailability(ctx context.Context, q *calendarpb.CalendarQuery, opts ...grpc.CallOption) (*calendarpb.Availability, error) {
	c.calls.Add(1)
	return c.CalendarClient.CheckAvailability(ctx, q, opts...)
}

// Exercise every configured slot with independent accounts, real loopback
// RPCs, and a controlled SSE provider. The barrier prevents a fast sequential
// implementation from passing as concurrent. No external service is used.
func TestAssistantAgentConcurrentReads(t *testing.T) {
	m := model(t)
	m.configure(nil)
	n := m.app.Config.AIConcurrency
	probe := &agentReadCounter{CalendarClient: m.app.Assistant.RPC.Calendar}
	m.app.Assistant.RPC.Calendar = probe
	sockets := make([]*websocket.Conn, n)
	source := func(i int) string { return fmt.Sprintf("杭州第%d天去博物馆。", i+1) }
	for i := range n {
		d := m.register()
		setAI(d, true)
		m.chat(d, "old", source(i))
		sockets[i] = d.socket(m.url)
	}
	call := func(index int, name, args string) obj {
		return obj{"index": index, "id": fmt.Sprintf("c%d", index), "type": "function", "function": obj{"name": name, "arguments": args}}
	}
	const first = `{"start":"2030-03-10T10:00:00+08:00","end":"2030-03-10T11:00:00+08:00"}`
	const second = `{"start":"2030-03-11T10:00:00+08:00","end":"2030-03-11T11:00:00+08:00"}`
	const read = "check_availability"
	for _, lookup := range []bool{false, true} {
		name, question, answer := "calendar", "查询两天上午的忙闲", "已查完。"
		calls := []obj{call(0, read, first), call(1, read, second), call(2, read, first), call(3, "current_time", "{}")}
		if lookup {
			name, question, answer = "history", "查一下其他助手会话里的杭州行程", `{"use":["H1"]}`
			calls = []obj{call(0, "search_history", `{"query":"杭州"}`)}
		}
		t.Run(name, func(t *testing.T) {
			entered := make(chan struct{}, n)
			gate, release := context.WithCancel(t.Context())
			var total atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var in struct {
					Stream   bool
					Messages []struct{ Role string }
				}
				if err := json.NewDecoder(r.Body).Decode(&in); err != nil || !in.Stream || len(in.Messages) < 2 {
					t.Error("unexpected model request")
					http.Error(w, "bad request", 400)
					return
				}
				total.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				if in.Messages[len(in.Messages)-1].Role == "tool" {
					_, _ = io.WriteString(w, sseFinish(answer))
					return
				}
				entered <- struct{}{}
				select {
				case <-gate.Done():
					_, _ = io.WriteString(w, sseChunk(obj{"tool_calls": calls}, "tool_calls")+"data: [DONE]\n\n")
				case <-r.Context().Done():
				}
			}))
			defer server.Close()
			defer release()
			m.configure(obj{"endpoint": server.URL + "/v1/chat/completions"})
			start := time.Now()
			probe.calls.Store(0)
			for _, ws := range sockets {
				q := with(ask(name, question), obj{"allow_calendar_read": !lookup})
				sendAI(t, ws, name, "AskAssistantStream", q)
			}
			timer := time.NewTimer(10 * time.Second)
			defer timer.Stop()
			for i := range n {
				select {
				case <-entered:
				case <-timer.C:
					t.Fatalf("only %d/%d requests reached provider concurrently", i, n)
				}
			}
			release()
			for i, ws := range sockets {
				if err := ws.SetReadDeadline(start.Add(25 * time.Second)); err != nil {
					t.Fatal(err)
				}
				if lookup {
					progressAI(t, ws, name, 1, "thinking", "searching", "verifying")
				} else {
					progressAI(t, ws, name, 1, "thinking", "checking_calendar", "thinking", "writing")
					previewAI(t, ws, name, 5, "delta", obj{"text": answer})
				}
				turn := finalAI(t, ws, name, "OK")
				if lookup {
					text := turn["answer"].(string)
					if !strings.Contains(text, "『"+source(i)+"』") || strings.Count(text, "『") != 1 {
						t.Fatal("missing or cross-account evidence")
					}
					check(t, len(items(turn, "tools")), 0)
				} else {
					check(t, turn["answer"], answer)
					check(t, items(turn, "tools"), []string{read, read, read, "current_time"})
				}
			}
			check(t, total.Load(), 2*n)
			expected := 2 * n
			if lookup {
				expected = 0
			}
			check(t, probe.calls.Load(), expected)
			t.Logf("streams=%d model_requests=%d calendar_reads=%d elapsed=%v", n, total.Load(), probe.calls.Load(), time.Since(start).Round(time.Millisecond))
		})
	}
}
