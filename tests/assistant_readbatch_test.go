package tests

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	calendarpb "qingbook/internal/services/calendar/proto"
)

// Keep both real gRPC calls in the path. Neither can return to Assistant until
// both have started, and the busy result waits for the free window's RPC.
type calendarBatchProbe struct {
	calendarpb.CalendarClient
	busy              int64
	started, finished chan struct{}
	reads, writes     atomic.Int32
}

func (c *calendarBatchProbe) CheckAvailability(ctx context.Context, q *calendarpb.CalendarQuery, opts ...grpc.CallOption) (*calendarpb.Availability, error) {
	if c.reads.Add(1) > 2 {
		return c.CalendarClient.CheckAvailability(ctx, q, opts...)
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	wait := c.started
	if q.FromTime == c.busy {
		close(c.started)
		wait = c.finished
	} else {
		defer close(c.finished)
	}
	result, err := c.CalendarClient.CheckAvailability(ctx, q, opts...)
	select {
	case <-wait:
		return result, err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *calendarBatchProbe) CreateConfirmedSchedule(ctx context.Context, q *calendarpb.ScheduleWrite, opts ...grpc.CallOption) (*calendarpb.ScheduleResult, error) {
	c.writes.Add(1)
	return c.CalendarClient.CreateConfirmedSchedule(ctx, q, opts...)
}

func TestAssistantStreamReadBatch(t *testing.T) {
	m := streamingModel(t)
	owner, other := m.register(), m.register()
	at := time.Now().In(time.FixedZone("CST", 8*3600)).Add(72 * time.Hour).Truncate(time.Hour)
	free := at.Add(2 * time.Hour)
	owner.do("CreateSchedule", operation(obj{"appointment": appointment(at.UnixMilli(), "本人私密安排")}))
	other.do("CreateSchedule", operation(obj{"appointment": appointment(free.UnixMilli(), "他人私密安排")}))
	probe := &calendarBatchProbe{CalendarClient: m.app.Assistant.RPC.Calendar, busy: at.UnixMilli(), started: make(chan struct{}), finished: make(chan struct{})}
	m.app.Assistant.RPC.Calendar = probe
	ws := owner.socket(m.url)
	call := func(index int, id, name string, params obj) obj {
		raw, err := json.Marshal(params)
		if err != nil {
			t.Fatal(err)
		}
		return obj{"index": index, "id": id, "type": "function", "function": obj{"name": name, "arguments": string(raw)}}
	}
	window := func(at time.Time) obj {
		return obj{"start": at.Format(time.RFC3339), "end": at.Add(time.Hour).Format(time.RFC3339)}
	}
	batch := func(calls ...obj) {
		m.scripts <- sseReply{first: sseChunk(obj{"tool_calls": calls}, "tool_calls") + "data: [DONE]\n\n"}
	}
	const read = "check_availability"
	first := call(0, "first", read, window(at))
	second := call(1, "second", read, window(free))
	repeat := call(2, "repeat", read, window(at))
	// Provider fragments are indexed, so even an out-of-order array must
	// produce the same logical responses for the next inference.
	batch(second, repeat, first)
	batch(call(0, "draft", "prepare_schedule", proposal(free)))
	q := with(ask("plan", "检查两个时段的忙闲，预览空闲时段的日程，提前十五分钟站内提醒"), obj{"allow_calendar_read": true})
	sendAI(t, ws, "check", "AskAssistantStream", q)
	progressAI(t, ws, "check", 1, "thinking", "checking_calendar", "thinking", "preparing_schedule")
	turn := finalAI(t, ws, "check", "OK")
	check(t, items(turn, "tools"), []string{read, read, read, "prepare_schedule"})
	draft := turn["action"].(obj)
	check(t, draft["status"], "pending")
	check(t, draft["appointment"].(obj)["start_time"], free.UnixMilli())
	withoutPersonal(t, m.received(), owner.uid, other.uid, "私密安排")
	next := m.received()
	withoutPersonal(t, next, owner.uid, other.uid, "私密安排")
	messages := items(next.payload, "messages")
	check(t, len(messages), 6)
	calls := items(messages[2].(obj), "tool_calls")
	check(t, len(calls), 3)
	for i, id := range []string{"first", "second", "repeat"} {
		check(t, calls[i].(obj)["id"], id)
		result := messages[3+i].(obj)
		check(t, result["role"], "tool")
		check(t, result["tool_call_id"], id)
		check(t, result["content"], []string{`{"busy":true}`, `{"busy":false}`, `{"busy":true}`}[i])
	}
	check(t, owner.do("AskAssistant", q), turn)
	check(t, one(t, owner.do("GetAssistantHistory", obj{"thread_id": "plan"}), "turns"), turn)
	check(t, probe.reads.Load(), 2)
	check(t, probe.writes.Load(), 0)
	check(t, len(m.calls), 0)

	for id, extra := range map[string]obj{
		"draft-mixed":   call(1, "draft", "prepare_schedule", proposal(free)),
		"foreign-user":  call(1, "foreign", read, with(window(free), obj{"user_id": other.uid})),
		"hidden-search": call(1, "hidden", "search_history", obj{"query": "杭州"}),
	} {
		batch(first, extra)
		bad := with(ask(id, "再查一次忙闲"), obj{"allow_calendar_read": true})
		sendAI(t, ws, id, "AskAssistantStream", bad)
		progressAI(t, ws, id, 1, "thinking")
		finalAI(t, ws, id, "TOOL_REJECTED")
		m.received()
		m.requireAbandoned(owner, bad)
		check(t, probe.reads.Load(), 2)
		check(t, probe.writes.Load(), 0)
		check(t, len(m.calls), 0)
	}
	confirmed := owner.do("ConfirmAssistantAction", decision(draft))["action"].(obj)
	check(t, confirmed["status"], "confirmed")
	check(t, owner.do("ConfirmAssistantAction", decision(draft))["action"], confirmed)
	check(t, probe.writes.Load(), 1)
	check(t, len(items(owner.do("ListSchedules", interval(at.UnixMilli())), "schedules")), 2)
}
