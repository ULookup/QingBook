package tests

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func stageCall(t *testing.T, index int, id, name string, args obj) obj {
	t.Helper()
	body, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	return obj{"index": index, "id": id, "type": "function", "function": obj{"name": name, "arguments": string(body)}}
}

func stageBatch(calls ...obj) string {
	return sseChunk(obj{"tool_calls": calls}, "tool_calls") + "data: [DONE]\n\n"
}

func TestAssistantDefaultProgressAndReplay(t *testing.T) {
	m := streamingModel(t)
	d := m.register()
	ws := d.socket(m.url)
	const op = "AskAssistantStream"
	q := ask("progress", "看看这两个时间段是否空闲")
	q["allow_calendar_read"] = true
	at := time.Now().In(time.FixedZone("CST", 8*3600)).Add(72 * time.Hour).Truncate(time.Hour)
	window := func(start time.Time) obj {
		return obj{"start": start.Format(time.RFC3339), "end": start.Add(time.Hour).Format(time.RFC3339)}
	}
	next := make(chan struct{})
	m.scripts <- sseReply{
		first:  sseChunk(obj{"reasoning_content": "不应展示"}, "") + sseChunk(obj{"content": "先核实"}, ""),
		resume: next,
		rest: stageBatch(stageCall(t, 0, "one", "check_availability", window(at)),
			stageCall(t, 1, "two", "check_availability", window(at.Add(2*time.Hour))),
			stageCall(t, 2, "three", "current_time", obj{})),
	}
	m.scripts <- sseReply{first: sseFinish("两个时段都空闲。")}
	sendAI(t, ws, "check", op, q)
	progressAI(t, ws, "check", 1, "thinking", "writing")
	previewAI(t, ws, "check", 3, "delta", obj{"text": "先核实"})
	close(next)
	previewAI(t, ws, "check", 4, "reset", obj{})
	progressAI(t, ws, "check", 5, "checking_calendar", "thinking", "writing")
	previewAI(t, ws, "check", 8, "delta", obj{"text": "两个时段都空闲。"})
	turn := finalAI(t, ws, "check", "OK")
	check(t, turn["answer"], "两个时段都空闲。")
	withoutPersonal(t, m.received(), "checking_calendar")
	// Reset withdraws the tentative preview from the screen. The
	// provider's own tool message remains in its ordinary conversation.
	withoutPersonal(t, m.received(), "不应展示", "checking_calendar")
	check(t, d.do("AskAssistant", q), turn)
	sendAI(t, ws, "again", op, q)
	check(t, finalAI(t, ws, "again", "OK"), turn)
	check(t, len(m.calls), 0)

	m.scripts <- sseReply{first: stageBatch(stageCall(t, 0, "draft", "prepare_schedule", proposal(at)))}
	sendAI(t, ws, "draft", op, ask("draft", "请预览日程，提前十五分钟站内提醒"))
	progressAI(t, ws, "draft", 1, "thinking", "preparing_schedule")
	draft := finalAI(t, ws, "draft", "OK")
	check(t, draft["action"].(obj)["status"], "pending")
	check(t, len(items(d.do("ListSchedules", interval(at.UnixMilli())), "schedules")), 0)
	m.received()
}

func TestAssistantDefaultProgressHistory(t *testing.T) {
	m := streamingModel(t)
	d := m.register()
	check(t, setAI(d, true)["accepted_notice_version"], 2)
	ws := d.socket(m.url)
	const op = "AskAssistantStream"
	const source = "杭州第一天去博物馆。"
	m.scripts <- sseReply{first: sseFinish("收到。")}
	q := ask("source", source)
	sendAI(t, ws, "store", op, q)
	progressAI(t, ws, "store", 1, "thinking", "writing")
	previewAI(t, ws, "store", 3, "delta", obj{"text": "收到。"})
	turn := finalAI(t, ws, "store", "OK")
	m.received()
	sendAI(t, ws, "replay", op, q)
	check(t, finalAI(t, ws, "replay", "OK"), turn)
	m.scripts <- sseReply{first: sseChunk(obj{"content": "不可预览的模型备注"}, "") + stageBatch(stageCall(t, 0, "find", "search_history", obj{"query": "杭州"}))}
	m.scripts <- sseReply{first: sseFinish(`{"use":["H1"]}`)}
	sendAI(t, ws, "lookup", op, ask("target", "查其他助手会话里的杭州行程"))
	progressAI(t, ws, "lookup", 1, "thinking", "searching", "verifying")
	result := finalAI(t, ws, "lookup", "OK")
	check(t, len(items(result, "tools")), 0)
	if !strings.Contains(result["answer"].(string), source) {
		t.Fatal("missing source")
	}
	m.received()
	m.received()
	sendAI(t, ws, "deny", op, ask("target", "不要查其他助手会话里的杭州行程"))
	finalAI(t, ws, "deny", "OK")
	check(t, len(m.calls), 0)
}

func TestAssistantDefaultProgressRejectedAndCanceled(t *testing.T) {
	m := streamingModel(t)
	d := m.register()
	ws := d.socket(m.url)
	const op = "AskAssistantStream"
	m.scripts <- sseReply{first: stageBatch(stageCall(t, 0, "fake", "check_availability", obj{"uid": "another-account"}))}
	sendAI(t, ws, "bad", op, with(ask("bad", "请查日历"), obj{"allow_calendar_read": true}))
	previewAI(t, ws, "bad", 1, "progress", obj{"stage": "thinking"})
	finalAI(t, ws, "bad", "TOOL_REJECTED")
	m.received()

	q := ask("hold", "现在几点？")
	hold, canceled := make(chan struct{}), make(chan struct{})
	defer close(hold)
	fragment := obj{"index": 0, "id": "incomplete", "type": "function", "function": obj{"name": "current_time", "arguments": "{"}}
	m.scripts <- sseReply{first: sseChunk(obj{"tool_calls": []obj{fragment}}, ""), resume: hold, canceled: canceled}
	sendAI(t, ws, "hold", op, q)
	previewAI(t, ws, "hold", 1, "progress", obj{"stage": "thinking"})
	m.received()
	sendAI(t, ws, "cancel", "CancelAIStream", obj{"target_request_id": "hold", "operation_id": q["operation_id"]})
	check(t, finalAI(t, ws, "cancel", "OK")["accepted"], true)
	finalAI(t, ws, "hold", "CANCELED")
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("incomplete tool call did not cancel")
	}
	m.requireAbandoned(d, q)
	m.scripts <- sseReply{first: sseFinish("请查看本地时间。")}
	sendAI(t, ws, "retry", op, q)
	progressAI(t, ws, "retry", 1, "thinking", "writing")
	previewAI(t, ws, "retry", 3, "delta", obj{"text": "请查看本地时间。"})
	finalAI(t, ws, "retry", "OK")
	m.received()
}
