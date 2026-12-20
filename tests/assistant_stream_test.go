package tests

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"qingbook/internal/events"
	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant"
	"qingbook/internal/services/assistant/memory"
)

// Pausing the provider, instead of estimating network latency, makes it
// observable whether previews and cancellation travel the complete path.
type sseReply struct {
	first, rest string
	resume      <-chan struct{}
	canceled    chan struct{}
}

type sseFixture struct {
	*modelFixture
	scripts chan sseReply
}

func streamingModel(t *testing.T) *sseFixture {
	t.Helper()
	m := &sseFixture{modelFixture: model(t), scripts: make(chan sseReply, 8)}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		var body obj
		if err != nil || json.Unmarshal(raw, &body) != nil || r.Method != "POST" || r.URL.Path != "/v1/chat/completions" || body["stream"] != true {
			t.Error("expected a streaming inference request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		m.calls <- modelCall{string(raw), body, r.Header.Get("Authorization")}
		var script sseReply
		select {
		case script = <-m.scripts:
		default:
			t.Error("unexpected model call")
			return
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		_, _ = io.WriteString(w, script.first)
		if script.resume != nil {
			if err := http.NewResponseController(w).Flush(); err != nil {
				t.Error(err)
				return
			}
			select {
			case <-script.resume:
			case <-r.Context().Done():
				if script.canceled != nil {
					close(script.canceled)
				}
				return
			case <-t.Context().Done():
				return
			}
		}
		_, _ = io.WriteString(w, script.rest)
	}))
	t.Cleanup(server.Close)
	m.configure(obj{"endpoint": server.URL + "/v1/chat/completions"})
	return m
}

func sseChunk(delta obj, finish string) string {
	data, _ := json.Marshal(obj{"choices": []obj{{"index": 0, "delta": delta, "finish_reason": finish}}})
	return "data: " + string(data) + "\n\n"
}

func sseFinish(text string) string {
	return sseChunk(obj{"content": text}, "stop") + "data: [DONE]\n\n"
}

func sendAI(t *testing.T, ws *websocket.Conn, id, op string, payload obj) {
	t.Helper()
	if err := ws.WriteJSON(obj{"protocol_version": 1, "request_id": id, "operation": op, "payload": payload}); err != nil {
		t.Fatal(err)
	}
}

func readAI(t *testing.T, ws *websocket.Conn) obj {
	t.Helper()
	for {
		var frame obj
		if err := ws.ReadJSON(&frame); err != nil {
			t.Fatal(err)
		}
		if _, ok := frame["kind"]; ok {
			continue
		}
		_, event := frame["event"]
		_, terminal := frame["code"]
		_, seq := frame["seq"].(float64)
		if event == terminal || event != seq || frame["trace_id"] == nil || frame["request_id"] == nil {
			t.Fatalf("invalid stream envelope %v", frame)
		}
		return frame
	}
}

func previewAI(t *testing.T, ws *websocket.Conn, id string, seq int, kind string, payload obj) {
	t.Helper()
	frame := readAI(t, ws)
	check(t, frame["request_id"], id)
	if code, final := frame["code"]; final {
		t.Fatalf("request %s ended with %v before %s at seq %d", id, code, kind, seq)
	}
	check(t, frame["event"], kind)
	check(t, frame["seq"], seq)
	check(t, frame["payload"], payload)
}

func progressAI(t *testing.T, ws *websocket.Conn, id string, start int, stages ...string) {
	t.Helper()
	for i, stage := range stages {
		previewAI(t, ws, id, start+i, "progress", obj{"stage": stage})
	}
}

func finalAI(t *testing.T, ws *websocket.Conn, id, code string) obj {
	t.Helper()
	frame := readAI(t, ws)
	check(t, frame["request_id"], id)
	check(t, frame["code"], code)
	if code != "OK" {
		check(t, frame["payload"], nil)
		return nil
	}
	return frame["payload"].(obj)
}

func TestAssistantStreamDeliveryHistoryAndReplay(t *testing.T) {
	m := streamingModel(t)
	a := m.register()
	pc := a.desktop()
	ws := a.socket(m.url)
	q := ask("thread", "分两段介绍春天")
	lookup := obj{"thread_id": q["thread_id"], "operation_id": q["operation_id"]}
	for _, op := range []string{"AskAssistantStream", "AskGroupStream", "CancelAIStream"} {
		a.expect("INVALID_ARGUMENT", op, q)
	}
	next := make(chan struct{})
	m.scripts <- sseReply{
		first:  sseChunk(obj{"reasoning_content": "内部推理", "content": " 春暖\n"}, ""),
		resume: next, rest: sseFinish(" 花开。"),
	}
	sendAI(t, ws, "first", "AskAssistantStream", q)
	progressAI(t, ws, "first", 1, "thinking", "writing")
	previewAI(t, ws, "first", 3, "delta", obj{"text": " 春暖\n"})
	call := m.received()
	if strings.Contains(call.body, "prepare_memory") {
		t.Fatal("deprecated tool in streaming request")
	}
	check(t, len(items(pc.do("GetAssistantHistory", lookup), "turns")), 0)
	pc.expect("AI_BUSY", "AskAssistant", q)
	pc.expect("IDEMPOTENCY_CONFLICT", "AskAssistant", with(q, obj{"text": "换个问题"}))
	sendAI(t, ws, "ordinary", "GetPersonalAI", obj{})
	check(t, finalAI(t, ws, "ordinary", "OK")["enabled"], false)
	close(next)
	previewAI(t, ws, "first", 4, "delta", obj{"text": " 花开。"})
	final := finalAI(t, ws, "first", "OK")
	check(t, final["answer"], " 春暖\n 花开。")
	check(t, final["operation_id"], q["operation_id"])
	if _, ok := final["created_at"].(string); !ok {
		t.Fatal("timestamp lost its ProtoJSON string encoding")
	}
	check(t, one(t, pc.do("GetAssistantHistory", lookup), "turns"), final)
	check(t, len(items(pc.do("GetAssistantHistory", with(lookup, obj{"thread_id": "other"})), "turns")), 0)
	pc.expect("INVALID_ARGUMENT", "GetAssistantHistory", with(lookup, obj{"limit": 2}))
	check(t, pc.do("AskAssistant", q), final)
	sendAI(t, ws, "replay", "AskAssistantStream", q)
	check(t, finalAI(t, ws, "replay", "OK"), final)
	check(t, len(m.calls), 0)
}

func TestAssistantStreamToolsAndConfirmation(t *testing.T) {
	m := streamingModel(t)
	a := m.register()
	ws := a.socket(m.url)
	next := make(chan struct{})
	tool := func(name, args string) string {
		call := obj{"index": 0, "id": "tool-id", "type": "function", "function": obj{"name": name, "arguments": args[:1]}}
		rest := obj{"index": 0, "function": obj{"arguments": args[1:]}}
		return sseChunk(obj{"tool_calls": []obj{call}}, "") + sseChunk(obj{"tool_calls": []obj{rest}}, "tool_calls") + "data: [DONE]\n\n"
	}
	m.scripts <- sseReply{first: sseChunk(obj{"content": "待核对"}, ""), resume: next, rest: tool("current_time", "{}")}
	m.scripts <- sseReply{first: sseFinish("查证后的答复")}
	sendAI(t, ws, "clock", "AskAssistantStream", ask("tools", "现在几点？"))
	progressAI(t, ws, "clock", 1, "thinking", "writing")
	previewAI(t, ws, "clock", 3, "delta", obj{"text": "待核对"})
	close(next)
	previewAI(t, ws, "clock", 4, "reset", obj{})
	progressAI(t, ws, "clock", 5, "tool", "thinking", "writing")
	previewAI(t, ws, "clock", 8, "delta", obj{"text": "查证后的答复"})
	final := finalAI(t, ws, "clock", "OK")
	check(t, final["answer"], "查证后的答复")
	check(t, items(final, "tools"), []string{"current_time"})
	m.received()
	messages := items(m.received().payload, "messages")
	check(t, messages[len(messages)-1].(obj)["role"], "tool")

	at := time.Now().In(time.FixedZone("CST", 8*3600)).Add(72 * time.Hour).Truncate(time.Hour)
	args, err := json.Marshal(proposal(at))
	if err != nil {
		t.Fatal(err)
	}
	m.scripts <- sseReply{first: tool("prepare_schedule", string(args))}
	q := ask("plan", "已确定具体起止时间，请预览，提前十五分钟站内提醒")
	sendAI(t, ws, "plan", "AskAssistantStream", q)
	progressAI(t, ws, "plan", 1, "thinking", "preparing_schedule")
	draft := finalAI(t, ws, "plan", "OK")["action"].(obj)
	m.received()
	check(t, draft["kind"], "create_schedule")
	check(t, draft["status"], "pending")
	check(t, len(items(a.do("ListSchedules", interval(at.UnixMilli())), "schedules")), 0)
	history := one(t, a.do("GetAssistantHistory", obj{"thread_id": "plan"}), "turns")
	replay := a.do("AskAssistant", q)
	receipt := a.do("ConfirmAssistantAction", decision(draft))
	for _, action := range []obj{draft, history["action"].(obj), replay["action"].(obj), receipt["action"].(obj)} {
		check(t, action["action_id"], draft["action_id"])
		if _, ok := action["memory"]; ok {
			t.Fatal("legacy memory property in confirmation flow")
		}
	}
	check(t, len(items(a.do("ListSchedules", interval(at.UnixMilli())), "schedules")), 1)
	check(t, len(m.calls), 0)
}

// A canceled gRPC call can return at the gateway before the assistant has
// unwound the provider call and released its transactionally held lease.
func (m *sseFixture) requireAbandoned(d device, q obj) {
	m.t.Helper()
	db := m.app.DB["assistant"]
	where := p.Fields{"uid": d.uid, "operation_id": q["operation_id"]}
	deadline := time.Now().Add(3 * time.Second)
	var n int64
	for {
		if err := db.Model(&assistant.Turn{}).Where(where).Count(&n).Error; err != nil {
			m.t.Fatal(err)
		}
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			m.t.Fatal("interrupted turn still stored")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := db.Model(&memory.Job{}).Where(where).Count(&n).Error; err != nil {
		m.t.Fatal(err)
	}
	check(m.t, n, 0)
	lookup := obj{"thread_id": q["thread_id"], "operation_id": q["operation_id"]}
	check(m.t, len(items(d.do("GetAssistantHistory", lookup), "turns")), 0)
}

func TestAssistantStreamInterruptionsAndRetry(t *testing.T) {
	m := streamingModel(t)
	a := m.register()
	pc := a.desktop()
	setAI(a, true)
	ws := a.socket(m.url)
	for _, cause := range []string{"stop", "disconnect", "truncated", "revoke"} {
		q := ask(cause, "我平时不吃辣")
		resume, canceled := make(chan struct{}), make(chan struct{})
		m.scripts <- sseReply{
			first: sseChunk(obj{"content": "只有预览"}, ""), resume: resume, canceled: canceled,
			rest: sseChunk(obj{}, "stop"), // no [DONE], even a finish_reason is insufficient
		}
		sendAI(t, ws, cause, "AskAssistantStream", q)
		progressAI(t, ws, cause, 1, "thinking", "writing")
		previewAI(t, ws, cause, 3, "delta", obj{"text": "只有预览"})
		m.received()
		switch cause {
		case "stop":
			sendAI(t, ws, "cancel", "CancelAIStream", obj{"target_request_id": cause, "operation_id": q["operation_id"]})
			check(t, finalAI(t, ws, "cancel", "OK")["accepted"], true)
			finalAI(t, ws, cause, "CANCELED")
		case "disconnect":
			_ = ws.Close()
			ws = a.socket(m.url)
		case "truncated":
			close(resume)
			finalAI(t, ws, cause, "MODEL_UNAVAILABLE")
		case "revoke":
			check(t, setAI(pc, false)["enabled"], false)
			finalAI(t, ws, cause, "AI_CONTEXT_STALE")
		}
		if cause != "truncated" {
			select {
			case <-canceled:
			case <-time.After(3 * time.Second):
				t.Fatalf("%s did not reach the provider", cause)
			}
		}
		m.requireAbandoned(pc, q)
		m.scripts <- sseReply{first: sseFinish("重试完成")}
		sendAI(t, ws, "retry", "AskAssistantStream", q)
		progressAI(t, ws, "retry", 1, "thinking", "writing")
		previewAI(t, ws, "retry", 3, "delta", obj{"text": "重试完成"})
		final := finalAI(t, ws, "retry", "OK")
		check(t, final["answer"], "重试完成")
		m.received()
		check(t, one(t, pc.do("GetAssistantHistory", obj{"thread_id": cause}), "turns"), final)
	}
}

func TestGroupStreamVerifiedProgressAndHistory(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	pc := b.desktop()
	_, sa, sb := allowCompletion(t, a, b)
	ws := b.socket(m.url)
	const original = "报名不是周五截止，而是周四截止"
	evidence := a.send(sa, original)
	q := operation(with(sb, obj{"question": "报名什么时候截止？"}))
	lookup := with(sb, obj{"operation_id": q["operation_id"]})
	start := func(id string, question obj, hold <-chan struct{}) {
		t.Helper()
		m.replies <- modelReply{body: textReply(`{"points":[{"category":"answer","text":"周五截止","sources":[1]}]}`), block: hold}
		sendAI(t, ws, id, "AskGroupStream", question)
		previewAI(t, ws, id, 1, "progress", obj{"stage": "searching"})
		previewAI(t, ws, id, 2, "progress", obj{"stage": "verifying"})
		call := m.received()
		check(t, call.payload["stream"], nil)
		noAIInput(t, call, a.uid, b.uid)
	}
	hold := make(chan struct{})
	start("group", q, hold)
	check(t, len(items(pc.do("ListAIHistory", lookup), "records")), 0)
	close(hold)
	record := finalAI(t, ws, "group", "OK")
	check(t, record["answer"], original)
	check(t, items(record, "source_ids"), []any{evidence["message_id"]})
	check(t, one(t, pc.do("ListAIHistory", lookup), "records")["record_id"], record["record_id"])
	pc.expect("INVALID_ARGUMENT", "ListAIHistory", with(lookup, obj{"message_id": evidence["message_id"]}))
	pc.expect("INVALID_ARGUMENT", "ListAIHistory", with(lookup, obj{"limit": 1}))
	sendAI(t, ws, "replay", "AskGroupStream", q)
	check(t, finalAI(t, ws, "replay", "OK")["record_id"], record["record_id"])
	check(t, pc.do("AskGroup", q)["record_id"], record["record_id"])
	check(t, len(m.calls), 0)
	aborted := operation(q)
	gate := make(chan struct{})
	defer close(gate)
	start("revoked", aborted, gate)
	observer := pc.socket(m.url)
	a.do("SetGroupAI", operation(with(sa, obj{"enabled": false, "expected_version": 1})))
	// A batch can contain both the earlier grant and its revocation.
	// Deliver the actual group outbox through Push to every current member.
	push := events.Push{Group: m.app.RPC.Group, Bus: m.app.Bus}
	relay := events.Relay{DB: m.app.DB["group"], Deliver: push.Process}
	if _, err := relay.Pump(t.Context()); err != nil {
		t.Fatal(err)
	}
	h := awaitHint(t, observer, "group_ai.changed")
	check(t, h.CID, sb["conversation_id"])
	check(t, h.Revision, 2)
	finalAI(t, ws, "revoked", "AI_CONTEXT_STALE")
	sendAI(t, ws, "saved", "AskGroupStream", q)
	check(t, finalAI(t, ws, "saved", "OK")["record_id"], record["record_id"])
	check(t, len(items(pc.do("ListAIHistory", with(sb, obj{"operation_id": aborted["operation_id"]})), "records")), 0)
}
