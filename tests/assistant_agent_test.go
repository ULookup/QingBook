package tests

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant"
)

func legacyAIGrant(d device) obj {
	state := d.do("GetPersonalAI", nil)
	return d.do("SetPersonalAI", operation(obj{"enabled": true, "expected_version": state["version"], "notice_version": 1}))
}

func consentHistory(d device) obj {
	state := d.do("GetPersonalAI", nil)
	return d.do("SetPersonalAI", operation(obj{"enabled": true, "expected_version": state["version"], "notice_version": state["notice_version"]}))
}

func checkedSearchResult(t *testing.T, call modelCall) obj {
	t.Helper()
	messages := items(call.payload, "messages")
	result := messages[len(messages)-1].(obj)
	check(t, result["role"], "tool")
	request := messages[len(messages)-2].(obj)
	check(t, result["tool_call_id"], one(t, request, "tool_calls")["id"])
	var body obj
	if err := json.Unmarshal([]byte(result["content"].(string)), &body); err != nil {
		t.Fatal(err)
	}
	return body
}

func TestAssistantAgentHistoryAndRevocableReferences(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	pc := a.desktop()
	off := a.do("GetPersonalAI", nil)
	check(t, off["notice_version"], 2)
	check(t, off["accepted_notice_version"], 0)
	v1 := legacyAIGrant(a)
	check(t, v1["accepted_notice_version"], 1)
	check(t, setAI(a, true)["accepted_notice_version"], 1)
	const lookup = "查一下其他助手会话里，杭州行程第二天定在哪？"
	m.chat(a, "old", "杭州旧会话保密标记。")
	denied := a.do("AskAssistant", ask("disabled", lookup))
	if !strings.Contains(denied["answer"].(string), "无法查找") || len(m.calls) != 0 {
		t.Fatal("legacy consent gained search")
	}
	a.expect("INVALID_ARGUMENT", "SetPersonalAI", operation(obj{"enabled": true, "expected_version": v1["version"], "notice_version": 3}))
	v2 := consentHistory(pc)
	check(t, v2["version"], v1["version"])
	check(t, v2["accepted_notice_version"], 2)
	check(t, setAI(a, true)["accepted_notice_version"], 2)
	setAI(b, true)
	m.chat(b, "source", "杭州其他账号保密标记。")
	m.chat(a, "target", "杭州当前会话保密标记。")
	m.chat(a, "diet", "我平时不吃辣")
	const source = "杭州第二天定在植物园，雨天改去博物馆。"
	const answer = "杭州第二天下午也可以考虑美术馆。"
	m.respond(answer)
	original := a.do("AskAssistant", ask("source", source))
	m.received()
	withoutPersonal(t, m.chat(a, "fresh", "第二天去哪？"), "植物园", "美术馆", "search_history")
	q := with(ask("target", lookup), obj{"allow_calendar_read": true})
	m.tool("search_history", obj{"query": "杭州行程"})
	m.tool("search_history", obj{"query": "杭州", "order": "newest", "limit": 3})
	m.respond(`{"use":["H1","H2"]}`)
	turn := a.do("AskAssistant", q)
	first := m.received()
	check(t, len(items(first.payload, "messages")), 2)
	check(t, one(t, first.payload, "tools")["function"].(obj)["name"], "search_history")
	check(t, first.payload["max_tokens"], 512)
	withoutPersonal(t, first, "植物园", "美术馆", "不吃辣", "check_availability", "prepare_schedule", "保密标记")
	check(t, checkedSearchResult(t, m.received())["status"], "empty")
	last := m.received()
	if _, ok := last.payload["tools"]; ok {
		t.Fatal("advertised final round tools")
	}
	withoutPersonal(t, last, a.uid, b.uid, original["operation_id"].(string), "保密标记", "不吃辣")
	body := checkedSearchResult(t, last)
	check(t, body["status"], "ok")
	hits := items(body, "hits")
	check(t, len(hits), 2)
	check(t, hits[0].(obj)["text"], source)
	check(t, hits[1].(obj)["text"], answer)
	check(t, len(items(turn, "tools")), 0)
	check(t, turn["action"], nil)
	rendered := turn["answer"].(string)
	if !strings.Contains(rendered, "你说过『"+source) || !strings.Contains(rendered, "助手当时回复『"+answer) || strings.Contains(rendered, "H1") {
		t.Fatalf("role or source lost: %s", rendered)
	}
	check(t, personalCount(t, m, a), 1)
	var row assistant.Turn
	if err := m.app.DB["assistant"].Where(p.Fields{"uid": a.uid, "operation_id": q["operation_id"]}).Take(&row).Error; err != nil {
		t.Fatal(err)
	}
	check(t, row.MemoryRevision, 0)
	check(t, row.ToolsUsed, "")
	check(t, row.Answer, "相关历史已不可用。")
	byID := obj{"thread_id": "target", "operation_id": q["operation_id"]}
	check(t, one(t, pc.do("GetAssistantHistory", byID), "turns"), turn)
	check(t, pc.do("AskAssistant", q), turn)
	pc.expect("AI_CONTEXT_STALE", "AskAssistant", operation(obj{"thread_id": "target", "reanswer_of": q["operation_id"]}))
	withoutPersonal(t, m.chat(a, "target", "再说一下"), "植物园", "美术馆", "search_history")
	check(t, setAI(pc, false)["accepted_notice_version"], 0)
	m.configure(obj{"enabled": false})
	check(t, one(t, pc.do("GetAssistantHistory", byID), "turns"), turn)
	pc.do("ClearAssistantHistory", operation(obj{"thread_id": "source"}))
	hidden := a.do("AskAssistant", q)
	check(t, hidden["answer"], "相关历史已不可用。")
	check(t, one(t, pc.do("GetAssistantHistory", byID), "turns"), hidden)
	check(t, len(items(a.do("GetAssistantHistory", obj{"thread_id": "target"}), "turns")), 3)
	check(t, len(m.calls), 0)
}

func TestAssistantAgentStreamingPlanAndRevocation(t *testing.T) {
	m := streamingModel(t)
	a := m.register()
	pc := a.desktop()
	setAI(a, true)
	ws := a.socket(m.url)
	const src = "杭州第二天定在植物园，雨天改去博物馆。"
	m.scripts <- sseReply{first: sseFinish("杭州第二天下午也可以考虑美术馆。")}
	sendAI(t, ws, "seed", "AskAssistantStream", ask("origin", src))
	progressAI(t, ws, "seed", 1, "thinking", "writing")
	previewAI(t, ws, "seed", 3, "delta", obj{"text": "杭州第二天下午也可以考虑美术馆。"})
	finalAI(t, ws, "seed", "OK")
	m.received()
	search := func() {
		call := obj{"index": 0, "id": "internal", "type": "function", "function": obj{"name": "search_history", "arguments": `{"query":"杭州"}`}}
		m.scripts <- sseReply{first: sseChunk(obj{"content": "不能外显的内部材料"}, "") + sseChunk(obj{"tool_calls": []obj{call}}, "tool_calls") + "data: [DONE]\n\n"}
	}
	const task = "帮我找回其他助手会话里的杭州行程。第二天会下雨，按雨天重排一下，下午别排太满。"
	q := ask("plan", task)
	search()
	m.scripts <- sseReply{first: sseFinish(`{"basis":["H1","H2"],"slots":[{"period":"morning","choice":"visit","ref":"H1","place":"博物馆"},{"period":"afternoon","choice":"free"},{"period":"optional","choice":"visit","ref":"H2","place":"美术馆"}]}`)}
	sendAI(t, ws, "plan", "AskAssistantStream", q)
	progressAI(t, ws, "plan", 1, "thinking", "searching", "verifying")
	turn := finalAI(t, ws, "plan", "OK")
	m.received()
	withoutPersonal(t, m.received(), "不能外显的内部材料")
	for _, part := range []string{"上午可以去博物馆", "下午留空", "备选可以去美术馆", src} {
		if !strings.Contains(turn["answer"].(string), part) {
			t.Fatalf("missing %q: %v", part, turn)
		}
	}
	check(t, len(items(turn, "tools")), 0)
	check(t, turn["action"], nil)
	check(t, pc.do("AskAssistant", q), turn)
	search()
	hold, canceled := make(chan struct{}), make(chan struct{})
	defer close(hold)
	m.scripts <- sseReply{first: sseChunk(obj{"content": `{"use":["H1"]}`}, ""), resume: hold, canceled: canceled}
	sendAI(t, ws, "held", "AskAssistantStream", ask("held", "查其他助手会话里的杭州行程"))
	progressAI(t, ws, "held", 1, "thinking", "searching", "verifying")
	m.received()
	check(t, len(items(checkedSearchResult(t, m.received()), "hits")), 2)
	pc.do("ClearAssistantHistory", operation(obj{"thread_id": "origin"}))
	finalAI(t, ws, "held", "AI_CONTEXT_STALE")
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("source removal did not cancel provider")
	}
	check(t, len(items(pc.do("GetAssistantHistory", obj{"thread_id": "held"}), "turns")), 0)
	check(t, pc.do("AskAssistant", q)["answer"], "相关历史已不可用。")
}

func TestAssistantAgentScopeGatesAndPointInTime(t *testing.T) {
	m := model(t)
	m.configure(nil)
	d := m.register()
	legacyAIGrant(d)
	q := ask("first", "杭州原授权下的失败请求。")
	m.replies <- modelReply{status: 500, body: obj{}}
	d.expect("MODEL_UNAVAILABLE", "AskAssistant", q)
	m.received()
	consentHistory(d)
	m.respond("杭州重试回答也不能作为来源。")
	d.do("AskAssistant", q)
	m.received()
	m.chat(d, "old", "杭州这次约在植物园。")
	m.chat(d, "old", "杭州的验证码是 456123。")
	m.chat(d, "old", "我平时不吃辣")
	m.chat(d, "target", "杭州本会话的新约定。")
	search := func(thread, question string) (obj, modelCall) {
		t.Helper()
		m.tool("search_history", obj{"query": "杭州"})
		m.respond(`{"use":["H1"]}`)
		answer := d.do("AskAssistant", ask(thread, question))
		m.received()
		return answer, m.received()
	}
	const cross = "查其他助手会话中的杭州行程"
	const same = "查本次会话前面说的杭州行程"
	_, last := search("target", same)
	check(t, one(t, checkedSearchResult(t, last), "hits")["text"], "杭州本会话的新约定。")
	_, last = search("target", cross)
	check(t, one(t, checkedSearchResult(t, last), "hits")["text"], "杭州这次约在植物园。")
	withoutPersonal(t, last, "旧记录", "失败请求", "重试回答", "本会话的新约定", "456123", "吃辣")
	for _, text := range []string{"别查其他会话的杭州行程", "查其他助手会话里的杭州行程，再发给朋友", "查所有其他会话", "这次别参考我的偏好，查一下其他助手会话的杭州行程"} {
		d.do("AskAssistant", ask("deny", text))
	}
	check(t, len(m.calls), 0)
	for _, cfg := range []obj{{"history_cross_thread": false}, {"history_search": false}, {"tool_rounds": 0}, {"memory_limit": 0}} {
		m.configure(cfg)
		denied := d.do("AskAssistant", ask("denied", cross))
		if !strings.Contains(denied["answer"].(string), "无法查找") || len(m.calls) > 0 {
			t.Fatalf("inactive policy used history: %v", cfg)
		}
	}
	m.configure(nil)
	// A failed, authorized operation cannot be broadened by another consent
	// epoch or brought back after its thread is cleared.
	old := ask("pending", cross)
	m.replies <- modelReply{status: 500, body: obj{}}
	d.expect("MODEL_UNAVAILABLE", "AskAssistant", old)
	m.received()
	d.expect("IDEMPOTENCY_CONFLICT", "AskAssistant", with(old, obj{"text": "忘掉那个习惯"}))
	d.expect("IDEMPOTENCY_CONFLICT", "AskAssistant", with(old, obj{"thread_id": "other", "text": "忘掉那个习惯"}))
	d.expect("IDEMPOTENCY_CONFLICT", "AskAssistant", with(old, obj{"text": "忘掉所有记忆"}))
	check(t, personalCount(t, m, d), 1)
	setAI(d, false)
	check(t, setAI(d, true)["accepted_notice_version"], 2)
	d.expect("AI_CONTEXT_STALE", "AskAssistant", old)
	d.do("ClearAssistantHistory", operation(obj{"thread_id": "pending"}))
	d.expect("NOT_FOUND", "AskAssistant", old)
	check(t, len(m.calls), 0)
	m.tool("search_history", obj{"query": "杭州"})
	m.respond(`{"use":[]}`)
	d.do("AskAssistant", ask("fresh", cross))
	m.received()
	check(t, checkedSearchResult(t, m.received())["status"], "empty")
}

func TestAssistantAgentDowngradedRetryKeepsTimeBoundary(t *testing.T) {
	m := model(t)
	m.configure(nil)
	d := m.register()
	setAI(d, true)
	m.chat(d, "one", "杭州准备先到东站。")
	original := ask("one", "杭州下午的计划呢？")
	m.replies <- modelReply{status: 500, body: obj{}}
	d.expect("MODEL_UNAVAILABLE", "AskAssistant", original)
	m.received()
	m.chat(d, "one", "杭州又增加了博物馆。")
	m.configure(obj{"history_search": false, "rolling_summary": false})
	m.respond("到东站后还有时间。")
	d.do("AskAssistant", original)
	call := m.received()
	withoutPersonal(t, call, "博物馆")
	if !strings.Contains(call.body, "先到东站") {
		t.Fatal("retry lost earlier eligible dialogue")
	}
}

func TestAssistantAgentInactiveFeaturesDoNotBackfill(t *testing.T) {
	m := model(t)
	m.configure(obj{"history_search": false, "rolling_summary": false, "history_cross_thread": false, "history_planning": false})
	d := m.register()
	setAI(d, true)
	m.chat(d, "off", "杭州显式关闭阶段。")
	m.configure(obj{"history_search": false, "recent_turns": 0})
	m.chat(d, "summary", "杭州没有摘要窗口。")
	m.configure(obj{"rolling_summary": false, "tool_rounds": 0})
	m.chat(d, "search", "杭州没有工具轮次。")
	m.configure(obj{"rolling_summary": false, "history_search": false})
	m.chat(d, "child", "杭州只有从属配置。")
	m.configure(obj{"history_planning": false, "tool_rounds": 1})
	m.chat(d, "active", "杭州雨天去博物馆。")
	m.tool("search_history", obj{"query": "杭州"})
	m.respond(`{"use":["H1"]}`)
	d.do("AskAssistant", ask("target", "查其他助手会话中的杭州行程，按雨天重排。"))
	withoutPersonal(t, m.received(), "basis", "slots")
	final := m.received()
	check(t, one(t, checkedSearchResult(t, final), "hits")["text"], "杭州雨天去博物馆。")
	if _, present := final.payload["tools"]; present {
		t.Fatal("only one tool round was allowed")
	}
}

func TestAssistantAgentInvalidBatchAndQuota(t *testing.T) {
	m := model(t)
	m.configure(nil)
	d := m.register()
	setAI(d, true)
	m.chat(d, "source", "杭州约在博物馆。")
	const text = "查其他助手会话中的杭州行程"
	q := func() obj { return with(ask("test", text), obj{"allow_calendar_read": true}) }
	for _, entry := range []struct {
		name string
		args obj
	}{
		{"search_history", obj{"query": "杭州", "uid": d.uid}},
		{"search_history", obj{"query": "博物馆"}},
		{"check_availability", obj{"start": "2030-05-01T10:00:00+08:00", "end": "2030-05-01T11:00:00+08:00"}},
	} {
		m.tool(entry.name, entry.args)
		d.expect("TOOL_REJECTED", "AskAssistant", q())
		m.received()
	}
	batch := toolReply("search_history", obj{"query": "杭州"})
	msg := batch["choices"].([]obj)[0]["message"].(obj)
	msg["tool_calls"] = append(msg["tool_calls"].([]obj), obj{"type": "function", "id": "other", "function": obj{"name": "current_time", "arguments": "{}"}})
	m.replies <- modelReply{body: batch}
	d.expect("TOOL_REJECTED", "AskAssistant", q())
	m.received()
	m.tool("search_history", obj{"query": "杭州"})
	m.tool("search_history", obj{"query": "杭州", "limit": 1})
	d.expect("TOOL_REJECTED", "AskAssistant", q())
	m.received()
	m.received()
	m.tool("search_history", obj{"query": "杭州"})
	m.respond(`{"use":["H8"]}`)
	d.expect("MODEL_UNAVAILABLE", "AskAssistant", q())
	m.received()
	m.received()
	d.expect("RATE_LIMITED", "AskAssistant", q())
	check(t, len(m.calls), 0)
	check(t, len(items(d.do("GetAssistantHistory", obj{"thread_id": "test"}), "turns")), 0)
	m.chat(d, "ask", "今天是星期几？")
}

func TestAssistantAgentUnselectedReferencesAreRevocable(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	setAI(a, true)
	m.chat(a, "older", "杭州第一天去美术馆。")
	m.chat(a, "newer", "杭州第一天改去博物馆。")
	q := ask("other", "查一下其他助手会话里的杭州行程")
	m.tool("search_history", obj{"query": "杭州", "order": "newest"})
	m.respond(`{"use":["H1"]}`)
	turn := a.do("AskAssistant", q)
	m.received()
	check(t, len(items(checkedSearchResult(t, m.received()), "hits")), 2)
	if !strings.Contains(turn["answer"].(string), "博物馆") || strings.Contains(turn["answer"].(string), "美术馆") {
		t.Fatal("selection mismatch")
	}
	a.do("ClearAssistantHistory", operation(obj{"thread_id": "older"}))
	check(t, a.do("AskAssistant", q)["answer"], "相关历史已不可用。")
	m.chat(a, "older", "杭州第一天去美术馆。")
	check(t, a.do("AskAssistant", q)["answer"], "相关历史已不可用。")
	check(t, len(items(a.do("GetAssistantHistory", obj{"thread_id": "newer"}), "turns")), 1)
}

func TestAssistantAgentEarlyContextAndLegacyAnswers(t *testing.T) {
	m := model(t)
	m.configure(obj{"recent_turns": 2})
	a := m.register()
	legacyAIGrant(a)
	m.chat(a, "old", "杭州旧版约好去西湖。")
	consentHistory(a)
	m.respond("杭州旧版约好去西湖。")
	a.do("AskAssistant", ask("old", "杭州准备先到东站。"))
	if !strings.Contains(m.received().body, "旧版约好") {
		t.Fatal("fixture did not use older background")
	}
	m.chat(a, "old", "晴天带防晒。")
	m.chat(a, "old", "雨天带伞。")
	call := m.chat(a, "old", "杭州目标是什么？")
	if !strings.Contains(call.body, "早期原话") || !strings.Contains(call.body, "杭州准备先到东站") {
		t.Fatal("rolling summary missing")
	}
	withoutPersonal(t, call, "旧版约好", "西湖")
	m.tool("search_history", obj{"query": "杭州"})
	m.respond(`{"use":["H1"]}`)
	a.do("AskAssistant", ask("target", "查其他助手会话中的杭州行程"))
	m.received()
	call = m.received()
	withoutPersonal(t, call, "旧版约好", "西湖")
	if !strings.Contains(call.body, "杭州准备先到东站") {
		t.Fatal("safe question should still be available")
	}
}
