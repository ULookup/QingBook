package tests

import (
	"strings"
	"testing"
	"time"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant"
)

func turnQuery(q obj) obj {
	return obj{"thread_id": q["thread_id"], "operation_id": q["operation_id"]}
}

func TestAssistantNewThreadIsolationAndRetry(t *testing.T) {
	m := model(t)
	a := m.register()
	pc := a.desktop()
	blank := a.do("StartAssistantThread", nil)["thread_id"].(string)
	m.configure(obj{"history_hours": 1})
	old := a.do("StartAssistantThread", nil)["thread_id"].(string)
	if old == blank {
		t.Fatal("thread id reused")
	}
	check(t, len(items(pc.do("ListAssistantThreads", nil), "threads")), 0)
	a.do("SaveMemory", operation(obj{"text": "单独保存的偏好", "pinned": true}))
	first := with(ask(old, "暗号是青瓦，请帮我预览日程"), obj{"use_memory": true, "allow_calendar_read": true})
	hold := make(chan struct{})
	at := time.Now().In(time.FixedZone("CST", 8*3600)).Add(48 * time.Hour).Truncate(time.Hour)
	m.replies <- modelReply{body: toolReply("prepare_schedule", proposal(at)), block: hold}
	result := make(chan answer, 1)
	go func() { result <- a.request("AskAssistant", first) }()
	if call := m.received(); !strings.Contains(call.body, "单独保存的偏好") || !strings.Contains(call.body, "check_availability") {
		t.Fatal("missing explicitly authorized context")
	}

	thread := pc.do("StartAssistantThread", nil)["thread_id"].(string)
	q := ask(thread, "暗号是什么？我们约在东门。")
	m.replies <- modelReply{status: 503}
	pc.expect("MODEL_UNAVAILABLE", "AskAssistant", q)
	m.received()
	check(t, len(items(a.do("ListAssistantThreads", nil), "threads")), 0)
	m.respond("请补充暗号。")
	turn := pc.do("AskAssistant", q)
	check(t, turn["thread_id"], thread)
	check(t, turn["expires_at"], 0)
	call := m.received()
	check(t, len(items(call.payload, "messages")), 2)
	for _, marker := range []string{"青瓦", "单独保存的偏好", "check_availability", old} {
		if strings.Contains(call.body, marker) {
			t.Fatal("new thread reused private context")
		}
	}
	check(t, a.do("AskAssistant", q)["answer"], turn["answer"])
	check(t, a.do("GetTurnMemories", turnQuery(q))["status"], "disabled")
	check(t, one(t, pc.do("ListAssistantThreads", nil), "threads")["thread_id"], thread)
	check(t, len(m.calls), 0)

	close(hold)
	late := requireOK(t, <-result)
	check(t, late["thread_id"], old)
	check(t, late["action"].(obj)["status"], "pending")
	check(t, one(t, pc.do("GetAssistantHistory", obj{"thread_id": old}), "turns")["action"].(obj)["action_id"], late["action"].(obj)["action_id"])
	check(t, one(t, a.do("GetAssistantHistory", obj{"thread_id": thread}), "turns")["action"], nil)
	m.respond("约在东门。")
	pc.do("AskAssistant", ask(thread, "在哪里？"))
	if body := m.received().body; !strings.Contains(body, "东门") || strings.Contains(body, "青瓦") || strings.Contains(body, "check_availability") {
		t.Fatal("new follow-up mixed prior threads")
	}
	m.respond("青瓦")
	a.do("AskAssistant", with(ask(old, "之前的暗号呢？"), obj{"use_memory": true, "allow_calendar_read": true}))
	if body := m.received().body; !strings.Contains(body, "青瓦") || strings.Contains(body, "东门") {
		t.Fatal("old thread lost or mixed context on resumption")
	}

	// Time limits govern live context only. Retain both the old turns and
	// their memory links, including installations with old retention dates.
	db := m.app.DB["assistant"]
	oldTime := p.Now() - (31 * 24 * time.Hour).Milliseconds()
	for i, op := range []any{q["operation_id"], first["operation_id"]} {
		if err := db.Model(&assistant.Turn{}).Where(p.Fields{"uid": a.uid, "operation_id": op}).
			Updates(p.Fields{"created_at": oldTime + int64(i), "expires_at": oldTime + minute}).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := m.app.Assistant.Cleanup(t.Context()); err != nil {
		t.Fatal(err)
	}
	m.respond("不记得了。")
	a.do("AskAssistant", ask(thread, "再想一想"))
	if body := m.received().body; strings.Contains(body, "暗号是什么") {
		t.Fatal("old question exceeded the configured input window")
	}
	m.configure(obj{"enabled": false})
	check(t, len(items(pc.do("ListAssistantThreads", nil), "threads")), 2)
	check(t, len(items(pc.do("GetAssistantHistory", obj{"thread_id": thread}), "turns")), 3)
	check(t, pc.do("GetTurnMemories", turnQuery(first))["status"], "provided")
	pc.do("ClearAssistantHistory", operation(obj{"thread_id": thread}))
	a.expect("NOT_FOUND", "GetTurnMemories", turnQuery(q))
	check(t, one(t, a.do("ListAssistantThreads", nil), "threads")["thread_id"], old)
	check(t, len(items(a.do("ListMemories", nil), "memories")), 1)
	check(t, len(items(a.do("ListSchedules", interval(at.UnixMilli())), "schedules")), 0)
	var n int64
	if err := db.Model(&assistant.TurnMemory{}).Where(p.Fields{"uid": a.uid, "thread_id": thread}).Count(&n).Error; err != nil {
		t.Fatal(err)
	}
	check(t, n, 0)
	check(t, len(m.calls), 0)
}

func TestAssistantReanswerOriginalQuestion(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	a.do("SaveMemory", operation(obj{"text": "偏好绿茶", "pinned": true}))
	q := with(ask("drinks", "推荐一款饮品"), obj{"use_memory": true, "allow_calendar_read": true})
	m.respond("上次建议龙井")
	a.do("AskAssistant", q)
	m.received()
	refresh := operation(obj{"thread_id": "drinks"})
	a.expect("INVALID_ARGUMENT", "AskAssistant", refresh)
	refresh["reanswer_of"] = q["operation_id"]
	m.respond("这次建议热牛奶")
	reply := a.desktop().do("AskAssistant", refresh)
	check(t, reply["question"], q["text"])
	call := m.received()
	if !strings.Contains(call.body, q["text"].(string)) || strings.Contains(call.body, "绿茶") ||
		strings.Contains(call.body, "龙井") || strings.Contains(call.body, "check_availability") {
		t.Fatal("re-answer must reuse only the question")
	}
	check(t, a.do("AskAssistant", refresh)["answer"], reply["answer"])
	check(t, len(m.calls), 0)
}

func TestAssistantTurnMemoriesAndReanswer(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	pc := a.desktop()
	outdoor := a.do("SaveMemory", operation(obj{"text": "喜欢徒步"}))
	rain := a.do("SaveMemory", operation(obj{"text": "雨天带雨衣"}))
	hike := with(ask("weekend", "徒步路线"), obj{"use_memory": true})
	m.respond("南山木栈道")
	a.do("AskAssistant", hike)
	m.received()
	indirect := with(ask("weekend", "请展开"), obj{"use_memory": true})
	m.respond("木栈道附近有观景台")
	a.do("AskAssistant", indirect)
	if body := m.received().body; !strings.Contains(body, "南山木栈道") || strings.Contains(body, "喜欢徒步") {
		t.Fatal("unexpected indirect context")
	}
	check(t, a.do("GetTurnMemories", turnQuery(indirect))["status"], "no_match")

	original := with(ask("weekend", "雨天徒步的日程预览"), obj{"use_memory": true, "allow_calendar_read": true})
	at := time.Now().In(time.FixedZone("CST", 8*3600)).Add(48 * time.Hour).Truncate(time.Hour)
	m.tool("prepare_schedule", proposal(at))
	draft := a.do("AskAssistant", original)["action"].(obj)
	m.received()
	sources := pc.do("GetTurnMemories", turnQuery(original))
	check(t, sources["question"], original["text"])
	check(t, sources["status"], "provided")
	check(t, len(items(sources, "memories")), 2)
	b.expect("NOT_FOUND", "GetTurnMemories", turnQuery(original))
	a.expect("NOT_FOUND", "GetTurnMemories", with(turnQuery(original), obj{"thread_id": "other"}))

	exclude := obj{"memory_id": outdoor["memory_id"], "version": outdoor["version"]}
	edit := with(ask("weekend", "雨天徒步以外可以做什么？"), obj{
		"use_memory": true, "reanswer_of": original["operation_id"], "excluded_memories": []obj{exclude},
	})
	b.expect("NOT_FOUND", "AskAssistant", edit)
	pc.expect("VERSION_CONFLICT", "AskAssistant", with(edit, obj{"excluded_memories": []obj{with(exclude, obj{"version": 2})}}))
	m.respond("可以带雨衣参观公园")
	reply := pc.do("AskAssistant", edit)
	check(t, reply["action"], nil)
	body := m.received().body
	if !strings.Contains(body, "雨天带雨衣") || !strings.Contains(body, edit["text"].(string)) {
		t.Fatal("excluded an unrelated, permitted memory or lost the edited question")
	}
	for _, marker := range []string{"喜欢徒步", "南山木栈道", "观景台", "日程预览", "check_availability", draft["action_id"].(string)} {
		if strings.Contains(body, marker) {
			t.Fatalf("re-answer reused excluded context %q", marker)
		}
	}
	check(t, one(t, a.do("GetTurnMemories", turnQuery(edit)), "memories")["memory"].(obj)["memory_id"], rain["memory_id"])
	check(t, len(items(a.do("ListMemories", nil), "memories")), 2)
	check(t, pc.do("AskAssistant", edit)["answer"], reply["answer"])
	pc.expect("IDEMPOTENCY_CONFLICT", "AskAssistant", with(edit, obj{"text": "复用编号但变更输入"}))
	check(t, len(m.calls), 0)
	m.respond("记忆仍在")
	a.do("AskAssistant", with(ask("separate", "徒步"), obj{"use_memory": true}))
	if !strings.Contains(m.received().body, "喜欢徒步") {
		t.Fatal("temporary exclusion permanently changed recall")
	}

	remove := operation(obj{"memory_id": outdoor["memory_id"], "expected_version": 1})
	a.do("DeleteMemory", remove)
	pc.expect("VERSION_CONFLICT", "SaveMemory", operation(with(remove, obj{"text": "旧端修改"})))
	pc.expect("VERSION_CONFLICT", "AskAssistant", operation(edit))
	check(t, one(t, pc.do("GetTurnMemories", turnQuery(original)), "memories")["memory"].(obj)["memory_id"], rain["memory_id"])
	m.configure(obj{"enabled": false})
	pc.do("SaveMemory", operation(obj{"memory_id": rain["memory_id"], "expected_version": 1, "text": "现在改带雨伞"}))
	outdated := a.do("GetTurnMemories", turnQuery(original))
	check(t, outdated["status"], "outdated")
	check(t, len(items(outdated, "memories")), 0)
	a.expect("AI_DISABLED", "AskAssistant", operation(edit))
	check(t, len(items(a.do("ListSchedules", interval(at.UnixMilli())), "schedules")), 0)
	history := items(pc.do("GetAssistantHistory", obj{"thread_id": "weekend"}), "turns")
	check(t, len(history), 4)
	check(t, history[1].(obj)["action"].(obj)["action_id"], draft["action_id"])
	check(t, history[3].(obj)["answer"], "南山木栈道")
	check(t, len(m.calls), 0)
}

func TestAssistantMemorySourcesRespectByteBudget(t *testing.T) {
	m := model(t)
	m.configure(obj{"context_bytes": 4096, "memory_limit": 3, "tool_rounds": 0})
	a := m.register()
	candidates := map[any]string{}
	for _, marker := range []string{"甲", "乙", "丙"} {
		text := strings.Repeat(marker, 450)
		memory := a.do("SaveMemory", operation(obj{"text": text, "pinned": true}))
		candidates[memory["memory_id"]] = text
	}
	q := with(ask("budget", "测试字节上限"), obj{"use_memory": true})
	m.respond("完成")
	a.do("AskAssistant", q)
	body := m.received().body
	sources := items(a.do("GetTurnMemories", turnQuery(q)), "memories")
	check(t, len(sources), 2)
	for _, raw := range sources {
		item := raw.(obj)
		mem := item["memory"].(obj)
		if item["provided_at"] == "0" || !strings.Contains(body, candidates[mem["memory_id"]]) || strings.Contains(body, mem["memory_id"].(string)) {
			t.Fatal("reference differs from actual model input")
		}
		delete(candidates, mem["memory_id"])
	}
	for _, text := range candidates {
		if strings.Contains(body, text) {
			t.Fatal("sent unreported memory")
		}
	}
}
