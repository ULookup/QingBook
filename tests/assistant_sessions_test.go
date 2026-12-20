package tests

import (
	"strings"
	"testing"
	"time"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant"
	"qingbook/internal/services/assistant/memory"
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
	setAI(a, true)
	first := with(ask(old, "暗号是青瓦，请帮我预览日程"), obj{"use_memory": true, "allow_calendar_read": true})
	hold := make(chan struct{})
	at := time.Now().In(time.FixedZone("CST", 8*3600)).Add(48 * time.Hour).Truncate(time.Hour)
	m.replies <- modelReply{body: toolReply("prepare_schedule", proposal(at)), block: hold}
	result := make(chan answer, 1)
	go func() { result <- a.request("AskAssistant", first) }()
	if call := m.received(); strings.Contains(call.body, "prepare_memory") || !strings.Contains(call.body, "check_availability") {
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
	a.expect("INVALID_ARGUMENT", "GetTurnMemories", turnQuery(q))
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
	check(t, one(t, pc.do("GetAssistantHistory", turnQuery(first)), "turns")["thread_id"], old)
	pc.do("ClearAssistantHistory", operation(obj{"thread_id": thread}))
	check(t, len(items(a.do("GetAssistantHistory", turnQuery(q)), "turns")), 0)
	check(t, one(t, a.do("ListAssistantThreads", nil), "threads")["thread_id"], old)
	check(t, personalCount(t, m, a), 0)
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
	m.chat(a, "old", "我喜欢绿茶")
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
	setAI(a, true)
	m.chat(a, "source", "我不吃香菜")
	original := ask("weekend", "今晚吃什么？")
	m.respond("清汤面")
	a.do("AskAssistant", original)
	if !strings.Contains(m.received().body, "不吃香菜") {
		t.Fatal("no direct memory")
	}
	m.respond("搭配青菜")
	a.do("AskAssistant", ask("weekend", "请展开"))
	if body := m.received().body; !strings.Contains(body, "清汤面") || strings.Contains(body, "不吃香菜") {
		t.Fatal("missing follow-up or unnecessary direct disclosure")
	}
	edit := with(ask("weekend", "这次别参考我的偏好，晚餐怎么选？"), obj{"reanswer_of": original["operation_id"]})
	b.expect("NOT_FOUND", "AskAssistant", edit)
	pc.expect("INVALID_ARGUMENT", "AskAssistant", with(edit, obj{"excluded_memories": []obj{{"memory_id": "obsolete", "version": 1}}}))
	m.respond("餐厅")
	reply := pc.do("AskAssistant", edit)
	withoutPersonal(t, m.received(), "清汤面", "不吃香菜", "搭配青菜", "check_availability")
	check(t, pc.do("AskAssistant", edit)["answer"], reply["answer"])
	pc.expect("IDEMPOTENCY_CONFLICT", "AskAssistant", with(edit, obj{"text": "复用编号但变更输入"}))
	check(t, len(m.calls), 0)
	if !strings.Contains(m.chat(a, "another", "晚餐吃什么？").body, "不吃香菜") {
		t.Fatal("temporary exclusion changed permanent recall")
	}
	a.do("AskAssistant", ask("correction", "忘掉我的口味"))
	withoutPersonal(t, m.chat(pc, "weekend", "今晚吃什么？"), "不吃香菜", "清汤面", "搭配青菜")
	history := items(pc.do("GetAssistantHistory", obj{"thread_id": "weekend"}), "turns")
	check(t, len(history), 4)
	check(t, history[3].(obj)["answer"], "清汤面")
	pc.expect("INVALID_ARGUMENT", "GetAssistantHistory", with(turnQuery(original), obj{"limit": 1}))
	check(t, len(items(b.do("GetAssistantHistory", turnQuery(original)), "turns")), 0)
	check(t, len(items(pc.do("GetAssistantHistory", with(turnQuery(original), obj{"thread_id": "other"})), "turns")), 0)
}

func TestAssistantMemorySourcesRespectByteBudget(t *testing.T) {
	m := model(t)
	m.configure(obj{"context_bytes": 4096, "memory_limit": 3, "tool_rounds": 0})
	a := m.register()
	setAI(a, true)
	m.chat(a, "diet", "我平时不吃辣")
	m.chat(a, "diet", "我不吃香菜")
	m.chat(a, "diet", "我不吃花生")
	db := m.app.DB["assistant"]
	var facts []memory.Fact
	if err := db.Where(p.Fields{"uid": a.uid}).Find(&facts).Error; err != nil {
		t.Fatal(err)
	}
	check(t, len(facts), 3)
	candidates := map[string]string{}
	for i, row := range facts {
		text := strings.Repeat(string(rune('甲'+i)), 120)
		if err := db.Model(&row).Update("body", text).Error; err != nil {
			t.Fatal(err)
		}
		candidates[row.ID] = text
	}
	m.respond(strings.Repeat("回", 695))
	a.do("AskAssistant", ask("budget", "之前的讨论"))
	m.received()
	q := ask("budget", "今晚吃什么？")
	m.respond("完成")
	a.do("AskAssistant", q)
	body := m.received().body
	var src assistant.TurnMemory
	if err := db.Where(p.Fields{"uid": a.uid, "operation_id": q["operation_id"]}).Take(&src).Error; err != nil {
		t.Fatal(err)
	}
	check(t, len(src.Links), 2)
	for _, item := range src.Links {
		if item.ProvidedAt == 0 || !strings.Contains(body, candidates[item.ID]) || strings.Contains(body, item.ID) {
			t.Fatal("source differs from actual model input")
		}
		delete(candidates, item.ID)
	}
	for _, text := range candidates {
		if strings.Contains(body, text) {
			t.Fatal("sent unreported memory")
		}
	}
}
