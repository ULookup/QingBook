package tests

import (
	"context"
	"strings"
	"testing"
	"time"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant"
)

func proposal(at time.Time) obj {
	return obj{"title": "提交材料", "start": at.Format(time.RFC3339), "end": at.Add(time.Hour).Format(time.RFC3339),
		"time_zone": "Asia/Shanghai", "reminder": "in_app", "minutes_before": 15, "note": "带纸质文件"}
}
func decision(a obj) obj { return obj{"action_id": a["action_id"], "expected_version": a["version"]} }

func TestAssistantScheduleApprovalAndReplay(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	pc := a.desktop()
	at := time.Now().In(time.FixedZone("CST", 8*3600)).Add(72 * time.Hour).Truncate(time.Hour)
	args := proposal(at)
	m.tool("prepare_schedule", args)
	ambiguous := a.do("AskAssistant", ask("plan", "下周五八点提醒我交材料"))
	check(t, ambiguous["action"], nil)
	if !strings.Contains(ambiguous["answer"].(string), "上午") {
		t.Fatal("missing clarification")
	}
	m.received()
	q := ask("plan", "已确定具体起止时间，请预览，提前十五分钟站内提醒")
	m.tool("prepare_schedule", args)
	turn := pc.do("AskAssistant", q)
	m.received()
	draft := turn["action"].(obj)
	check(t, draft["kind"], "create_schedule")
	check(t, draft["status"], "pending")
	check(t, draft["appointment"].(obj)["start_time"], at.UnixMilli())
	check(t, draft["preferences"].(obj)["minutes_before"], 15)
	check(t, a.do("AskAssistant", q)["action"].(obj)["action_id"], draft["action_id"])
	qid := decision(draft)
	b.expect("NOT_FOUND", "ConfirmAssistantAction", qid)
	a.expect("INVALID_ARGUMENT", "ConfirmAssistantAction", with(qid, obj{"title": "篡改"}))
	a.expect("VERSION_CONFLICT", "ConfirmAssistantAction", with(qid, obj{"expected_version": 2}))
	check(t, len(items(a.do("ListSchedules", interval(at.UnixMilli())), "schedules")), 0)
	results := race(func() answer { return a.request("ConfirmAssistantAction", qid) }, func() answer { return pc.request("ConfirmAssistantAction", qid) })
	var id any
	for _, result := range results {
		data := requireOK(t, result)
		got := data["calendar"].(obj)["schedule"].(obj)["schedule_id"]
		if id == nil {
			id = got
		}
		check(t, got, id)
		check(t, data["action"].(obj)["status"], "confirmed")
		check(t, data["action"].(obj)["result_id"], id)
	}
	check(t, one(t, a.do("ListSchedules", interval(at.UnixMilli())), "schedules")["schedule_id"], id)
	check(t, len(items(b.do("ListSchedules", interval(at.UnixMilli())), "schedules")), 0)
	check(t, a.do("ConfirmAssistantAction", qid)["action"].(obj)["result_id"], id)
	a.expect("VERSION_CONFLICT", "RejectAssistantAction", qid)
	m.tool("prepare_schedule", args)
	another := a.do("AskAssistant", operation(q))["action"].(obj)
	m.received()
	a.expect("INVALID_ARGUMENT", "ConfirmAssistantAction", with(decision(another), obj{"allow_conflicts": true}))
	pending := a.do("ConfirmAssistantAction", decision(another))
	check(t, pending["calendar"].(obj)["needs_confirmation"], true)
	check(t, pending["action"].(obj)["version"], 2)
	a.expect("VERSION_CONFLICT", "ConfirmAssistantAction", decision(another))
	a.do("ConfirmAssistantAction", with(decision(pending["action"].(obj)), obj{"allow_conflicts": true}))
	check(t, len(items(a.do("ListSchedules", interval(at.UnixMilli())), "schedules")), 2)
}

func TestAssistantReadToolsAndUntrustedArguments(t *testing.T) {
	m := model(t)
	m.configure(obj{"tool_rounds": 2})
	a := m.register()
	at := time.Now().In(time.FixedZone("CST", 8*3600)).Add(72 * time.Hour).Truncate(time.Hour)
	args := proposal(at)
	a.do("CreateSchedule", operation(obj{"appointment": appointment(at.UnixMilli(), "绝不能进入模型的私密标题")}))
	window := obj{"start": args["start"], "end": args["end"]}
	q := ask("tools", "帮我检查是否空闲")
	m.tool("check_availability", window)
	a.expect("TOOL_REJECTED", "AskAssistant", q)
	if strings.Contains(m.received().body, "check_availability") {
		t.Fatal("unauthorized tool advertised")
	}
	m.tool("current_time", obj{})
	m.tool("check_availability", window)
	m.respond("该时间段已有安排")
	check(t, a.do("AskAssistant", with(q, obj{"allow_calendar_read": true}))["answer"], "该时间段已有安排")
	for i := range 3 {
		call := m.received()
		if strings.Contains(call.body, "私密标题") || strings.Contains(call.body, a.uid) {
			t.Fatal("private calendar data or account ID in model input")
		}
		if i == 2 {
			list := items(call.payload, "messages")
			last := list[len(list)-1].(obj)
			check(t, last["role"], "tool")
			check(t, last["content"], `{"busy":true}`)
			if _, ok := call.payload["tools"]; ok {
				t.Fatal("tool loop unbounded")
			}
		}
	}
	for _, tc := range []struct {
		name string
		args obj
	}{
		{"SendMessage", obj{"text": "代发"}}, {"prepare_schedule", with(args, obj{"user_id": a.uid})}, {"current_time", obj{"shell": "bad"}}, {"CreateSchedule", args},
	} {
		m.tool(tc.name, tc.args)
		a.expect("TOOL_REJECTED", "AskAssistant", ask("tools", "测试未知或越权工具"))
		m.received()
	}
	for _, invalid := range []obj{{"time_zone": "UTC"}, {"end": args["start"]}, {"reminder": "external"}, {"minutes_before": -1}} {
		m.tool("prepare_schedule", with(args, invalid))
		check(t, a.do("AskAssistant", ask("tools", "生成日程预览"))["action"], nil)
		m.received()
	}
	check(t, len(items(a.do("ListSchedules", interval(at.UnixMilli())), "schedules")), 1)
}

func TestAssistantRemovedMemoryToolAndScheduleExpiry(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	setAI(a, true)
	m.tool("prepare_memory", obj{"text": "偏爱早班车"})
	a.expect("TOOL_REJECTED", "AskAssistant", ask("prefs", "我偏爱早班车"))
	withoutPersonal(t, m.received(), "prepare_memory")
	check(t, personalCount(t, m, a), 0)
	at := time.Now().In(time.FixedZone("CST", 8*3600)).Add(72 * time.Hour).Truncate(time.Hour)
	propose := func() obj {
		m.tool("prepare_schedule", proposal(at))
		draft := a.do("AskAssistant", ask("prefs", "请预览日程"))["action"].(obj)
		m.received()
		if _, exists := draft["memory"]; exists {
			t.Fatal("private field in public action")
		}
		return decision(draft)
	}
	first := propose()
	a.do("RejectAssistantAction", first)
	a.expect("VERSION_CONFLICT", "ConfirmAssistantAction", first)
	old := propose()
	db := m.app.DB["assistant"]
	if err := db.Model(&assistant.Action{}).Where(p.Fields{"action_id": old["action_id"]}).Update("expires_at", 1).Error; err != nil {
		t.Fatal(err)
	}
	a.expect("ACTION_EXPIRED", "ConfirmAssistantAction", old)
	if err := m.app.Assistant.Cleanup(context.Background()); err != nil {
		t.Fatal(err)
	}
	a.expect("ACTION_EXPIRED", "ConfirmAssistantAction", old)
	approved := propose()
	check(t, a.do("ConfirmAssistantAction", approved)["action"].(obj)["status"], "confirmed")
	m.configure(obj{"enabled": false})
	check(t, a.do("ConfirmAssistantAction", approved)["action"].(obj)["status"], "confirmed")
}

func TestAssistantLimitsAndConcurrentInvalidation(t *testing.T) {
	m := model(t)
	m.configure(obj{"context_bytes": 4096, "recent_turns": 4, "tool_rounds": 0})
	a := m.register()
	pc := a.desktop()
	a.expect("CONTEXT_TOO_LARGE", "AskAssistant", ask("limits", strings.Repeat("大", 2000)))
	for i := range 4 {
		m.respond(strings.Repeat("回", 400))
		a.do("AskAssistant", ask("limits", strings.Repeat("字", 400)+string(rune('0'+i))))
		if call := m.received(); len(call.body) > 4096 || len(items(call.payload, "messages")) > 4 {
			t.Fatal("context budget exceeded")
		}
	}
	for _, kind := range []string{"clear", "forget", "config", "revoke"} {
		setAI(pc, true)
		m.chat(pc, "evidence", "我不吃香菜")
		hold := make(chan struct{})
		m.replies <- modelReply{body: textReply("不应保存"), block: hold}
		result := make(chan answer, 1)
		go func() { result <- a.request("AskAssistant", ask(kind, "今晚吃什么？")) }()
		m.received()
		pc.expect("AI_BUSY", "AskAssistant", ask(kind, "不可交错"))
		want := "AI_CONTEXT_STALE"
		switch kind {
		case "clear":
			pc.do("ClearAssistantHistory", operation(obj{"thread_id": kind}))
		case "forget":
			pc.do("AskAssistant", ask("erase", "忘掉我的口味"))
		case "config":
			m.configure(obj{"model": "newer"})
		case "revoke":
			pc.do("RevokeSession", obj{"session_id": a.sid})
			want = "UNAUTHENTICATED"
		}
		close(hold)
		res := <-result
		check(t, res.code, want)
		check(t, len(items(pc.do("GetAssistantHistory", obj{"thread_id": kind}), "turns")), 0)
	}
}
