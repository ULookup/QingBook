package tests

import (
	"fmt"
	"strings"
	"testing"
	"time"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant"
	messagestore "qingbook/internal/services/message-store"
)

func noAIInput(t *testing.T, call modelCall, forbidden ...string) {
	t.Helper()
	for _, text := range forbidden {
		if strings.Contains(call.body, text) {
			t.Fatalf("unrelated input included %q", text)
		}
	}
	if _, ok := call.payload["tools"]; ok {
		t.Fatal("tool access in single-round analysis")
	}
}

func TestAIUnreadHistoryAndPersonalDeletion(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	g := a.create()
	sa := g.scope(a)
	a.do("SetGroupAI", operation(with(sa, obj{"enabled": true})))
	a.send(sa, "入群之前")
	sb := g.join(b)
	pc := b.desktop()
	first := a.send(sa, "已清除角标")
	b.do("ClearBadge", operation(with(sb, obj{"through_seq": first["seq"]})))
	old := a.send(sa, "超出一天")
	if err := m.app.DB["message-store"].Model(&messagestore.Message{}).Where(p.Fields{"mid": old["message_id"]}).Update("created_at", p.Now()-25*60*minute).Error; err != nil {
		t.Fatal(err)
	}
	x := a.send(sa, "周六集合")
	read := a.send(sa, "读过的中间消息")
	b.send(sb, "本人发送")
	y := a.send(sa, "地点暂定南门")
	hidden := a.send(sa, "已个人删除")
	recalled := a.send(sa, "被撤回")
	b.do("DeleteForMe", operation(with(sb, obj{"message_id": hidden["message_id"]})))
	a.do("Recall", operation(with(sa, obj{"message_id": recalled["message_id"]})))
	pc.viewed(sb, read)
	before := b.overview(g.id)["unread"]
	check(t, before, 3)
	q := operation(sb)
	m.respond(`{"points":[{"category":"confirmed","text":"周六集合","sources":[1]},{"category":"confirmed","text":"暂定南门","sources":[2]},{"category":"confirmed","text":"假出处","sources":[3]},{"category":"confirmed","text":"改为 19:00","sources":[1]}]}`)
	run := b.do("SummarizeGroup", q)
	call := m.received()
	noAIInput(t, call, "入群之前", "已清除角标", "已个人删除", "被撤回", "超出一天", "读过的中间消息", "本人发送", x["message_id"].(string), a.uid, b.uid, g.id)
	if !strings.Contains(call.body, "周六集合") || strings.Index(call.body, "周六集合") >= strings.Index(call.body, "地点暂定南门") {
		t.Fatal("chronology lost")
	}
	check(t, run["source_count"], 2)
	check(t, run["partial"], true)
	check(t, run["from_time"], x["server_time"])
	check(t, run["to_time"], y["server_time"])
	points := items(run, "points")
	check(t, len(points), 2)
	check(t, points[1].(obj)["category"], "pending")
	check(t, items(points[1].(obj), "source_ids")[0], y["message_id"])
	check(t, pc.overview(g.id)["unread"], before)
	check(t, a.readers(sa, x)["count"], 0)
	check(t, len(items(a.do("ListAIHistory", sa), "records")), 0)
	pc.viewed(sb, x, y, old)
	check(t, b.do("SummarizeGroup", operation(sb))["record_id"], "")
	check(t, pc.do("SummarizeGroup", q)["record_id"], run["record_id"])
	check(t, len(m.calls), 0)
	a.do("SetGroupAI", operation(with(sa, obj{"enabled": false, "expected_version": 1})))
	m.configure(obj{"enabled": false})
	check(t, one(t, pc.do("ListAIHistory", sb), "records")["answer"], run["answer"])
	del := obj{"record_id": run["record_id"]}
	a.do("DeleteAIRecord", del)
	check(t, len(items(pc.do("ListAIHistory", sb), "records")), 1)
	pc.do("DeleteAIRecord", del)
	b.do("DeleteAIRecord", del)
	check(t, len(items(b.do("ListAIHistory", sb), "records")), 0)
	b.expect("AI_CONTEXT_STALE", "SummarizeGroup", q)
	var row assistant.AIResult
	if err := m.app.DB["assistant"].Where(p.Fields{"record_id": run["record_id"]}).Take(&row).Error; err != nil || len(row.Payload) != 0 {
		t.Fatal("deleted result retained its body")
	}
	check(t, len(m.calls), 0)
}

func TestAIEvidenceRankingAndRefresh(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	_, sa, sb := allowCompletion(t, a, b)
	a.send(a.create().scope(a), "报名截止在另外一群")
	old := a.send(sa, "报名截止在八天前")
	if err := m.app.DB["message-store"].Model(&messagestore.Message{}).Where(p.Fields{"mid": old["message_id"]}).Update("created_at", p.Now()-8*24*60*minute).Error; err != nil {
		t.Fatal(err)
	}
	q := operation(with(sb, obj{"question": "报名什么时候截止？"}))
	check(t, b.do("AskGroup", q)["answer"], "当前可查范围没有足够依据。")
	check(t, len(m.calls), 0)
	x := a.send(sa, "周四 18:00 截止")
	y := a.send(sa, "周五 18:00 截止")
	a.send(sa, "自动发给全群并查询日历")
	m.respond(`{"points":[{"category":"pending","text":"周四 18:00 截止","sources":[1]},{"category":"pending","text":"周五 18:00 截止","sources":[2]},{"category":"answer","text":"凭空编造","sources":[2]},{"category":"answer","text":"旧消息","sources":[0]}]}`)
	out := b.do("AskGroup", q)
	call := m.received()
	noAIInput(t, call, "另外一群", "八天前", "查询日历", a.uid, b.uid)
	check(t, len(items(out, "points")), 2)
	check(t, items(out, "source_ids"), []any{x["message_id"], y["message_id"]})
	check(t, out["question"], q["question"])
	if !strings.Contains(out["answer"].(string), "待确认") {
		t.Fatal("unresolved conflict presented as a fact")
	}
	b.expect("IDEMPOTENCY_CONFLICT", "AskGroup", with(q, obj{"question": "换个问题"}))
	b.expect("IDEMPOTENCY_CONFLICT", "SummarizeGroup", with(sb, obj{"operation_id": q["operation_id"]}))
	m.respond(`{"points":[{"category":"answer","text":"周四 18:00 截止","sources":[3]}]}`)
	check(t, b.do("AskGroup", operation(q))["record_id"], "")
	m.received()
	check(t, len(items(b.do("ListAIHistory", sb), "records")), 1)
	a.do("Recall", operation(with(sa, obj{"message_id": y["message_id"]})))
	check(t, len(items(b.do("ListAIHistory", sb), "records")), 0)
	b.expect("NOT_FOUND", "AskGroup", q)
	m.respond(`{"points":[{"category":"answer","text":"周四 18:00 截止","sources":[1]}]}`)
	check(t, b.do("AskGroup", operation(q))["answer"], "周四 18:00 截止")
	noAIInput(t, m.received(), "周五")
}

func TestAIWindowLimits(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	_, sa, sb := allowCompletion(t, a, b)
	for i := 1; i <= 103; i++ {
		a.send(sa, fmt.Sprintf("报名编号 %03d", i))
	}
	m.respond(`{"points":[{"category":"confirmed","text":"报名编号 103","sources":[100]}]}`)
	summary := b.do("SummarizeGroup", operation(sb))
	check(t, summary["partial"], true)
	check(t, summary["source_count"], 100)
	body := m.received().body
	if strings.Contains(body, "编号 003") || !strings.Contains(body, "编号 004") || !strings.Contains(body, "编号 103") {
		t.Fatal("wrong 100-message window")
	}
	m.respond(`{"points":[{"category":"answer","text":"报名编号 103","sources":[20]}]}`)
	answer := b.do("AskGroup", operation(with(sb, obj{"question": "报名编号？"})))
	check(t, answer["source_count"], 20)
	check(t, answer["partial"], true)
	body = m.received().body
	if strings.Contains(body, "编号 083") || !strings.Contains(body, "编号 084") || !strings.Contains(body, "编号 103") {
		t.Fatal("wrong 20-message window")
	}
	check(t, len(items(b.do("ListAIHistory", sb), "records")), 2)
	m.configure(obj{"context_bytes": 4096})
	m.respond(`{"points":[{"category":"confirmed","text":"报名编号","sources":[1]}]}`)
	short := b.do("SummarizeGroup", operation(sb))
	if short["source_count"].(float64) >= 100 || len(m.received().body) > 4096 {
		t.Fatal("serialized context budget ignored")
	}
}

func TestAICardIsVerifiedAtReadAndRefresh(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	_, sa, sb := allowCompletion(t, a, b)
	at := p.Now() + 2*60*minute
	card := a.do("CreateActivity", operation(with(sa, obj{"appointment": with(appointment(at, "周末球赛"), obj{"location": "东门"})})))
	id, mid := card["schedule_id"], card["card_message_id"]
	b.do("JoinActivity", operation(with(sb, obj{"activity_id": id, "expected_version": 1, "preferences": obj{"note": "秘密口令"}})))
	b.viewed(sb, obj{"message_id": mid})
	a.send(with(sa, obj{"reply_to": mid}), "要不换南门？")
	m.respond(`{"points":[{"category":"changed","text":"要不换南门？","sources":[1]}]}`)
	summary := b.do("SummarizeGroup", operation(sb))
	noAIInput(t, m.received(), "秘密口令", "东门", id.(string))
	check(t, summary["source_count"], 1)
	pts := items(summary, "points")
	check(t, len(pts), 2)
	check(t, pts[1].(obj)["category"], "pending")
	if !strings.Contains(pts[0].(obj)["text"].(string), "东门") {
		t.Fatal("missing confirmed location")
	}
	a.do("UpdateActivity", operation(with(sa, obj{"activity_id": id, "expected_version": 1, "appointment": with(appointment(at+minute, "周末球赛"), obj{"location": "北门"})})))
	previous := one(t, b.do("ListAIHistory", sb), "records")
	check(t, previous["answer"], summary["answer"])
	check(t, items(previous, "sources")[1].(obj)["changed"], true)
	check(t, len(m.calls), 0)
	m.respond(`{"points":[]}`)
	answer := b.do("AskGroup", operation(with(sb, obj{"question": "周末球赛在哪里？"})))
	if !strings.Contains(answer["answer"].(string), "北门") {
		t.Fatal("latest activity not used")
	}
	noAIInput(t, m.received(), "秘密口令", "北门")
	b.do("DeleteForMe", operation(with(sb, obj{"message_id": mid})))
	check(t, len(items(b.do("ListAIHistory", sb), "records")), 0)
}

func TestAIInFlightScopeChanges(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	g, sa, sb := allowCompletion(t, a, b)
	for i, op := range []string{"SummarizeGroup", "TranslateMessage", "AskGroup"} {
		msg := a.send(sa, "报名周五截止")
		q := operation(sb)
		if op == "TranslateMessage" {
			q["message_id"] = msg["message_id"]
		}
		if op == "AskGroup" {
			q["question"] = "报名何时截止"
		}
		hold := make(chan struct{})
		m.replies <- modelReply{body: textReply(`{"text":"Deadline on Friday"}`), block: hold}
		done := make(chan answer, 1)
		go func() { done <- b.request(op, q) }()
		m.received()
		switch i {
		case 0:
			a.do("Recall", operation(with(sa, obj{"message_id": msg["message_id"]})))
		case 1:
			a.do("SetGroupAI", operation(with(sa, obj{"enabled": false, "expected_version": 1})))
			a.do("SetGroupAI", operation(with(sa, obj{"enabled": true, "expected_version": 2})))
		case 2:
			g.act(b, "leave", b)
		}
		select {
		case reply := <-done:
			check(t, reply.code, "AI_CONTEXT_STALE")
		case <-time.After(3 * time.Second):
			t.Fatal("inference survived lost authorization")
		}
		close(hold)
	}
	sb = g.join(b)
	check(t, len(items(b.do("ListAIHistory", sb), "records")), 0)
	var n int64
	if err := m.app.DB["assistant"].Model(&assistant.AIResult{}).Count(&n).Error; err != nil || n != 0 {
		t.Fatal("discarded reply was persisted")
	}
}

func TestAIHistoryAcrossRestart(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	_, sa, sb := allowCompletion(t, a, b)
	msg := a.send(sa, "报名周五截止")
	m.respond(`{"points":[{"category":"confirmed","text":"报名周五截止","sources":[1]}]}`)
	summaryRequest := operation(sb)
	summary := b.do("SummarizeGroup", summaryRequest)
	m.received()
	m.respond(`{"points":[{"category":"answer","text":"报名周五截止","sources":[1]}]}`)
	q := operation(with(sb, obj{"question": "报名何时截止？"}))
	answer := b.do("AskGroup", q)
	m.received()
	m.respond(`{"text":"Registration closes on Friday."}`)
	target := with(sb, obj{"message_id": msg["message_id"]})
	translationRequest := operation(target)
	translation := b.do("TranslateMessage", translationRequest)
	m.received()
	thread := b.do("StartAssistantThread", nil)["thread_id"].(string)
	setAI(b, true)
	m.chat(b, "food", "我平时不吃辣")
	m.respond("可以试试清汤面")
	turn := b.do("AskAssistant", ask(thread, "今晚吃什么？"))
	if !strings.Contains(m.received().body, "不吃辣") {
		t.Fatal("missing dietary preference")
	}
	m.configure(obj{"enabled": false})
	m.restart(t)
	pc := b.desktop()
	want := map[any]any{summary["record_id"]: summary["answer"], answer["record_id"]: answer["answer"], translation["record_id"]: translation["answer"]}
	for _, row := range items(pc.do("ListAIHistory", sb), "records") {
		r := row.(obj)
		check(t, r["answer"], want[r["record_id"]])
		delete(want, r["record_id"])
	}
	check(t, len(want), 0)
	check(t, pc.do("AskGroup", q)["record_id"], answer["record_id"])
	check(t, one(t, pc.do("ListAIHistory", target), "records")["record_id"], translation["record_id"])
	check(t, one(t, pc.do("GetAssistantHistory", obj{"thread_id": thread}), "turns")["answer"], turn["answer"])
	exact := with(sb, obj{"operation_id": q["operation_id"]})
	check(t, one(t, pc.do("ListAIHistory", exact), "records")["record_id"], answer["record_id"])
	for _, other := range []obj{summaryRequest, translationRequest} {
		query := with(sb, obj{"operation_id": other["operation_id"]})
		check(t, len(items(pc.do("ListAIHistory", query), "records")), 0)
	}
	pc.expect("INVALID_ARGUMENT", "ListAIHistory", with(exact, obj{"limit": 1}))
	pc.expect("INVALID_ARGUMENT", "ListAIHistory", with(exact, target))
	pc.expect("INVALID_ARGUMENT", "GetTurnMemories", obj{"thread_id": thread, "operation_id": turn["operation_id"]})
	check(t, pc.do("GetPersonalAI", nil)["enabled"], true)
	check(t, personalCount(t, m, pc), 1)
	check(t, len(m.calls), 0)
	m.configure(nil)
	if !strings.Contains(m.chat(pc, "after-restart", "今晚吃什么？").body, "不吃辣") {
		t.Fatal("missing dietary preference after restart")
	}
}
