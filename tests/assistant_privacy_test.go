package tests

import (
	"strings"
	"testing"
)

func TestPersonalAIErasedRequestDoesNotRunAgain(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	setAI(a, true)
	pc := a.desktop()
	q := ask("prefs", "我平时不吃辣")
	m.respond("知道了")
	a.do("AskAssistant", q)
	m.received()
	pc.do("ClearAssistantHistory", operation(obj{"thread_id": "prefs"}))
	check(t, personalCount(t, m, a), 0)
	// Retrying from an offline device must never recreate the deleted turn.
	m.respond("不应到达")
	a.expect("NOT_FOUND", "AskAssistant", q)
	a.expect("NOT_FOUND", "AskAssistant", with(q, obj{"thread_id": "another"}))
	check(t, len(m.calls), 0)
	check(t, personalCount(t, m, a), 0)
}

func TestPersonalAICorrectionDuringModelOutage(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	setAI(a, true)
	q := ask("preferences", "我喝美式不加糖")
	m.respond("好的")
	reply := a.do("AskAssistant", q)
	m.received()
	m.configure(obj{"enabled": false})
	correction := ask("replace", "我以后美式改加半糖")
	a.expect("AI_DISABLED", "AskAssistant", correction)
	check(t, personalCount(t, m, a), 0)
	check(t, a.do("AskAssistant", q)["answer"], reply["answer"])
	check(t, len(m.calls), 0)
	m.configure(nil)
	m.respond("已更正")
	a.do("AskAssistant", correction)
	withoutPersonal(t, m.received(), "不加糖")
	after := m.chat(a, "fresh", "我平时喝美式咖啡加多少糖？")
	if !strings.Contains(after.body, "半糖") || strings.Contains(after.body, "不加糖") {
		t.Fatal("did not apply correction after model recovery")
	}
}

func TestPersonalAIReanswerNeverLaundersEvidence(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	setAI(a, true)
	q := ask("diet", "我平时不吃辣")
	m.respond("好的")
	a.do("AskAssistant", q)
	m.received()
	m.respond("口味已了解")
	a.do("AskAssistant", with(ask("diet", q["text"].(string)), obj{"reanswer_of": q["operation_id"]}))
	m.received()
	a.do("AskAssistant", ask("control", "忘掉我的口味"))
	check(t, personalCount(t, m, a), 0)
	withoutPersonal(t, m.chat(a, "diet", "今晚吃什么？"), "不吃辣", "口味已了解")
}

func TestPersonalAIForgetDoesNotReplayUnclassifiedInput(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	setAI(a, true)
	m.chat(a, "diet", "我不吃香菜，今晚吃什么？")
	for _, q := range []string{"这次别参考我的偏好，今晚吃什么？", "不必查我之前的习惯，晚饭吃什么？", "请隐藏我的口味，挑一份外卖"} {
		withoutPersonal(t, m.chat(a, "diet", q), "不吃香菜")
	}
	m.chat(a, "evidence", "我不吃香菜")
	a.do("AskAssistant", ask("control", "忘掉我的口味"))
	check(t, personalCount(t, m, a), 0)
	withoutPersonal(t, m.chat(a, "diet", "今晚吃什么？"), "不吃香菜")
	check(t, len(items(a.do("GetAssistantHistory", obj{"thread_id": "diet"}), "turns")), 5)
}
