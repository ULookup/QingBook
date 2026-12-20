package tests

import (
	"strings"
	"testing"
)

func TestPersonalAIOutOfOrderRetryAfterLastSourceCleared(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	setAI(a, true)
	older := ask("early", "我喝美式不加糖")
	unrelated := ask("food", "我不吃香菜")
	for _, q := range []obj{older, unrelated} {
		m.replies <- modelReply{status: 503}
		a.expect("MODEL_UNAVAILABLE", "AskAssistant", q)
		m.received()
	}
	// A plain statement, without an explicit correction or forget command.
	m.chat(a, "newer", "我喝美式加半糖")
	m.chat(a, "repeat", "我喝美式加半糖")
	a.do("ClearAssistantHistory", operation(obj{"thread_id": "repeat"}))
	check(t, personalCount(t, m, a), 1)
	a.do("ClearAssistantHistory", operation(obj{"thread_id": "newer"}))
	check(t, personalCount(t, m, a), 0)

	m.respond("旧声明重试成功")
	a.do("AskAssistant", older)
	m.received()
	check(t, personalCount(t, m, a), 0)
	withoutPersonal(t, m.chat(a, "early", "我平时喝美式咖啡加多少糖？"), "不加糖", "半糖", "旧声明重试成功")

	m.respond("收到")
	a.do("AskAssistant", unrelated)
	m.received()
	check(t, personalCount(t, m, a), 1)
	m.chat(a, "fresh", "我喝美式不加糖")
	check(t, personalCount(t, m, a), 2)
	if !strings.Contains(m.chat(a, "query", "我平时喝美式咖啡加多少糖？").body, "不加糖") {
		t.Fatal("a new statement was blocked by the previous deletion")
	}
}
