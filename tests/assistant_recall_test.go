package tests

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant/memory"
)

type recallIndex func(context.Context, string, int64, string) (map[string]float64, error)

func (index recallIndex) Query(ctx context.Context, uid string, epoch int64, q string) (map[string]float64, error) {
	return index(ctx, uid, epoch, q)
}

func TestPersonalAIOneTurnRefusal(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	setAI(a, true)
	m.chat(a, "source", "我不吃香菜")
	m.chat(a, "diet", "我刚才点了三份馄饨")
	var reads atomic.Int32
	m.app.Assistant.Vectors = recallIndex(func(context.Context, string, int64, string) (map[string]float64, error) {
		reads.Add(1)
		return nil, nil
	})
	for _, q := range []string{
		"请别代入我平时吃的东西，给我建议一份菜单。",
		"我的饮食信息不参与这次推荐，晚餐怎么选？",
		"我的作息是私事，这里不用它。请把晚上九点改成二十四小时制。",
	} {
		withoutPersonal(t, m.chat(a, "diet", q), "不吃香菜", "三份馄饨")
	}
	check(t, reads.Load(), 0)
	check(t, len(m.jobs(a.uid, memory.Learn)), 0)
	check(t, personalCount(t, m, a), 1)
	if !strings.Contains(m.chat(a, "later", "今晚吃什么？").body, "不吃香菜") {
		t.Fatal("one-turn refusal changed the account preference")
	}
	check(t, reads.Load(), 1)
}

func TestPersonalAIIndexTrustAndFallback(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	setAI(a, true)
	setAI(b, true)
	m.chat(b, "private", "我不吃花生")
	var other memory.Fact
	if err := m.app.DB["assistant"].Where(p.Fields{"uid": b.uid}).Take(&other).Error; err != nil {
		t.Fatal(err)
	}
	var reads atomic.Int32
	m.app.Assistant.Vectors = recallIndex(func(ctx context.Context, uid string, epoch int64, text string) (map[string]float64, error) {
		if uid != a.uid || epoch != 1 || text != "今晚吃什么？" {
			t.Error("disclosed an unrelated or unapproved query")
		}
		deadline, limited := ctx.Deadline()
		if !limited || time.Until(deadline) > 250*time.Millisecond {
			t.Error("unbounded online vector search")
		}
		switch reads.Add(1) {
		case 1:
			return map[string]float64{other.ID: 1}, nil
		case 2:
			<-ctx.Done()
			return nil, ctx.Err()
		default:
			return nil, p.Unavailable
		}
	})
	m.chat(a, "empty", "今晚吃什么？")
	check(t, reads.Load(), 0)
	m.chat(a, "source", "我不吃香菜")
	for _, q := range []string{
		"帮小王推荐一份晚餐", "翻译：今晚吃什么？", "这次别参考我的偏好，今晚吃什么？",
		"不要查询我平时的口味，给我推荐晚餐", "跳过我的饮食记录，今晚吃什么？", "不必参考我吃饭的习惯，推荐一道菜",
	} {
		withoutPersonal(t, m.chat(a, "source", q), "不吃香菜", "不吃花生")
	}
	check(t, reads.Load(), 0)
	for _, thread := range []string{"bad", "slow", "down"} {
		got := m.chat(a, thread, "今晚吃什么？")
		if !strings.Contains(got.body, "不吃香菜") {
			t.Fatal("lost locally verified restriction", thread)
		}
		withoutPersonal(t, got, "不吃花生", other.ID, b.uid)
	}
	check(t, reads.Load(), 3)
	m.configure(obj{"memory_limit": 0})
	withoutPersonal(t, m.chat(a, "bad", "今晚吃什么？"), "不吃香菜")
	m.chat(a, "disabled", "我平时不吃辣")
	m.chat(a, "disabled", brewingStatement)
	check(t, len(m.jobs(a.uid, memory.Learn)), 0)
	check(t, personalCount(t, m, a), 1)
	a.do("AskAssistant", ask("ctl", "忘掉所有记忆"))
	check(t, personalCount(t, m, a), 0)
	check(t, reads.Load(), 3)
}

func TestPersonalAIFollowUpCannotJumpOverRestrictedTurn(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	setAI(a, true)
	m.chat(a, "source", "我不吃香菜")
	for _, thread := range []string{"other-permission", "unclassified"} {
		m.respond("推荐一碗清汤面")
		a.do("AskAssistant", ask(thread, "今天晚饭吃什么？"))
		if !strings.Contains(m.received().body, "不吃香菜") {
			t.Fatal("missing personalized reply")
		}
		if thread == "other-permission" {
			m.respond("最近日历")
			a.do("AskAssistant", with(ask(thread, "查日程"), obj{"allow_calendar_read": true}))
			m.received()
		} else {
			m.chat(a, thread, brewingStatement)
		}
		withoutPersonal(t, m.chat(a, thread, "请展开"), "不吃香菜", "推荐一碗清汤面", "最近日历", brewingStatement)
	}
}

func TestPersonalAIFailedAttemptCannotOverwriteNewerPreference(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	setAI(a, true)
	earlier := ask("old", "我喝美式不加糖")
	m.replies <- modelReply{status: 503}
	a.expect("MODEL_UNAVAILABLE", "AskAssistant", earlier)
	m.received()
	m.chat(a, "current", "我以后美式改加半糖")
	m.respond("旧的重试回复")
	a.do("AskAssistant", earlier)
	m.received()
	got := m.chat(a, "old", "我平时喝美式咖啡加多少糖？")
	withoutPersonal(t, got, "不加糖", "旧的重试回复")
	if !strings.Contains(got.body, "半糖") {
		t.Fatal("late retry replaced a newer correction")
	}
}

func TestPersonalAISuspendedAttemptCannotLearnOnRetry(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	setAI(a, true)
	m.chat(a, "old", "我喝美式不加糖")
	m.configure(obj{"memory_limit": 0})
	asks := []obj{ask("food", "我不吃辣"), ask("drink", "我以后美式改加半糖"), ask("new", brewingStatement)}
	for _, q := range asks {
		m.replies <- modelReply{status: 503}
		a.expect("MODEL_UNAVAILABLE", "AskAssistant", q)
		m.received()
	}
	// Negative side of the correction still applies while learning is off.
	check(t, personalCount(t, m, a), 0)
	m.configure(nil)
	for _, q := range asks {
		m.respond("重试成功")
		a.do("AskAssistant", q)
		m.received()
	}
	check(t, personalCount(t, m, a), 0)
	check(t, len(m.jobs(a.uid, memory.Learn)), 0)
}
