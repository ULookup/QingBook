package tests

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant"
	"qingbook/internal/services/assistant/memory"
	configcenterpb "qingbook/internal/services/config-center/proto"
)

const brewingStatement = "我通常在家用手冲壶做咖啡"
const brewingFact = `{"facts":[{"topic":"drink","key":"drink.coffee.brew","value":"手冲壶","condition":"在家","evidence":"我通常在家用手冲壶做咖啡","stable":true}]}`

func (m *modelFixture) jobs(uid, kind string) []memory.Job {
	m.t.Helper()
	var jobs []memory.Job
	if err := m.app.DB["assistant"].Where(p.Fields{"uid": uid, "kind": kind}).Find(&jobs).Error; err != nil {
		m.t.Fatal(err)
	}
	return jobs
}

func (m *modelFixture) learn() {
	m.t.Helper()
	if err := m.app.Assistant.LearnOnce(m.t.Context()); err != nil {
		m.t.Fatal(err)
	}
}

func TestPersonalAIBackgroundLearning(t *testing.T) {
	m := model(t)
	m.configure(obj{"model": "deepseek-flash"})
	a := m.register()
	setAI(a, true)
	m.chat(a, "home", "我的窗台放了三盆花")
	q := ask("home", brewingStatement)
	m.respond("这是只在回答里的信息，不应送去提取")
	a.do("AskAssistant", q)
	m.received()
	a.do("AskAssistant", q) // ordinary replay adds no evidence
	check(t, personalCount(t, m, a), 0)
	pending := m.jobs(a.uid, memory.Learn)
	check(t, len(pending), 1)
	raw, _ := json.Marshal(pending)
	for _, s := range []string{brewingStatement, a.token, a.sid, a.refresh} {
		if s != "" && strings.Contains(string(raw), s) {
			t.Fatal("learning queue persisted private text or a login identifier")
		}
	}
	m.respond(brewingFact)
	m.learn()
	input := m.received()
	withoutPersonal(t, input, "不应送去提取", "窗台放了三盆花", a.uid, a.sid, a.token)
	messages := items(input.payload, "messages")
	check(t, len(messages), 2)
	check(t, messages[1].(obj)["content"], `{"text":"我通常在家用手冲壶做咖啡"}`)
	check(t, input.payload["thinking"].(obj)["type"], "disabled")
	check(t, input.payload["max_tokens"], 512)
	if _, ok := input.payload["tools"]; ok {
		t.Fatal("learning must not expose any tools")
	}
	check(t, len(m.jobs(a.uid, memory.Learn)), 0)
	check(t, len(m.jobs(a.uid, memory.Index)), 1)
	check(t, personalCount(t, m, a), 1)
	var persisted assistant.Turn
	if err := m.app.DB["assistant"].Preload("Sources").Where(p.Fields{"uid": a.uid, "operation_id": q["operation_id"]}).Take(&persisted).Error; err != nil {
		t.Fatal(err)
	}
	if persisted.MemoryRevision != 1 || persisted.Sources == nil || len(persisted.Sources.Links) != 1 {
		t.Fatal("classified turn has no revocable provenance")
	}
	body := m.chat(a, "other", "我平时在家用什么冲咖啡？").body
	if !strings.Contains(body, "手冲壶") {
		t.Fatal("a validated personal fact was not recalled")
	}
	a.do("ClearAssistantHistory", operation(obj{"thread_id": "home"}))
	check(t, personalCount(t, m, a), 0)
	withoutPersonal(t, m.chat(a, "other", "我平时在家用什么冲咖啡？"), "手冲壶")
}

func TestPersonalAIBackgroundRechecks(t *testing.T) {
	for _, change := range []string{"disable", "forget", "clear", "logout", "config"} {
		t.Run(change, func(t *testing.T) {
			m := model(t)
			m.configure(nil)
			a := m.register()
			pc := a.desktop()
			setAI(a, true)
			m.chat(a, "t", brewingStatement)
			wait := make(chan struct{})
			m.replies <- modelReply{body: textReply(brewingFact), block: wait}
			result := make(chan error, 1)
			go func() { result <- m.app.Assistant.LearnOnce(t.Context()) }()
			m.received()
			m.learn() // another worker cannot steal the lease
			switch change {
			case "disable":
				setAI(pc, false)
				setAI(pc, true)
			case "clear":
				pc.do("ClearAssistantHistory", operation(obj{"thread_id": "t"}))
			case "forget":
				pc.do("AskAssistant", ask("forget", "忘掉我喝咖啡的习惯"))
			case "logout":
				pc.do("RevokeSession", obj{"session_id": a.sid})
			case "config":
				m.configure(obj{"model": "replaced"})
			}
			close(wait)
			select {
			case err := <-result:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(4 * time.Second):
				t.Fatal("extraction did not observe invalidation")
			}
			check(t, len(m.jobs(a.uid, memory.Learn)), 0)
			check(t, personalCount(t, m, a), 0)
			check(t, len(m.calls), 0)
		})
	}
}

func TestPersonalAIRejectsUnverifiedLearning(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	setAI(a, true)
	for _, out := range []string{`{"facts":[]}`, `{"text":"guess"}`, strings.Replace(brewingFact, "手冲壶", "浓缩咖啡机", 1), strings.Replace(brewingFact, brewingStatement, "我通常在家用手冲壶", 1)} {
		m.chat(a, "source", brewingStatement)
		m.respond(out)
		m.learn()
		m.received()
		check(t, len(m.jobs(a.uid, memory.Learn)), 0)
		check(t, personalCount(t, m, a), 0)
	}
	m.chat(a, "source", brewingStatement)
	a.do("Logout", nil)
	m.learn()
	check(t, len(m.calls), 0)
	check(t, len(m.jobs(a.uid, memory.Learn)), 0)
}

func TestPersonalAIUnrelatedChangeAndIndependentEvidence(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	pc := a.desktop()
	setAI(a, true)
	for _, pair := range [][2]string{{"我不吃香菜", "我不吃香菜"}, {"今晚吃什么？", "我喝美式不加糖"}} {
		wait := make(chan struct{})
		m.replies <- modelReply{body: textReply("第一台设备的回答"), block: wait}
		done := make(chan answer, 1)
		go func() { done <- a.request("AskAssistant", ask("first", pair[0])) }()
		m.received()
		m.chat(pc, "second", pair[1])
		close(wait)
		check(t, (<-done).code, "OK")
		pc.do("ClearAssistantHistory", operation(obj{"thread_id": "second"}))
		check(t, personalCount(t, m, a), 1)
	}
	if !strings.Contains(m.chat(pc, "third", "今晚吃什么？").body, "不吃香菜") {
		t.Fatal("lost independent evidence")
	}
}

type failedVersionRead struct {
	configcenterpb.ConfigCenterClient
}

func (c failedVersionRead) ReadModelConfig(ctx context.Context, in *configcenterpb.ModelAccess, opts ...grpc.CallOption) (*configcenterpb.ModelConfig, error) {
	if in.VersionOnly {
		return nil, p.Unavailable
	}
	return c.ConfigCenterClient.ReadModelConfig(ctx, in, opts...)
}

func TestPersonalAITransientConfigurationLookup(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	setAI(a, true)
	m.chat(a, "source", brewingStatement)
	s := m.app.Assistant
	original := s.RPC.ConfigCenter
	s.RPC.ConfigCenter = failedVersionRead{original}
	err := s.LearnOnce(t.Context())
	s.RPC.ConfigCenter = original
	pending := m.jobs(a.uid, memory.Learn)
	if err == nil || len(pending) != 1 || pending[0].Lease != "" || pending[0].Due <= p.Now() || len(m.calls) != 0 {
		t.Fatal("temporary version lookup failure must stop inference and retry the job")
	}
	if err = m.app.DB["assistant"].Model(&pending[0]).Update("due_at", p.Now()-1).Error; err != nil {
		t.Fatal(err)
	}
	m.respond(brewingFact)
	m.learn()
	m.received()
	check(t, personalCount(t, m, a), 1)
}

func TestPersonalAITurnWithPartialEvidenceStaysPrivate(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	setAI(a, true)
	m.chat(a, "brew", brewingStatement+"。我不吃香菜")
	m.respond(brewingFact)
	m.learn()
	m.received()
	check(t, personalCount(t, m, a), 1)
	q := "我平时在家用什么冲咖啡？知道的话只说器具名称，不知道就说不清楚。"
	for i := 0; i < 2; i++ {
		got := m.chat(a, "brew", q)
		withoutPersonal(t, got, "不吃香菜")
		if !strings.Contains(got.body, "手冲壶") {
			t.Fatal("verified fact is missing")
		}
		if i == 0 {
			m.chat(a, "food", "我不吃香菜")
			a.do("AskAssistant", ask("control", "忘掉我不吃香菜的习惯"))
		}
	}
}

func TestPersonalAIOrphanEvidenceIsUnusable(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	setAI(a, true)
	m.chat(a, "a", "我不吃香菜")
	m.chat(a, "b", "我不吃香菜")
	for _, thread := range []string{"a", "b"} {
		// Simulate a partial restore without running the erasure handler.
		if err := m.app.DB["assistant"].Where(p.Fields{"uid": a.uid, "thread_id": thread}).Delete(&assistant.Turn{}).Error; err != nil {
			t.Fatal(err)
		}
		got := m.chat(a, "query", "今晚吃什么？")
		if strings.Contains(got.body, "不吃香菜") != (thread == "a") {
			t.Fatal("recall must be backed by a completed source")
		}
	}
}
