package tests

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant"
	configcenter "qingbook/internal/services/config-center"
	configcenterpb "qingbook/internal/services/config-center/proto"
)

type modelReply struct {
	status int
	body   any
	block  <-chan struct{}
}
type modelCall struct {
	body    string
	payload obj
	auth    string
}
type modelFixture struct {
	*fixture
	server             *httptest.Server
	calls              chan modelCall
	replies            chan modelReply
	admin, reader, key string
	version            int
}

func model(t *testing.T) *modelFixture {
	t.Helper()
	m := &modelFixture{admin: p.Random(32), reader: p.Random(32), key: p.ID("test-model"), calls: make(chan modelCall, 32), replies: make(chan modelReply, 32)}
	m.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		var body obj
		if err != nil || json.Unmarshal(raw, &body) != nil || r.Method != "POST" || r.URL.Path != "/v1/chat/completions" {
			t.Error("invalid provider request")
			w.WriteHeader(400)
			return
		}
		m.calls <- modelCall{string(raw), body, r.Header.Get("Authorization")}
		var reply modelReply
		select {
		case reply = <-m.replies:
		case <-r.Context().Done():
			return
		case <-time.After(2 * time.Second):
			t.Error("unexpected provider call")
			return
		}
		if reply.block != nil {
			select {
			case <-reply.block:
			case <-r.Context().Done():
				return
			case <-time.After(8 * time.Second):
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		if reply.status == 307 {
			w.Header().Set("Location", "/redirected")
		}
		if reply.status != 0 {
			w.WriteHeader(reply.status)
		}
		_ = json.NewEncoder(w).Encode(reply.body)
	}))
	t.Cleanup(m.server.Close)
	m.fixture = start(t, false, func(c *app.Config) {
		c.ConfigMasterKey = base64.StdEncoding.EncodeToString([]byte(p.Random(16)))
		c.ConfigAdminToken = m.admin
		c.ConfigReadToken = m.reader
		c.AllowModelLoopback = true
	})
	return m
}

func (m *modelFixture) configure(extra obj) {
	m.t.Helper()
	settings := with(obj{"enabled": true, "model": "test-chat", "endpoint": m.server.URL + "/v1/chat/completions"}, extra)
	input := obj{"settings": settings, "expected_version": m.version}
	if settings["enabled"] == true {
		input["api_key"] = m.key
	}
	response := management(m.t, "PUT", m.app.AdminURL+"/admin/v1/ai", m.admin, input, 200)
	m.version++
	check(m.t, response["version"], m.version)
	check(m.t, response["enabled"], settings["enabled"])
	data, _ := json.Marshal(response)
	if bytes.Contains(data, []byte(m.key)) {
		m.t.Fatal("configuration revealed the API key")
	}
}

func textReply(text string) obj {
	return obj{"choices": []obj{{"message": obj{"role": "assistant", "content": text}, "finish_reason": "stop"}}}
}
func toolReply(name string, args obj) obj {
	data, _ := json.Marshal(args)
	call := obj{"id": p.ID("call"), "type": "function", "function": obj{"name": name, "arguments": string(data)}}
	return obj{"choices": []obj{{"message": obj{"role": "assistant", "content": nil, "tool_calls": []obj{call}}, "finish_reason": "tool_calls"}}}
}
func (m *modelFixture) respond(text string) { m.replies <- modelReply{body: textReply(text)} }
func (m *modelFixture) tool(name string, args obj) {
	m.replies <- modelReply{body: toolReply(name, args)}
}
func (m *modelFixture) received() modelCall {
	m.t.Helper()
	select {
	case c := <-m.calls:
		if c.auth != "Bearer "+m.key {
			m.t.Fatal("wrong model credential")
		}
		return c
	case <-time.After(4 * time.Second):
		m.t.Fatal("missing provider request")
	}
	return modelCall{}
}

func ask(thread, text string) obj {
	return operation(obj{"thread_id": thread, "text": text, "time_zone": "Asia/Shanghai"})
}

func TestAssistantConfigCenterAndFailureIsolation(t *testing.T) {
	m := model(t)
	a := m.register()
	g := a.create()
	args := ask("thread", "仅在测试时使用的提示语")
	a.expect("AI_DISABLED", "AskAssistant", args)
	for _, op := range []string{"ReadModelConfig", "CreateConfirmedSchedule", "CheckSession", "CheckNotices", "GreetingEvidence", "CheckAvailability", "GetGroupContext", "ListFriendIDs", "PublishActivityCard"} {
		a.expect("INVALID_ARGUMENT", op, nil)
	}
	url := m.app.AdminURL + "/admin/v1/ai"
	management(t, "GET", m.url+"/admin/v1/ai", m.admin, nil, 404)
	management(t, "GET", url, a.token, nil, 401)
	management(t, "GET", url, m.reader, nil, 401)
	check(t, management(t, "GET", url, m.admin, nil, 200)["enabled"], false)
	for _, settings := range []obj{{"endpoint": "http://example.invalid/chat"}, {"endpoint": "https://169.254.169.254/data"}, {"endpoint": "https://host.invalid/chat?token=xxx"}, {"provider": "other"}, {"group_messages": 101}, {"timeout_ms": -1}} {
		input := obj{"settings": with(obj{"enabled": true, "endpoint": m.server.URL + "/v1/chat/completions", "model": "chat"}, settings), "expected_version": 0, "api_key": m.key}
		management(t, "PUT", url, m.admin, input, 400)
	}
	m.configure(nil)
	result := management(t, "GET", url, m.admin, nil, 200)
	raw, _ := json.Marshal(result)
	if bytes.Contains(raw, []byte(m.key)) {
		t.Fatal("management API leaked key")
	}
	check(t, result["has_api_key"], true)
	management(t, "PUT", url, m.admin, obj{"expected_version": 1}, 400)
	management(t, "PUT", url, m.admin, obj{"expected_version": 1, "settings": obj{"timeout_ms": 400}}, 400)
	var config configcenter.ModelConfig
	if err := m.app.DB["config-center"].Take(&config).Error; err != nil {
		t.Fatal(err)
	}
	if len(config.Sealed) == 0 || bytes.Contains(config.Sealed, []byte(m.key)) {
		t.Fatal("model credential not sealed")
	}
	_, err := m.app.RPC.ConfigCenter.ReadModelConfig(context.Background(), &configcenterpb.ModelAccess{Token: m.admin})
	check(t, p.Code(err), "FORBIDDEN")
	management(t, "PUT", url, m.admin, obj{"expected_version": 0, "settings": obj{"enabled": false}}, 409)
	management(t, "PUT", url, m.admin, obj{"expected_version": 1, "settings": obj{"enabled": true, "model": "other", "endpoint": m.server.URL + "/another"}}, 400)
	m.respond("第一版回答")
	check(t, a.do("AskAssistant", args)["answer"], "第一版回答")
	check(t, m.received().payload["model"], "test-chat")
	m.key = p.ID("rotated")
	m.configure(obj{"model": "second", "timeout_ms": 350})
	m.respond("第二版回答")
	a.do("AskAssistant", ask("thread", "下一句"))
	check(t, m.received().payload["model"], "second")
	for _, reply := range []modelReply{
		{status: 429, body: obj{"error": m.key}},
		{status: 503, body: obj{"error": "正文"}},
		{status: 307},
		{body: obj{"choices": []any{}}},
		{body: textReply(m.key)},
	} {
		m.replies <- reply
		a.expect("MODEL_UNAVAILABLE", "AskAssistant", ask("thread", "失败不能写入历史"))
		m.received()
	}
	hold := make(chan struct{})
	thread := a.do("StartAssistantThread", nil)["thread_id"].(string)
	first := ask(thread, "超时请求")
	m.replies <- modelReply{body: textReply("超时回复"), block: hold}
	a.expect("DEADLINE_EXCEEDED", "AskAssistant", first)
	close(hold)
	m.received()
	check(t, one(t, a.do("ListAssistantThreads", nil), "threads")["thread_id"], "thread")
	m.respond("同编号重试成功")
	check(t, a.do("AskAssistant", first)["answer"], "同编号重试成功")
	m.received()
	check(t, a.do("AskAssistant", first)["answer"], "同编号重试成功")
	check(t, one(t, a.do("GetAssistantHistory", obj{"thread_id": thread}), "turns")["operation_id"], first["operation_id"])
	check(t, len(m.calls), 0)
	check(t, len(items(a.do("GetAssistantHistory", obj{"thread_id": "thread"}), "turns")), 2)
	m.configure(obj{"enabled": false})
	a.expect("AI_DISABLED", "AskAssistant", ask("thread", "已停用"))
	a.send(g.scope(a), "普通消息仍然可用")
	a.do("CreateSchedule", operation(obj{"appointment": appointment(p.Now()+minute*60, "手动创建")}))
	resp, err := client.Get(m.app.AdminURL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	metrics, _ := io.ReadAll(resp.Body)
	for _, needle := range []string{m.key, m.admin, m.reader, args["text"].(string), "第一版回答", a.uid} {
		if bytes.Contains(metrics, []byte(needle)) {
			t.Fatal("sensitive label or metric")
		}
	}
}

func TestAssistantMemoryIsolationAndRetention(t *testing.T) {
	m := model(t)
	m.configure(obj{"recent_turns": 2, "memory_limit": 2})
	a, b := m.register(), m.register()
	pc := a.desktop()
	save := operation(obj{"text": "喜欢喝乌龙茶"})
	mem := a.do("SaveMemory", save)
	check(t, pc.do("SaveMemory", save)["memory_id"], mem["memory_id"])
	check(t, a.do("SaveMemory", operation(save))["memory_id"], mem["memory_id"])
	a.do("SaveMemory", operation(obj{"text": "无关记录轮滑"}))
	b.do("SaveMemory", operation(obj{"text": "别人的乌龙茶", "pinned": true}))
	check(t, len(items(pc.do("ListMemories", nil), "memories")), 2)
	question := with(ask("personal", "推荐乌龙茶"), obj{"use_memory": true})
	m.respond("记忆关联回答")
	first := a.do("AskAssistant", question)
	check(t, pc.do("AskAssistant", question)["answer"], first["answer"])
	a.expect("IDEMPOTENCY_CONFLICT", "AskAssistant", with(question, obj{"text": "另一问题"}))
	body := m.received().body
	if !strings.Contains(body, "喜欢喝乌龙茶") || strings.Contains(body, "别人的") || strings.Contains(body, "轮滑") {
		t.Fatal("incorrect memory scope or ranking")
	}
	m.respond("继续回答")
	pc.do("AskAssistant", with(ask("personal", "再推荐一种"), obj{"use_memory": true}))
	if !strings.Contains(m.received().body, "记忆关联回答") {
		t.Fatal("context not shared across devices")
	}
	for _, tc := range []struct {
		d device
		q obj
	}{{a, ask("different", "独立线程")}, {b, ask("personal", "账号隔离")}, {a, ask("personal", "未授权记忆")}} {
		m.respond("独立回答")
		tc.d.do("AskAssistant", tc.q)
		call := m.received().body
		if strings.Contains(call, "记忆关联回答") || strings.Contains(call, "喜欢喝") {
			t.Fatal("memory leaked across a boundary")
		}
	}
	del := operation(obj{"memory_id": mem["memory_id"], "expected_version": 1})
	b.expect("VERSION_CONFLICT", "DeleteMemory", del)
	edit := operation(with(del, obj{"text": "爱喝茶", "pinned": true}))
	check(t, a.do("SaveMemory", edit)["version"], 2)
	a.expect("VERSION_CONFLICT", "DeleteMemory", del)
	pc.do("DeleteMemory", operation(with(del, obj{"expected_version": 2})))
	m.respond("不再使用")
	a.do("AskAssistant", with(ask("personal", "再问乌龙茶"), obj{"use_memory": true}))
	if out := m.received().body; strings.Contains(out, "喜欢喝") || strings.Contains(out, "记忆关联回答") || strings.Contains(out, "继续回答") {
		t.Fatal("deleted memory resurfaced")
	}
	thread := obj{"thread_id": "personal"}
	history := pc.do("GetAssistantHistory", with(thread, obj{"limit": 2}))
	check(t, len(items(history, "turns")), 2)
	check(t, len(items(a.do("GetAssistantHistory", with(thread, obj{"cursor": history["next"]})), "turns")), 2)
	check(t, len(items(a.do("ListAssistantThreads", nil), "threads")), 2)
	a.do("ClearAssistantHistory", operation(thread))
	check(t, len(items(pc.do("GetAssistantHistory", thread), "turns")), 0)
	check(t, len(items(b.do("GetAssistantHistory", thread), "turns")), 1)
	check(t, len(items(a.do("ListMemories", nil), "memories")), 1)
	if err := m.app.DB["assistant"].Model(&assistant.Turn{}).Where(p.Fields{"uid": a.uid}).Updates(p.Fields{"created_at": 1, "expires_at": 2}).Error; err != nil {
		t.Fatal(err)
	}
	check(t, len(items(a.do("ListAssistantThreads", nil), "threads")), 1)
	if err := m.app.Assistant.Cleanup(context.Background()); err != nil {
		t.Fatal(err)
	}
	var n int64
	if err := m.app.DB["assistant"].Model(&assistant.Turn{}).Where(p.Fields{"uid": a.uid}).Count(&n).Error; err != nil {
		t.Fatal(err)
	}
	check(t, n, 1)
	check(t, one(t, pc.do("GetAssistantHistory", obj{"thread_id": "different"}), "turns")["question"], "独立线程")
}

func TestAssistantStorageAndPolicyWithoutModel(t *testing.T) {
	f := start(t, false)
	a, b := f.register(), f.register()
	memory := a.do("SaveMemory", operation(obj{"text": "长期偏好", "pinned": true}))
	check(t, one(t, a.desktop().do("ListMemories", nil), "memories")["memory_id"], memory["memory_id"])
	check(t, len(items(b.do("ListMemories", nil), "memories")), 0)
	a.do("DeleteMemory", operation(obj{"memory_id": memory["memory_id"], "expected_version": 1}))
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	check(t, a.do("GetGroupAI", sa)["can_manage"], true)
	check(t, b.do("GetGroupAI", sb)["can_manage"], false)
	b.expect("FORBIDDEN", "SetGroupAI", operation(with(sb, obj{"enabled": true})))
	b.expect("FORBIDDEN", "SetMyGroupAI", operation(with(sb, obj{"enabled": true})))
	policy := a.do("SetGroupAI", operation(with(sa, obj{"enabled": true})))
	check(t, policy["group_version"], 1)
	b.expect("VERSION_CONFLICT", "SetMyGroupAI", operation(with(sb, obj{"enabled": true})))
	b.do("SetMyGroupAI", operation(with(sb, obj{"enabled": true, "group_version": 1})))
	check(t, g.state(b)["ai"].(obj)["personal_enabled"], true)
	b.expect("FORBIDDEN", "SetMyGroupAI", operation(with(sb, obj{"enabled": false, "expected_version": 1})))
	g.act(a, "promote", b)
	check(t, b.do("GetGroupAI", sb)["can_manage"], true)
	b.do("SetGroupAI", operation(with(sb, obj{"enabled": false, "expected_version": 1})))
	check(t, a.do("GetGroupAI", sa)["group_enabled"], false)
	b.do("SetGroupAI", operation(with(sb, obj{"enabled": true, "expected_version": 2})))
	check(t, b.do("GetGroupAI", sb)["personal_enabled"], true)
	c := f.register()
	sc := g.join(c)
	check(t, c.do("GetGroupAI", sc)["group_enabled"], true)
	c.expect("FORBIDDEN", "SetGroupAI", operation(with(sc, obj{"enabled": false, "expected_version": 3})))
	g.act(b, "leave", b)
	sb2 := g.join(b)
	check(t, b.do("GetGroupAI", sb2)["personal_enabled"], true)
	check(t, b.do("GetGroupAI", sb2)["can_manage"], false)
	b.expect("EPOCH_STALE", "GetGroupAI", sb)
}
