package tests

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"gorm.io/gen/field"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant"
	configcenter "qingbook/internal/services/config-center"
)

func (m *modelFixture) restart(t *testing.T) {
	t.Helper()
	cfg := m.app.Config
	m.app.Close()
	m.app = nil
	next, err := app.Start(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	m.app, m.url = next, next.PublicURL
}

func TestAssistantRestartAfterCalendarCommit(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	a.do("SaveMemory", operation(obj{"text": "早晨习惯散步", "pinned": true}))
	m.respond("上次的讨论")
	q := ask("persist", "讨论活动")
	a.do("AskAssistant", q)
	m.received()
	at := time.Now().In(time.FixedZone("CST", 8*3600)).Add(24 * time.Hour).Truncate(time.Hour)
	m.tool("prepare_schedule", proposal(at))
	action := a.do("AskAssistant", ask("persist", "预览该活动"))["action"].(obj)
	m.received()
	cmd := decision(action)
	db := m.app.DB["assistant"]
	// Calendar has already committed when this final local update fails.
	restore := failUpdate(t, db, assistant.Action{}.TableName(), "action_status", func(v any) bool { return v == "confirmed" })
	a.expect("UNAVAILABLE", "ConfirmAssistantAction", cmd)
	id := one(t, a.do("ListSchedules", interval(at.UnixMilli())), "schedules")["schedule_id"]
	restore()
	if err := db.Model(&assistant.Action{}).Where(p.Fields{"action_id": action["action_id"]}).Update("claim_until", 1).Error; err != nil {
		t.Fatal(err)
	}
	m.restart(t)
	check(t, a.do("ConfirmAssistantAction", cmd)["action"].(obj)["result_id"], id)
	check(t, one(t, a.do("ListSchedules", interval(at.UnixMilli())), "schedules")["schedule_id"], id)
	check(t, a.do("AskAssistant", q)["answer"], "上次的讨论")
	m.respond("重启后的下一轮")
	a.do("AskAssistant", with(ask("persist", "继续讨论"), obj{"use_memory": true}))
	body := m.received().body
	for _, needle := range []string{"早晨习惯散步", "上次的讨论"} {
		if !strings.Contains(body, needle) {
			t.Fatal("context lost on restart")
		}
	}
	a.do("ClearAssistantHistory", operation(obj{"thread_id": "persist"}))
	check(t, a.do("ConfirmAssistantAction", cmd)["action"].(obj)["result_id"], id)
	check(t, len(items(a.do("GetAssistantHistory", obj{"thread_id": "persist"}), "turns")), 0)
	check(t, len(items(a.do("ListMemories", nil), "memories")), 1)
}

func TestAssistantUnfinishedClaimCleanup(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	db := m.app.DB["assistant"]
	draft := func() obj {
		at := time.Now().In(time.FixedZone("CST", 8*3600)).Add(24 * time.Hour).Truncate(time.Hour)
		m.tool("prepare_schedule", proposal(at))
		act := a.do("AskAssistant", ask("draft", "预览日程"))["action"].(obj)
		m.received()
		if err := db.Model(&assistant.Action{}).Where(p.Fields{"action_id": act["action_id"]}).
			Updates(p.Fields{"action_status": "confirming", "claim_until": p.Now() + 30000}).Error; err != nil {
			t.Fatal(err)
		}
		return decision(act)
	}
	cmd := draft()
	clear := operation(obj{"thread_id": "draft"})
	a.expect("AI_BUSY", "ClearAssistantHistory", clear)
	check(t, one(t, a.do("GetAssistantHistory", obj{"thread_id": "draft"}), "turns")["action"].(obj)["status"], "confirming")
	if err := db.Model(&assistant.Action{}).Where(p.Fields{"action_id": cmd["action_id"]}).Update("claim_until", 0).Error; err != nil {
		t.Fatal(err)
	}
	a.do("ClearAssistantHistory", clear)
	a.expect("NOT_FOUND", "ConfirmAssistantAction", cmd)
	cmd = draft()
	if err := db.Model(&assistant.Action{}).Where(p.Fields{"action_id": cmd["action_id"]}).Updates(p.Fields{"claim_until": 0, "expires_at": 1}).Error; err != nil {
		t.Fatal(err)
	}
	a.expect("ACTION_EXPIRED", "ConfirmAssistantAction", cmd)
	if err := m.app.Assistant.Cleanup(t.Context()); err != nil {
		t.Fatal(err)
	}
	var count int64
	if err := db.Model(&assistant.Action{}).Where(p.Ne("draft", nil)).Count(&count).Error; err != nil {
		t.Fatal(err)
	}
	check(t, count, 0)
}

func TestAssistantConfigRoundTripAndIntegrity(t *testing.T) {
	m := model(t)
	m.configure(obj{"recent_turns": 0, "memory_limit": 0, "tool_rounds": 0})
	a := m.register()
	url := m.app.AdminURL + "/admin/v1/ai"
	view := management(t, "GET", url, m.admin, nil, 200)
	current := view["settings"].(obj)
	for _, key := range []string{"recent_turns", "memory_limit", "tool_rounds"} {
		check(t, current[key], 0)
	}
	current["model"] = "updated-by-operator"
	update := obj{"expected_version": view["version"], "settings": current}
	check(t, management(t, "PUT", url, m.admin, update, 200)["has_api_key"], true)
	m.version++
	m.respond("不启用工具")
	a.do("AskAssistant", ask("test", "是否启用工具"))
	call := m.received()
	check(t, call.payload["model"], current["model"])
	if _, ok := call.payload["tools"]; ok {
		t.Fatal("tools reenabled on config round trip")
	}
	db := m.app.DB["config-center"]
	if err := db.Model(&configcenter.ModelConfig{}).Where(p.Fields{"slot_id": 1}).Update("version", field.NewInt64("", "version").Add(1)).Error; err != nil {
		t.Fatal(err)
	}
	m.version++
	a.expect("UNAVAILABLE", "AskAssistant", ask("test", "配置已损坏"))
	management(t, "GET", url, m.admin, nil, 503)
	m.configure(obj{"enabled": false})
	a.expect("AI_DISABLED", "AskAssistant", ask("test", "紧急关闭"))
	var config configcenter.ModelConfig
	if err := db.Take(&config).Error; err != nil || len(config.Sealed) != 0 {
		t.Fatal("disabled credentials retained")
	}
	m.configure(nil)
	reply := toolReply("prepare_memory", obj{"text": m.key})
	arg := reply["choices"].([]obj)[0]["message"].(obj)["tool_calls"].([]obj)[0]["function"].(obj)
	arg["arguments"] = strings.ReplaceAll(arg["arguments"].(string), "t", `\u0074`)
	raw, _ := json.Marshal(reply)
	if bytes.Contains(raw, []byte(m.key)) {
		t.Fatal("fixture contains literal key")
	}
	m.replies <- modelReply{body: reply}
	a.expect("MODEL_UNAVAILABLE", "AskAssistant", ask("test", "拒绝转义的凭据"))
	m.received()
}
