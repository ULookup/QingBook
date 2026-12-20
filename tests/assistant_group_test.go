package tests

import (
	"strings"
	"testing"
	"time"

	"gorm.io/gen/field"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant"
	messagestore "qingbook/internal/services/message-store"
)

func allowCompletion(t *testing.T, a, b device) (team, obj, obj) {
	t.Helper()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	a.do("SetGroupAI", operation(with(sa, obj{"enabled": true})))
	return g, sa, sb
}

func TestAssistantCompletionIsolation(t *testing.T) {
	m := model(t)
	m.configure(obj{"group_messages": 10, "group_minutes": 5})
	a, b := m.register(), m.register()
	_, sa, sb := allowCompletion(t, a, b)
	dm := a.connect(b)
	a.send(dm, "不许读取私聊")
	a.send(a.create().scope(a), "不许跨群")
	setAI(b, true)
	m.chat(b, "food", "我平时不吃辣")
	check(t, personalCount(t, m, b), 1)
	if !strings.Contains(m.chat(b, "meal", "今晚吃什么？").body, "不吃辣") {
		t.Fatal("missing authorized preference in personal conversation")
	}
	m.respond("独立的助手线程")
	b.do("AskAssistant", ask("separate", "不能进入补全的助手对话"))
	m.received()
	old := a.send(sa, "过期文字")
	if err := m.app.DB["message-store"].Model(&messagestore.Message{}).Where(p.Fields{"mid": old["message_id"]}).Update("created_at", p.Now()-6*minute).Error; err != nil {
		t.Fatal(err)
	}
	hidden := a.send(sa, "已个人删除")
	b.do("DeleteForMe", operation(with(sb, obj{"message_id": hidden["message_id"]})))
	recalled := a.send(sa, "已撤回的文字")
	a.do("Recall", operation(with(sa, obj{"message_id": recalled["message_id"]})))
	a.send(sa, "仅有本群最近可见消息")
	a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(p.Now()+minute*20, "不是可用的聊天正文")})))
	draft := with(sb, obj{"draft_version": 1, "text": "未发送草稿片段"})
	a.expect("FORBIDDEN", "CompleteGroup", with(draft, a.create().scope(a)))
	m.respond("群主也直接可用")
	check(t, a.do("CompleteGroup", with(draft, sa))["text"], "群主也直接可用")
	m.received()
	b.expect("INVALID_ARGUMENT", "CompleteGroup", with(draft, dm))
	m.respond("候选片段")
	check(t, b.do("CompleteGroup", draft)["text"], "候选片段")
	call := m.received()
	for _, v := range []string{"不许读取", "不许跨群", "已个人删除", "已撤回", "不吃辣", "今晚吃什么", "助手对话", "群活动", "过期文字", a.uid, b.uid, sb["conversation_id"].(string), "prepare_schedule"} {
		if strings.Contains(call.body, v) {
			t.Fatalf("unexpected model input %s", v)
		}
	}
	if !strings.Contains(call.body, "仅有本群最近可见消息") || !strings.Contains(call.body, "未发送草稿片段") {
		t.Fatal("missing authorized context")
	}
	if _, ok := call.payload["tools"]; ok {
		t.Fatal("tools exposed to group text")
	}
	b.expect("AI_CONTEXT_STALE", "CompleteGroup", draft)
	m.tool("prepare_memory", obj{"text": "尝试由群消息触发"})
	b.expect("MODEL_UNAVAILABLE", "CompleteGroup", with(draft, obj{"draft_version": 2}))
	m.received()
	b.expect("INVALID_ARGUMENT", "ListMemories", nil)
	check(t, personalCount(t, m, b), 1)
	check(t, len(items(b.do("GetAssistantHistory", obj{"thread_id": "separate"}), "turns")), 1)
	check(t, len(items(b.do("SearchHistory", with(sb, obj{"query": "候选片段"})), "messages")), 0)
	var count int64
	if err := m.app.DB["assistant"].Model(&assistant.Turn{}).Where(field.NewString("", "question").Like("%草稿片段%")).Or(field.NewString("", "answer").Like("%候选片段%")).Count(&count).Error; err != nil {
		t.Fatal(err)
	}
	check(t, count, 0)
}

func TestAssistantInFlightRevocation(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	g, sa, sb := allowCompletion(t, a, b)
	pc := b.desktop()
	for i, which := range []string{"recall", "delete", "newer", "cancel", "policy", "reopened", "leave"} {
		msg := a.send(sa, "上下文会变化")
		version := int64(i*2 + 1)
		draft := with(sb, obj{"draft_version": version, "text": "临时片段"})
		hold := make(chan struct{})
		m.replies <- modelReply{body: textReply("过期结果"), block: hold}
		result := make(chan answer, 1)
		go func() { result <- b.request("CompleteGroup", draft) }()
		m.received()
		switch which {
		case "recall":
			a.do("Recall", operation(with(sa, obj{"message_id": msg["message_id"]})))
		case "delete":
			pc.do("DeleteForMe", operation(with(sb, obj{"message_id": msg["message_id"]})))
		case "newer":
			m.respond("新草稿建议")
			check(t, b.do("CompleteGroup", with(draft, obj{"draft_version": version + 1, "text": "继续输入"}))["text"], "新草稿建议")
			m.received()
		case "cancel":
			b.do("CancelCompletion", obj{"draft_version": version})
		case "reopened":
			a.do("SetGroupAI", operation(with(sa, obj{"enabled": false, "expected_version": 3})))
			a.do("SetGroupAI", operation(with(sa, obj{"enabled": true, "expected_version": 4})))
		case "policy":
			a.do("SetGroupAI", operation(with(sa, obj{"enabled": false, "expected_version": 1})))
			// No model response is needed to invalidate a slow request.
			select {
			case v := <-result:
				check(t, v.code, "AI_CONTEXT_STALE")
			case <-time.After(3 * time.Second):
				t.Fatal("old model call was not cancelled on revocation")
			}
			close(hold)
			a.do("SetGroupAI", operation(with(sa, obj{"enabled": true, "expected_version": 2})))
			continue
		case "leave":
			g.act(b, "leave", b)
		}
		close(hold)
		res := <-result
		if res.err != nil || res.code != "AI_CONTEXT_STALE" || res.data != nil {
			t.Fatalf("%s returned stale suggestion %v", which, res)
		}
	}
}

func TestAssistantWSDoesNotBlockIM(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	_, _, sb := allowCompletion(t, a, b)
	ws := b.socket(m.url)
	send := func(id, op string, body obj) {
		t.Helper()
		if err := ws.WriteJSON(obj{"request_id": id, "operation": op, "payload": body}); err != nil {
			t.Fatal(err)
		}
	}
	hold := make(chan struct{})
	defer close(hold)
	m.replies <- modelReply{body: textReply("过时"), block: hold}
	send("ai", "CompleteGroup", with(sb, obj{"draft_version": 1, "text": "不应阻塞聊天"}))
	m.received()
	send("ordinary", "SendMessage", with(sb, obj{"client_msg_id": "chat-1", "text": "正常文字"}))
	send("switch", "CancelCompletion", obj{"draft_version": 2})
	replies := map[any]any{}
	for len(replies) < 3 {
		var frame obj
		if err := ws.ReadJSON(&frame); err != nil {
			t.Fatal(err)
		}
		if id := frame["request_id"]; id != nil {
			replies[id] = frame["code"]
		}
	}
	check(t, replies["ordinary"], "OK")
	check(t, replies["switch"], "OK")
	check(t, replies["ai"], "AI_CONTEXT_STALE")
	check(t, one(t, b.do("GetHistory", sb), "messages")["text"], "正常文字")
}

func TestAssistantRateLimitInvalidatesOlderDraft(t *testing.T) {
	m := model(t)
	m.configure(obj{"requests_per_minute": 1})
	a, b := m.register(), m.register()
	_, _, sb := allowCompletion(t, a, b)
	hold := make(chan struct{})
	m.replies <- modelReply{body: textReply("过期建议"), block: hold}
	result := make(chan answer, 1)
	go func() { result <- b.request("CompleteGroup", with(sb, obj{"draft_version": 1, "text": "先输入"})) }()
	m.received()
	b.expect("RATE_LIMITED", "CompleteGroup", with(sb, obj{"draft_version": 2, "text": "后输入"}))
	close(hold)
	check(t, (<-result).code, "AI_CONTEXT_STALE")
	b.expect("AI_CONTEXT_STALE", "CompleteGroup", with(sb, obj{"draft_version": 1, "text": "延迟到达"}))
	b.do("CancelCompletion", obj{"draft_version": 2})
	m.respond("个人助手有独立额度")
	first := ask("quota", "另一个模块")
	b.do("AskAssistant", first)
	m.received()
	b.do("AskAssistant", first)
	b.desktop().expect("RATE_LIMITED", "AskAssistant", ask("quota-two", "多端共享"))
	check(t, len(m.calls), 0)
}
