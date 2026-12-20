package tests

import (
	"testing"
	"time"

	p "qingbook/internal/platform"
)

// Runs on the local harness and against two independently deployed gateways.
// No provider is required, and no message is ever submitted for inference.
func TestAIManualPathsAcrossGateways(t *testing.T) {
	f := start(t, false)
	a, b := f.register(), f.register()
	pc := b.desktop().viaGateway(1)
	for _, op := range []string{"GetGroupSources", "GetGroupUnread", "GetSpaceAISources", "CheckGreeting", "CheckActivityEdit", "StageEvent", "CheckDraftOrigin", "CheckLearningOrigin"} {
		a.expect("INVALID_ARGUMENT", op, nil)
	}
	g, sa, sb := allowCompletion(t, a, b)
	check(t, pc.do("GetGroupAI", sb)["group_enabled"], true)
	thread := pc.do("StartAssistantThread", nil)
	check(t, len(items(b.do("GetAssistantHistory", obj{"thread_id": thread["thread_id"]}), "turns")), 0)
	check(t, len(items(b.do("ListAssistantThreads", nil), "threads")), 0)
	check(t, len(items(pc.do("ListAIHistory", sb), "records")), 0)
	check(t, len(items(pc.do("ListGroupRequests", sb), "items")), 0)
	check(t, pc.do("GetSpaceAI", nil)["enabled"], false)
	spaceAI(b, true, 0)
	check(t, pc.do("GetSpaceAI", nil)["enabled"], true)
	redacted := b.do("CheckPostPrivacy", obj{"visibility": "public", "text": "电话 13800138000", "draft_version": 1})
	check(t, redacted["basic_only"], true)
	check(t, len(items(redacted, "findings")), 1)
	b.do("CancelCompletion", obj{"draft_version": 1})
	now := p.Now()
	event := a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(now+120*minute, "群活动")})))
	// A separate worker can claim the card before CreateActivity returns.
	// Only the organizer can read it while publication is pending.
	deadline := time.Now().Add(20 * time.Second)
	for event["status"] == "publishing" && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
		event = a.do("GetActivity", with(sa, obj{"activity_id": event["schedule_id"]}))
	}
	check(t, event["status"], "active")
	pick := with(planSelection(sb, "save", event["card_message_id"]), obj{"preferences": obj{"remind": false}})
	preview := b.do("PreviewEvent", pick)
	check(t, preview["kind"], "join")
	result := pc.do("ConfirmPlan", planDecision(preview))
	check(t, result["result_id"], event["schedule_id"])
	check(t, b.do("ConfirmPlan", planDecision(preview))["result_id"], event["schedule_id"])
	a.do("SetGroupAI", operation(with(sa, obj{"enabled": false, "expected_version": 1})))
	b.expect("FORBIDDEN", "PreviewEvent", operation(pick))
	poll := a.do("PreviewTimePoll", operation(with(sa, obj{"title": "约时间", "time_zone": "Asia/Shanghai", "deadline": now + 10*minute,
		"invitees": []obj{{"user_id": b.uid, "membership_epoch": sb["membership_epoch"]}},
		"slots":    []obj{{"start_time": now + 90*minute, "end_time": now + 125*minute}, {"start_time": now + 220*minute, "end_time": now + 250*minute}}})))
	id := a.do("ConfirmPlan", planDecision(poll))["poll_id"]
	q := with(sb, obj{"poll_id": id})
	check(t, items(pc.do("GetTimePoll", with(q, obj{"check_my_availability": true})), "my_busy"), []bool{true, false})
	vote := operation(obj{"poll": q, "slot_numbers": []int{2}})
	check(t, pc.do("VoteTimePoll", vote)["my_version"], 1)
	check(t, b.do("VoteTimePoll", vote)["my_version"], 1)
	summary := a.do("CloseTimePoll", with(sa, obj{"poll_id": id}))["summary"].(obj)
	check(t, summary["responded"], 1)
	check(t, items(summary, "counts"), []int{0, 1})
	check(t, len(items(pc.do("GetHistory", g.scope(b)), "messages")), 1)
}

// Exercise the deployed WS -> gRPC stream, event relay, and the other
// replica's ordinary HTTP reads without enabling an external model.
func TestPersonalAIControlAcrossGateways(t *testing.T) {
	f := start(t, true)
	phone := f.register()
	pc := phone.desktop().viaGateway(1)
	ws := pc.socket(pc.url)
	check(t, pc.do("GetPersonalAI", nil)["enabled"], false)
	check(t, setAI(phone, true)["version"], 1)
	check(t, awaitHint(t, ws, "assistant.authorization").Revision, 1)
	check(t, pc.do("GetPersonalAI", nil)["enabled"], true)

	thread := phone.do("StartAssistantThread", nil)["thread_id"].(string)
	q := ask(thread, "忘掉所有记忆")
	sendAI(t, ws, "erase", "AskAssistantStream", q)
	turn := finalAI(t, ws, "erase", "OK")
	check(t, turn["operation_id"], q["operation_id"])
	check(t, turn["action"], nil)
	lookup := obj{"thread_id": thread, "operation_id": q["operation_id"]}
	check(t, one(t, phone.do("GetAssistantHistory", lookup), "turns"), turn)
	check(t, phone.do("AskAssistant", q), turn)
	check(t, setAI(phone, false)["version"], 2)
	check(t, awaitHint(t, ws, "assistant.authorization").Revision, 2)
	check(t, pc.do("GetPersonalAI", nil)["enabled"], false)
	check(t, one(t, pc.do("GetAssistantHistory", obj{"thread_id": thread}), "turns"), turn)
}

// An old phone preview cannot be sent from another logged-in device after
// that phone has been signed out. A new preview is still available.
func TestAIGreetingOriginAcrossGateways(t *testing.T) {
	f := start(t, false)
	author, viewer := f.register(), f.register()
	pc := viewer.desktop().viaGateway(1)
	spaceAI(author, true, 0)
	post := author.do("CreatePost", operation(obj{"visibility": "public", "text": "摄影交流"}))
	req := obj{"post_id": post["post_id"], "expected_version": 1, "selection_end": 2, "intent": "请教", "edited_text": "方便交流吗？", "draft_version": 1}
	preview := viewer.do("DraftSpaceGreeting", req)
	pc.do("RevokeSession", obj{"session_id": viewer.sid})
	pc.expect("AI_CONTEXT_STALE", "SendSpaceGreeting", greetingSubmit(preview))
	check(t, pc.do("GetContact", obj{"user_id": author.uid})["greeting_id"], "")
	fresh := pc.do("DraftSpaceGreeting", req)
	if pc.do("SendSpaceGreeting", greetingSubmit(fresh))["greeting_id"] == "" {
		t.Fatal("new preview did not create a greeting")
	}
}

func TestAIWebSocketConcurrentRevocation(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	_, sa, sb := allowCompletion(t, a, b)
	msg := a.send(sa, "报名周五截止")
	ws := b.socket(m.url)
	send := func(op string, payload obj) {
		t.Helper()
		if err := ws.WriteJSON(obj{"operation": op, "request_id": op, "payload": payload}); err != nil {
			t.Fatal(err)
		}
	}
	hold := make(chan struct{})
	defer close(hold)
	for op, payload := range map[string]obj{
		"AskGroup":         operation(with(sb, obj{"question": "报名何时截止？"})),
		"SummarizeGroup":   operation(sb),
		"TranslateMessage": operation(with(sb, obj{"message_id": msg["message_id"]})),
	} {
		m.replies <- modelReply{body: textReply("late"), block: hold}
		send(op, payload)
		m.received()
	}
	send("RewriteDraft", with(sb, obj{"draft_version": 1, "text": "请确认", "style": "polite"}))
	send("SendMessage", with(sb, obj{"client_msg_id": "unblocked", "text": "先发普通消息"}))
	responses := map[any]any{}
	read := func(count int) {
		t.Helper()
		for len(responses) < count {
			var frame obj
			if err := ws.ReadJSON(&frame); err != nil {
				t.Fatal(err)
			}
			if id := frame["request_id"]; id != nil {
				responses[id] = frame["code"]
			}
		}
	}
	read(2)
	check(t, responses["RewriteDraft"], "AI_BUSY")
	check(t, responses["SendMessage"], "OK")
	a.do("SetGroupAI", operation(with(sa, obj{"enabled": false, "expected_version": 1})))
	read(5)
	for _, op := range []string{"SummarizeGroup", "AskGroup", "TranslateMessage"} {
		check(t, responses[op], "AI_CONTEXT_STALE")
	}
	check(t, len(items(b.do("ListAIHistory", sb), "records")), 0)
	check(t, len(m.calls), 0)
}
