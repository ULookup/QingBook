package tests

import (
	"strings"
	"testing"

	p "qingbook/internal/platform"
	"qingbook/internal/services/calendar"
)

func TestQB15SelectedSourcesAndManualPublish(t *testing.T) {
	m := model(t)
	a, b := m.register(), m.register()
	pc := a.desktop()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	card := a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(p.Now()+90*minute, "PrivateActivityTitle")})))
	ref := obj{"activity_id": card["schedule_id"]}
	board := with(sb, ref)
	selected := b.send(sb, "准备球拍两副，联系场馆")
	b.send(sb, "不要提交的上下文")
	req := operation(with(sa, with(ref, obj{"expected_version": 1, "message_ids": []any{selected["message_id"]}})))
	a.expect("FORBIDDEN", "PreviewActivityTasks", req)
	a.do("SetGroupAI", operation(with(sa, obj{"enabled": true})))
	a.expect("AI_DISABLED", "PreviewActivityTasks", req)
	m.configure(nil)
	b.expect("FORBIDDEN", "PreviewActivityTasks", operation(with(req, sb)))
	a.expect("INVALID_ARGUMENT", "PreviewActivityTasks", operation(with(req, obj{"message_ids": []any{card["card_message_id"]}})))
	check(t, len(m.calls), 0)
	m.respond(`{"tasks":[{"source":1,"title":"买车票"}]}`)
	a.expect("MODEL_UNAVAILABLE", "PreviewActivityTasks", operation(req))
	m.received()
	m.respond(`{"tasks":[{"source":1,"title":"准备球拍","description":"两副"},{"source":1,"title":"联系场馆"}]}`)
	v := a.do("PreviewActivityTasks", req)
	check(t, v["kind"], "tasks")
	check(t, len(items(v, "task_candidates")), 2)
	body := m.received().body
	check(t, strings.Contains(body, "准备球拍两副"), true)
	for _, secret := range []string{"不要提交的上下文", "PrivateActivityTitle", g.id, a.uid, b.uid, card["schedule_id"].(string), selected["message_id"].(string)} {
		if strings.Contains(body, secret) {
			t.Fatal("model received metadata or unselected context")
		}
	}
	check(t, pc.do("PreviewActivityTasks", req)["version"], 1)
	check(t, len(m.calls), 0)
	b.expect("NOT_FOUND", "GetPlan", obj{"operation_id": v["operation_id"]})
	a.expect("PLAN_INCOMPLETE", "ConfirmPlan", planDecision(v))
	check(t, len(items(b.do("ListActivityTasks", board), "items")), 0)
	task := operation(with(sa, with(ref, obj{"expected_version": 1, "preview_id": v["operation_id"], "items": []obj{{"title": "借两副球拍"}}})))
	first := one(t, pc.do("PublishActivityTasks", task), "items")
	check(t, first["fields"].(obj)["title"], "借两副球拍")
	check(t, first["state"], "open")
	check(t, first["claimant_id"], "")
	check(t, one(t, a.do("PublishActivityTasks", task), "items")["task_id"], first["task_id"])
	a.expect("IDEMPOTENCY_CONFLICT", "PublishActivityTasks", operation(task))
	check(t, len(items(a.do("GetPlan", obj{"operation_id": v["operation_id"]}), "task_candidates")), 0)
	for _, change := range []string{"policy", "recall"} {
		m.respond(`{"tasks":[{"source":1,"title":"联系场馆"}]}`)
		next := a.do("PreviewActivityTasks", operation(req))
		m.received()
		deny := "AI_CONTEXT_STALE"
		if change == "policy" {
			a.do("SetGroupAI", operation(with(sa, obj{"expected_version": 1, "enabled": false})))
			a.do("SetGroupAI", operation(with(sa, obj{"expected_version": 2, "enabled": true})))
		} else {
			b.do("Recall", operation(with(sb, obj{"message_id": selected["message_id"]})))
			deny = "NOT_FOUND"
		}
		pc.expect(deny, "PublishActivityTasks", operation(with(task, obj{"preview_id": next["operation_id"]})))
		var row calendar.Plan
		if err := m.app.DB["calendar"].Where(p.Fields{"uid": a.uid, "operation_id": next["operation_id"]}).Take(&row).Error; err != nil {
			t.Fatal(err)
		}
		check(t, len(row.Draft), 0)
	}
	check(t, one(t, b.do("ListActivityTasks", board), "items")["task_id"], first["task_id"])
}

func TestQB15PolicyRevokedDuringGeneration(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	g := a.create()
	sa := g.scope(a)
	a.do("SetGroupAI", operation(with(sa, obj{"enabled": true})))
	card := a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(p.Now()+30*minute, "future")})))
	src := a.send(sa, "准备球拍")
	req := operation(with(sa, obj{"activity_id": card["schedule_id"], "expected_version": 1, "message_ids": []any{src["message_id"]}}))
	block := make(chan struct{})
	m.replies <- modelReply{body: textReply(`{"tasks":[{"source":1,"title":"准备球拍"}]}`), block: block}
	result := make(chan answer, 1)
	pc := a.desktop()
	go func() { result <- pc.request("PreviewActivityTasks", req) }()
	m.received()
	a.do("SetGroupAI", operation(with(sa, obj{"expected_version": 1, "enabled": false})))
	close(block)
	check(t, (<-result).code, "AI_CONTEXT_STALE")
	pc.expect("NOT_FOUND", "GetPlan", obj{"operation_id": req["operation_id"]})
}
