package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	p "qingbook/internal/platform"
	"qingbook/internal/services/calendar"
)

func planDecision(v obj) obj {
	return obj{"operation_id": v["operation_id"], "expected_version": v["version"]}
}

func planSelection(scope obj, kind string, ids ...any) obj {
	return operation(with(scope, obj{"kind": kind, "message_ids": ids, "time_zone": "Asia/Shanghai"}))
}

func TestPlanningPrivateSchedule(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	pc := b.desktop()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	at := (p.Now()/minute + 300) * minute
	b.do("CreateSchedule", operation(obj{"appointment": appointment(at, "私人占用")}))
	a.send(sa, "不在选区")
	msg := a.send(sa, "周五八点见")
	req := planSelection(sb, "save", msg["message_id"])
	b.expect("FORBIDDEN", "PreviewEvent", req)
	a.do("SetGroupAI", operation(with(sa, obj{"enabled": true})))
	m.respond(`{"fields":[],"missing":["date","period","end_time"]}`)
	v := b.do("PreviewEvent", req)
	received := m.received()
	if !strings.Contains(received.body, "周五八点见") || strings.Contains(received.body, "不在选区") || strings.Contains(received.body, "私人占用") || strings.Contains(received.body, a.uid) || strings.Contains(received.body, g.id) {
		t.Fatal("selection leaked unrelated context")
	}
	check(t, len(items(v, "missing")) > 2, true)
	check(t, len(items(b.do("ListSchedules", interval(at)), "schedules")), 1)
	check(t, pc.do("PreviewEvent", req)["version"], 1)
	check(t, len(m.calls), 0)
	a.expect("NOT_FOUND", "GetPlan", obj{"operation_id": v["operation_id"]})
	b.expect("PLAN_INCOMPLETE", "ConfirmPlan", planDecision(v))
	edit := with(planDecision(v), obj{"appointment": appointment(at, "约球"), "preferences": obj{"remind": true, "minutes_before": 15}})
	next := pc.do("EditPlan", edit)
	check(t, b.do("EditPlan", edit)["version"], next["version"])
	b.expect("VERSION_CONFLICT", "ConfirmPlan", planDecision(v))
	b.expect("INVALID_ARGUMENT", "ConfirmPlan", with(planDecision(next), obj{"allow_conflicts": true}))
	conflicted := pc.do("ConfirmPlan", planDecision(next))
	check(t, one(t, conflicted, "conflicts")["appointment"].(obj)["title"], "私人占用")
	check(t, len(items(b.do("ListSchedules", interval(at)), "schedules")), 1)
	// Another busy item arrives after reviewing the first conflict.
	b.do("CreateSchedule", operation(obj{"appointment": appointment(at, "新忙段"), "allow_conflicts": true}))
	again := b.do("ConfirmPlan", with(planDecision(conflicted), obj{"allow_conflicts": true}))
	check(t, len(items(again, "conflicts")), 2)
	check(t, len(items(pc.do("GetPlan", obj{"operation_id": v["operation_id"]}), "conflicts")), 2)
	final := b.do("EditPlan", with(planDecision(again), obj{"appointment": appointment(at+120*minute, "约球")}))
	confirm := planDecision(final)
	results := race(func() answer { return b.request("ConfirmPlan", confirm) }, func() answer { return pc.request("ConfirmPlan", confirm) })
	first := requireOK(t, results[0])
	check(t, requireOK(t, results[1])["result_id"], first["result_id"])
	check(t, first["result"].(obj)["reminder_time"], at+105*minute)
	check(t, pc.do("ConfirmPlan", confirm)["result_id"], first["result_id"])
	pc.expect("IDEMPOTENCY_CONFLICT", "ConfirmPlan", with(confirm, obj{"allow_conflicts": true}))
	b.expect("IDEMPOTENCY_CONFLICT", "PreviewEvent", with(req, obj{"kind": "publish"}))
	check(t, len(items(b.do("ListSchedules", interval(at)), "schedules")), 3)
	check(t, a.readers(sa, msg)["count"], 0)
	var row calendar.Plan
	if err := m.app.DB["calendar"].Where(p.Fields{"uid": b.uid, "operation_id": v["operation_id"]}).Take(&row).Error; err != nil {
		t.Fatal(err)
	}
	check(t, len(row.Draft), 0)
}

func TestPlanningActivityCardsAndChanges(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b, c := m.register(), m.register(), m.register()
	pc := a.desktop()
	g := a.create()
	sa, sb, sc := g.scope(a), g.join(b), g.join(c)
	a.do("SetGroupAI", operation(with(sa, obj{"enabled": true})))
	at := (p.Now()/minute + 300) * minute
	z, _ := time.LoadLocation("Asia/Shanghai")
	local := func(start int64) string { return time.UnixMilli(start).In(z).Format(time.RFC3339) }
	msg := b.send(sb, fmt.Sprintf("羽毛球 %s 到 %s，东门集合，人均30元", local(at), local(at+60*minute)))
	publish := planSelection(sa, "publish", msg["message_id"])
	m.respond(fmt.Sprintf(`{"fields":[{"field":"title","source":1,"value":"羽毛球","quote":"羽毛球"},{"field":"location","source":1,"value":"东门","quote":"东门集合"},{"field":"description","source":1,"value":"人均30元","quote":"人均30元"},{"field":"start_time","source":1,"value":"%s","quote":"%s"},{"field":"end_time","source":1,"value":"%s","quote":"%s"}]}`, local(at), local(at), local(at+60*minute), local(at+60*minute)))
	v := a.do("PreviewEvent", publish)
	m.received()
	check(t, len(items(v, "candidates")), 5)
	check(t, v["appointment"].(obj)["description"], "人均30元")
	check(t, len(items(a.do("GetHistory", sa), "messages")), 1)
	restore := failUpdate(t, m.app.DB["calendar"], calendar.Entry{}.TableName(), "card_mid", func(any) bool { return true })
	first := a.do("ConfirmPlan", planDecision(v))
	check(t, first["result"].(obj)["status"], "publishing")
	restore()
	if err := m.app.DB["calendar"].Model(&calendar.Entry{}).Where(p.Fields{"entry_id": first["result_id"]}).Update("retry_at", 0).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.app.Calendar.RecoverCards(context.Background()); err != nil {
		t.Fatal(err)
	}
	created := pc.do("ConfirmPlan", planDecision(v))["result"].(obj)
	check(t, created["status"], "active")
	check(t, created["joined"], false)
	check(t, len(items(b.do("GetHistory", sb), "messages")), 2)
	id, mid := created["schedule_id"], created["card_message_id"]
	inspect := b.do("PreviewEvent", planSelection(sb, "publish", mid))
	check(t, inspect["kind"], "inspect")
	b.expect("PLAN_INCOMPLETE", "ConfirmPlan", planDecision(inspect))
	reply := b.do("SendMessage", with(sb, obj{"reply_to": mid, "text": "明白了", "client_msg_id": p.ID("c")}))
	prefs := obj{"remind": true, "minutes_before": 30, "note": "私人备注"}
	join := b.do("PreviewEvent", with(planSelection(sb, "save", reply["message_id"]), obj{"preferences": prefs}))
	check(t, join["kind"], "join")
	check(t, len(m.calls), 0)
	check(t, join["original"].(obj)["schedule_id"], id)
	check(t, b.do("ConfirmPlan", planDecision(join))["result"].(obj)["joined"], true)
	waiting := c.do("PreviewEvent", planSelection(sc, "save", mid))
	proposal := c.send(sc, "也许换南门，晚半小时？")
	change := with(planSelection(sa, "change", proposal["message_id"]), obj{"activity_id": id})
	g.act(a, "promote", c)
	c.expect("FORBIDDEN", "PreviewEvent", operation(with(change, sc)))
	m.respond(`{"fields":[{"field":"location","value":"南门","quote":"也许换南门，晚半小时？","source":1}]}`)
	diff := a.do("PreviewEvent", change)
	call := m.received()
	if strings.Contains(call.body, "私人备注") || strings.Contains(call.body, "羽毛球") || strings.Contains(call.body, "人均30元") {
		t.Fatal("model saw the official card or a participant's personal preferences")
	}
	check(t, diff["affected_participants"], 1)
	check(t, one(t, diff, "candidates")["tentative"], true)
	check(t, len(items(diff, "changed_fields")), 0)
	a.expect("PLAN_INCOMPLETE", "ConfirmPlan", planDecision(diff))
	choose := with(planDecision(diff), obj{"object_version": 1, "changed_fields": []string{"location"}, "appointment": obj{"location": "南门", "start_time": at + 10*minute}})
	selected := a.do("EditPlan", choose)
	check(t, selected["appointment"].(obj)["start_time"], at)
	check(t, selected["appointment"].(obj)["location"], "南门")
	updated := a.do("ConfirmPlan", planDecision(selected))["result"].(obj)
	check(t, updated["version"], 2)
	check(t, pc.do("ConfirmPlan", planDecision(selected))["result_id"], id)
	stale := c.do("ConfirmPlan", planDecision(waiting))
	check(t, stale["status"], "stale")
	check(t, stale["latest"].(obj)["version"], 2)
	check(t, len(items(c.do("ListSchedules", interval(at)), "schedules")), 0)
	m.respond(`{"fields":[]}`)
	second := a.do("PreviewEvent", operation(change))
	m.received()
	newTime := with(planDecision(second), obj{"object_version": 2, "changed_fields": []string{"start_time", "end_time"}, "appointment": appointment(at+60*minute, "忽略")})
	changeTime := a.do("EditPlan", newTime)
	ref := with(sa, obj{"activity_id": id})
	pc.do("UpdateActivity", operation(with(ref, obj{"expected_version": 2, "appointment": with(updated["appointment"].(obj), obj{"title": "外端更新"})})))
	stale = a.do("ConfirmPlan", planDecision(changeTime))
	check(t, stale["status"], "stale")
	check(t, len(items(stale, "changed_fields")), 0)
	check(t, stale["latest"].(obj)["version"], 3)
	reselected := a.do("EditPlan", with(newTime, with(planDecision(stale), obj{"object_version": 3})))
	check(t, a.do("ConfirmPlan", planDecision(reselected))["result"].(obj)["appointment"].(obj)["title"], "外端更新")
	mine := one(t, b.do("ListSchedules", interval(at)), "schedules")
	check(t, mine["preferences"].(obj)["note"], "私人备注")
	check(t, mine["reminder_time"], at+30*minute)
	runDue(t, m.fixture, at-30*minute)
	check(t, len(notifications(b, "reminder")), 0)
	runDue(t, m.fixture, at+30*minute)
	runDue(t, m.fixture, at+31*minute)
	check(t, len(notifications(b, "reminder")), 1)
	check(t, len(notifications(c, "reminder")), 0)
}

func TestPlanningTimePoll(t *testing.T) {
	m := model(t)
	a, b, c, d, e := m.register(), m.register(), m.register(), m.register(), m.register()
	pc := b.desktop()
	g := a.create()
	sa, sb, sc, sd, se := g.scope(a), g.join(b), g.join(c), g.join(d), g.join(e)
	at := (p.Now()/minute + 180) * minute
	slot := func(at int64) obj { return obj{"start_time": at, "end_time": at + 60*minute} }
	invite := func(v device, scope obj) obj {
		return obj{"user_id": v.uid, "membership_epoch": scope["membership_epoch"]}
	}
	preview := operation(with(sa, obj{"title": "周末打球", "deadline": at - 60*minute, "time_zone": "Asia/Shanghai", "slots": []obj{slot(at), slot(at + 120*minute)}, "invitees": []obj{invite(b, sb), invite(c, sc), invite(d, sd)}}))
	a.expect("INVALID_ARGUMENT", "PreviewTimePoll", operation(with(preview, obj{"deadline": at})))
	a.expect("INVALID_ARGUMENT", "PreviewTimePoll", operation(with(preview, obj{"slots": []obj{slot(at), slot(at)}})))
	v := a.do("PreviewTimePoll", preview)
	check(t, len(items(b.do("ListTimePolls", sb), "polls")), 0)
	published := a.do("ConfirmPlan", planDecision(v))
	poll := obj{"poll_id": published["poll_id"]}
	qa, qb, qc, qe := with(sa, poll), with(sb, poll), with(sc, poll), with(se, poll)
	check(t, one(t, pc.do("ListTimePolls", sb), "polls")["poll_id"], poll["poll_id"])
	check(t, len(items(e.do("ListTimePolls", se), "polls")), 0)
	e.expect("NOT_FOUND", "GetTimePoll", qe)
	b.do("CreateSchedule", operation(obj{"appointment": appointment(at, "不公开的个人安排")}))
	view := b.do("GetTimePoll", qb)
	check(t, len(items(view, "my_busy")), 0)
	check(t, view["summary"], nil)
	local := pc.do("GetTimePoll", with(qb, obj{"check_my_availability": true, "time_zone": "UTC"}))
	check(t, items(local, "my_busy"), []bool{true, false})
	check(t, items(local, "slots")[0].(obj)["local_start"], time.UnixMilli(at).UTC().Format(time.RFC3339))
	yes := operation(obj{"poll": qb, "slot_numbers": []int{1, 2}})
	check(t, b.do("VoteTimePoll", yes)["my_version"], 1)
	check(t, pc.do("VoteTimePoll", yes)["my_version"], 1)
	pc.expect("IDEMPOTENCY_CONFLICT", "VoteTimePoll", with(yes, obj{"slot_numbers": []int{1}}))
	pc.do("VoteTimePoll", operation(obj{"poll": qb, "slot_numbers": []int{2}, "expected_version": 1}))
	c.do("VoteTimePoll", operation(obj{"poll": qc, "slot_numbers": []int{2}}))
	owner := a.do("GetTimePoll", qa)
	summary := owner["summary"].(obj)
	check(t, summary["invited"], 3)
	check(t, summary["responded"], 2)
	check(t, summary["unanswered"], 1)
	check(t, items(summary, "counts"), []int{0, 2})
	data, _ := json.Marshal(owner)
	if strings.Contains(string(data), b.uid) || strings.Contains(string(data), "不公开的个人安排") {
		t.Fatal("organizer received voter data")
	}
	b.do("VoteTimePoll", operation(obj{"poll": qb, "expected_version": 2}))
	check(t, a.do("GetTimePoll", qa)["summary"].(obj)["unanswered"], 2)
	pc.do("VoteTimePoll", operation(obj{"poll": qb, "expected_version": 3, "none_available": true}))
	check(t, a.do("GetTimePoll", qa)["summary"].(obj)["none_available"], 1)
	g.act(c, "leave", c)
	sc2 := g.join(c)
	check(t, a.do("GetTimePoll", qa)["summary"].(obj)["invited"], 2)
	c.expect("NOT_FOUND", "GetTimePoll", with(sc2, poll))
	renew := operation(obj{"poll": qa, "invitee": invite(c, sc2)})
	a.expect("VERSION_CONFLICT", "ReinvitePollMember", operation(with(renew, obj{"invitee": invite(e, se)})))
	check(t, a.do("ReinvitePollMember", renew)["summary"].(obj)["unanswered"], 2)
	check(t, c.do("GetTimePoll", with(sc2, poll))["my_version"], 0)
	check(t, len(items(c.do("GetTimePoll", with(sc2, poll)), "my_slots")), 0)
	check(t, a.do("ReinvitePollMember", renew)["summary"].(obj)["invited"], 3)
	b.expect("FORBIDDEN", "CloseTimePoll", qb)
	request := operation(obj{"poll": qa, "slot_number": 2})
	a.expect("VERSION_CONFLICT", "PlanPollActivity", request)
	check(t, a.do("CloseTimePoll", qa)["closed"], true)
	pc.expect("POLL_CLOSED", "VoteTimePoll", operation(obj{"poll": qb, "expected_version": 4, "slot_numbers": []int{1}}))
	draft := a.do("PlanPollActivity", request)
	check(t, len(items(b.do("GetHistory", sb), "messages")), 0)
	result := a.do("ConfirmPlan", planDecision(draft))
	check(t, a.do("GetTimePoll", qa)["activity_id"], result["result_id"])
	check(t, one(t, b.do("GetHistory", sb), "messages")["type"], "activity")
	check(t, len(items(a.do("ListSchedules", interval(at)), "schedules")), 0)
	check(t, len(items(d.do("ListSchedules", interval(at)), "schedules")), 0)
	check(t, len(m.calls), 0)
}

func TestPlanningScheduleSuggestions(t *testing.T) {
	m := model(t)
	a, b := m.register(), m.register()
	pc := a.desktop()
	g := b.create()
	sb, sa := g.scope(b), g.join(a)
	at := (p.Now()/(30*minute) + 8) * 30 * minute
	current := a.do("CreateSchedule", operation(obj{"appointment": appointment(at, "调整我"), "preferences": obj{"remind": true, "minutes_before": 30, "note": "保留备注"}}))["schedule"].(obj)
	activity := b.do("CreateActivity", operation(with(sb, obj{"appointment": appointment(at, "不可移动")})))
	a.do("JoinActivity", operation(with(sa, obj{"activity_id": activity["schedule_id"], "expected_version": 1, "allow_conflicts": true})))
	window := obj{"time_zone": "Asia/Shanghai", "from_time": at, "to_time": at + 5*60*minute, "duration_minutes": 60}
	request := operation(obj{"constraints": window, "schedule_id": current["schedule_id"], "expected_version": 1, "allow_calendar_read": true})
	a.expect("FORBIDDEN", "RecommendSchedule", with(request, obj{"allow_calendar_read": false}))
	a.expect("FORBIDDEN", "RecommendSchedule", operation(with(request, obj{"schedule_id": activity["schedule_id"]})))
	v := a.do("RecommendSchedule", request)
	check(t, len(items(v, "slots")), 3)
	check(t, items(v, "slots")[0].(obj)["start_time"], at+60*minute)
	preview := a.do("EditPlan", with(planDecision(v), obj{"slot_number": 1}))
	pc.do("CreateSchedule", operation(obj{"appointment": appointment(at+60*minute, "新增冲突")}))
	conflict := a.do("ConfirmPlan", planDecision(preview))
	check(t, len(items(conflict, "conflicts")), 1)
	check(t, a.do("GetSchedule", obj{"schedule_id": current["schedule_id"]})["version"], 1)
	a.expect("PLAN_INCOMPLETE", "ConfirmPlan", with(planDecision(conflict), obj{"allow_conflicts": true}))
	preview = a.do("EditPlan", with(planDecision(conflict), obj{"slot_number": 3}))
	result := pc.do("ConfirmPlan", planDecision(preview))["result"].(obj)
	check(t, result["version"], 2)
	check(t, result["preferences"].(obj)["note"], "保留备注")
	check(t, result["reminder_time"], at+90*minute)
	check(t, b.do("GetActivity", with(sb, obj{"activity_id": activity["schedule_id"]}))["version"], 1)
	check(t, len(m.calls), 0)
}

func TestPlanningPolicyAndSourceChanges(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	pc := b.desktop()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	a.do("SetGroupAI", operation(with(sa, obj{"enabled": true})))
	at := p.Now() + 4*60*minute
	for _, change := range []string{"mute", "recall", "hide", "policy", "cancel", "expire", "logout"} {
		msg := a.send(sa, "计划周五打羽毛球")
		req := planSelection(sb, "publish", msg["message_id"])
		m.respond(`{"fields":[{"field":"title","value":"羽毛球","quote":"羽毛球","source":1}]}`)
		v := b.do("PreviewEvent", req)
		m.received()
		final := pc.do("EditPlan", with(planDecision(v), obj{"appointment": appointment(at, "羽毛球")}))
		ref := obj{"operation_id": v["operation_id"]}
		deny := "NOT_FOUND"
		switch change {
		case "mute":
			g.act(a, "mute", b)
			deny = "MUTED"
		case "recall":
			a.do("Recall", operation(with(sa, obj{"message_id": msg["message_id"]})))
		case "hide":
			pc.do("DeleteForMe", operation(with(sb, obj{"message_id": msg["message_id"]})))
		case "policy":
			a.do("SetGroupAI", operation(with(sa, obj{"expected_version": 1, "enabled": false})))
			a.do("SetGroupAI", operation(with(sa, obj{"expected_version": 2, "enabled": true})))
			deny = "AI_CONTEXT_STALE"
		case "cancel":
			b.do("CancelPlan", planDecision(final))
			check(t, pc.do("GetPlan", ref)["status"], "cancelled")
			pc.expect("VERSION_CONFLICT", "ConfirmPlan", planDecision(final))
			continue
		case "expire":
			if err := m.app.DB["calendar"].Model(&calendar.Plan{}).Where(ref).Update("expires_at", p.Now()-1).Error; err != nil {
				t.Fatal(err)
			}
			if err := m.app.Calendar.RecoverCards(t.Context()); err != nil {
				t.Fatal(err)
			}
			check(t, pc.do("GetPlan", ref)["status"], "expired")
			pc.expect("PLAN_EXPIRED", "ConfirmPlan", planDecision(final))
			var row calendar.Plan
			if err := m.app.DB["calendar"].Where(ref).Take(&row).Error; err != nil {
				t.Fatal(err)
			}
			check(t, len(row.Draft), 0)
			continue
		case "logout":
			b.do("Logout", nil)
			deny = "AI_CONTEXT_STALE"
		}
		pc.expect(deny, "GetPlan", ref)
		pc.expect("AI_CONTEXT_STALE", "ConfirmPlan", planDecision(final))
		var cleared calendar.Plan
		if err := m.app.DB["calendar"].Where(ref).Take(&cleared).Error; err != nil {
			t.Fatal(err)
		}
		check(t, len(cleared.Draft), 0)
		if change == "mute" {
			g.act(a, "unmute", b)
		}
	}
	var count int64
	if err := m.app.DB["calendar"].Model(&calendar.Entry{}).Where(p.Fields{"cid": g.id}).Count(&count).Error; err != nil {
		t.Fatal(err)
	}
	check(t, count, 0)
}

func TestPlanningChooseCardAndTakeover(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b, c := m.register(), m.register(), m.register()
	g := a.create()
	sa, sb, sc := g.scope(a), g.join(b), g.join(c)
	a.do("SetGroupAI", operation(with(sa, obj{"enabled": true})))
	at := p.Now() + 120*minute
	x := b.do("CreateActivity", operation(with(sb, obj{"appointment": appointment(at, "晚餐")})))
	y := b.do("CreateActivity", operation(with(sb, obj{"appointment": appointment(at, "晚餐")})))
	yref := with(sb, obj{"activity_id": y["schedule_id"], "expected_version": 1})
	b.do("CancelActivity", operation(yref))
	cancelled := c.do("PreviewEvent", planSelection(sc, "save", y["card_message_id"]))
	check(t, cancelled["original"].(obj)["status"], "cancelled")
	c.expect("PLAN_INCOMPLETE", "ConfirmPlan", planDecision(cancelled))
	choose := c.do("PreviewEvent", planSelection(sc, "save", x["card_message_id"], y["card_message_id"]))
	check(t, len(items(choose, "activities")), 2)
	c.expect("PLAN_INCOMPLETE", "ConfirmPlan", planDecision(choose))
	c.expect("ACTIVITY_CLOSED", "EditPlan", with(planDecision(choose), obj{"activity_id": y["schedule_id"], "object_version": 2}))
	picked := c.do("EditPlan", with(planDecision(choose), obj{"activity_id": x["schedule_id"], "object_version": 1}))
	check(t, c.do("ConfirmPlan", planDecision(picked))["result_id"], x["schedule_id"])
	check(t, len(items(c.do("ListSchedules", interval(at)), "schedules")), 1)
	message := a.send(sa, "改到二楼")
	change := with(planSelection(sa, "change", message["message_id"]), obj{"activity_id": x["schedule_id"]})
	a.expect("FORBIDDEN", "PreviewEvent", change)
	check(t, len(m.calls), 0)
	g.act(b, "leave", b)
	m.respond(`{"fields":[{"field":"location","value":"二楼","quote":"改到二楼","source":1}]}`)
	draft := a.do("PreviewEvent", change)
	m.received()
	preview := a.do("EditPlan", with(planDecision(draft), obj{"object_version": 1, "changed_fields": []string{"location"}, "appointment": obj{"location": "二楼"}}))
	check(t, a.do("ConfirmPlan", planDecision(preview))["result"].(obj)["organizer_id"], a.uid)
}

func TestPlanningParsedTimeAndPollExpiry(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b, c := m.register(), m.register(), m.register()
	g := a.create()
	sa, sb, sc := g.scope(a), g.join(b), g.join(c)
	zone := "Asia/Shanghai"
	loc, _ := time.LoadLocation(zone)
	start := time.Now().In(loc).AddDate(0, 0, 2)
	at := time.Date(start.Year(), start.Month(), start.Day(), 13, 0, 0, 0, loc)
	b.do("CreateSchedule", operation(obj{"appointment": appointment(at.UnixMilli(), "禁止模型读取的标题"), "preferences": obj{"note": "禁止模型读取的备注"}}))
	req := with(sb, obj{"text": "后天下午两小时", "time_zone": zone})
	b.expect("FORBIDDEN", "ParseTimeConstraints", req)
	a.do("SetGroupAI", operation(with(sa, obj{"enabled": true})))
	m.respond(fmt.Sprintf(`{"from":"%s","to":"%s","duration_minutes":120,"earliest_start":780,"latest_end":1080}`, at.Format(time.RFC3339), at.Add(5*time.Hour).Format(time.RFC3339)))
	window := b.do("ParseTimeConstraints", req)
	received := m.received()
	if strings.Contains(received.body, "禁止模型读取") || strings.Contains(received.body, g.id) || strings.Contains(received.body, b.uid) {
		t.Fatal("parser received private data")
	}
	draft := operation(with(sb, obj{"title": "周末活动", "constraints": window, "deadline": p.Now() + 60*minute, "slot_count": 3, "invitees": []obj{{"user_id": c.uid, "membership_epoch": sc["membership_epoch"]}}}))
	v := b.do("PreviewTimePoll", draft)
	slots := items(v["poll"].(obj), "slots")
	check(t, len(slots), 3)
	check(t, slots[0].(obj)["start_time"], at.UnixMilli())
	a.do("SetGroupAI", operation(with(sa, obj{"expected_version": 1, "enabled": false})))
	b.expect("AI_CONTEXT_STALE", "ConfirmPlan", planDecision(v))
	manual := operation(with(sb, obj{"title": "手填征集", "time_zone": zone, "deadline": draft["deadline"], "invitees": draft["invitees"], "slots": slots}))
	published := b.do("ConfirmPlan", planDecision(b.do("PreviewTimePoll", manual)))
	poll := obj{"poll_id": published["poll_id"]}
	if err := m.app.DB["calendar"].Model(&calendar.Poll{}).Where(poll).Update("deadline", p.Now()-1).Error; err != nil {
		t.Fatal(err)
	}
	c.expect("POLL_CLOSED", "VoteTimePoll", operation(obj{"poll": with(sc, poll), "slot_numbers": []int{1}}))
	summary := b.do("GetTimePoll", with(sb, poll))["summary"].(obj)
	check(t, summary["unanswered"], 1)
	check(t, items(summary, "counts"), []int{0, 0, 0})
	v = b.do("PlanPollActivity", operation(obj{"poll": with(sb, poll), "slot_number": 1}))
	check(t, len(items(c.do("GetHistory", sc), "messages")), 0)
	g.act(b, "leave", b)
	b.expect("NOT_MEMBER", "ConfirmPlan", planDecision(v))
	c.expect("NOT_FOUND", "GetTimePoll", with(sc, poll))
	check(t, len(items(c.do("GetHistory", sc), "messages")), 0)
}

func TestPlanningScheduleOffsetAndStaleObject(t *testing.T) {
	m := model(t)
	a := m.register()
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(time.Now().Year()+1, time.November, 1, 0, 30, 0, 0, loc)
	for start.Weekday() != time.Sunday {
		start = start.AddDate(0, 0, 1)
	}
	window := obj{"time_zone": loc.String(), "from_time": start.UnixMilli(), "to_time": start.Add(4 * time.Hour).UnixMilli(), "duration_minutes": 30, "preferred_start": 90}
	initial := with(appointment(start.UnixMilli(), "待改"), obj{"time_zone": loc.String()})
	req := operation(obj{"constraints": window, "appointment": initial, "allow_calendar_read": true, "preferences": obj{"remind": true, "minutes_before": 15}})
	v := a.do("RecommendSchedule", req)
	slots := items(v, "slots")
	check(t, slots[0].(obj)["ambiguous"], true)
	check(t, slots[1].(obj)["ambiguous"], true)
	choose := with(planDecision(v), obj{"slot_number": 2})
	a.expect("INVALID_ARGUMENT", "EditPlan", with(choose, obj{"local_time": slots[0]}))
	selected := a.do("EditPlan", with(choose, obj{"local_time": slots[1]}))
	a.expect("PLAN_INCOMPLETE", "ConfirmPlan", planDecision(selected))
	result := a.do("ConfirmPlan", with(planDecision(selected), obj{"confirm_offset": true}))["result"].(obj)
	check(t, result["reminder_time"], start.Add(105*time.Minute).UnixMilli())
	ref := obj{"schedule_id": result["schedule_id"], "expected_version": 1}
	again := a.do("RecommendSchedule", operation(with(ref, obj{"constraints": window, "allow_calendar_read": true})))
	preview := a.do("EditPlan", with(planDecision(again), obj{"slot_number": 1}))
	a.desktop().do("UpdateSchedule", operation(with(ref, obj{"appointment": initial})))
	stale := a.do("ConfirmPlan", with(planDecision(preview), obj{"confirm_offset": true}))
	check(t, stale["status"], "stale")
	check(t, stale["latest"].(obj)["version"], 2)
	check(t, len(items(a.do("ListSchedules", interval(start.UnixMilli())), "schedules")), 1)
}

func TestPlanningCancelDuringInference(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a := m.register()
	g := a.create()
	sa := g.scope(a)
	a.do("SetGroupAI", operation(with(sa, obj{"enabled": true})))
	msg := a.send(sa, "周五见面")
	request := planSelection(sa, "save", msg["message_id"])
	block := make(chan struct{})
	defer close(block)
	m.replies <- modelReply{body: textReply(`{"fields":[]}`), block: block}
	results := make(chan answer, 1)
	go func() { results <- a.request("PreviewEvent", request) }()
	m.received()
	ref := obj{"operation_id": request["operation_id"]}
	a.do("CancelPlan", ref)
	select {
	case answer := <-results:
		check(t, answer.code, "AI_CONTEXT_STALE")
	case <-time.After(3 * time.Second):
		t.Fatal("provider call remained in flight after cancellation")
	}
	check(t, a.do("GetPlan", ref)["status"], "cancelled")
}
