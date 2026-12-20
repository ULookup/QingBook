package tests

import (
	"testing"
	"time"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
	"qingbook/internal/services/calendar"
)

func TestQB04ConcurrentCapacityAndQueue(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b, c, d := f.register(), f.register(), f.register(), f.register()
	g := a.create()
	sa, sb, sc, sd := g.scope(a), g.join(b), g.join(c), g.join(d)
	at := p.Now() + 180*minute
	settings := obj{"appointment": appointment(at, "workshop"), "capacity": 1, "signup_deadline": at - minute}
	a.expect("INVALID_ARGUMENT", "CreateActivity", operation(with(sa, with(settings, obj{"signup_deadline": at + 1}))))
	card := a.do("CreateActivity", operation(with(sa, settings)))
	check(t, card["capacity"], 1)
	ref := obj{"activity_id": card["schedule_id"]}
	join := with(ref, obj{"expected_version": 1})
	res := race(func() answer { return b.request("JoinActivity", operation(with(sb, join))) }, func() answer { return c.request("JoinActivity", operation(with(sc, join))) })
	if res[1].code == "OK" {
		b, c = c, b
		sb, sc = sc, sb
		res[0], res[1] = res[1], res[0]
	}
	requireOK(t, res[0])
	check(t, res[1].code, "CAPACITY_FULL")
	check(t, a.do("GetActivity", with(sa, ref))["joined_count"], 1)
	wait := with(join, obj{"enabled": true})
	first := operation(with(sc, wait))
	check(t, c.do("SetWaitlist", first)["my_queue"], "waiting")
	check(t, c.desktop().do("SetWaitlist", first)["ahead"], 0)
	check(t, d.do("SetWaitlist", operation(with(sd, wait)))["ahead"], 1)
	b.do("LeaveActivity", operation(with(sb, with(join, obj{"participation_version": 1}))))
	pump(t, f, "calendar")
	offer := c.do("GetActivity", with(sc, ref))
	check(t, offer["my_queue"], "offered")
	check(t, offer["reserved_count"], 1)
	check(t, offer["joined_count"], 0)
	notice := one(t, c.do("ListNotifications", nil), "notifications")
	check(t, notice["unavailable"], false)
	for _, key := range []string{"schedule_id", "conversation_id", "membership_epoch", "offer_id", "expires_at"} {
		check(t, notice[key], offer[key])
	}
	b.expect("CAPACITY_FULL", "JoinActivity", operation(with(sb, join)))
	d.expect("VERSION_CONFLICT", "DecideSeatOffer", operation(with(sd, with(join, obj{"offer_id": offer["offer_id"], "accept": true, "round": 1}))))
	c.do("CreateSchedule", operation(obj{"appointment": appointment(at, "conflict")}))
	accept := operation(with(sc, with(join, obj{"offer_id": offer["offer_id"], "accept": true, "round": 1})))
	check(t, c.do("DecideSeatOffer", accept)["needs_confirmation"], true)
	check(t, c.do("GetActivity", with(sc, ref))["my_queue"], "offered")
	accept["allow_conflicts"] = true
	for range 2 {
		ans := c.do("DecideSeatOffer", accept)["schedule"].(obj)
		check(t, ans["joined_count"], 1)
		check(t, ans["reserved_count"], 0)
	}
	unavailable := one(t, c.do("ListNotifications", nil), "notifications")
	check(t, unavailable["unavailable"], true)
	check(t, unavailable["offer_id"], "")
	check(t, unavailable["conversation_id"], "")
	g.act(a, "remove", c)
	pump(t, f, "group")
	check(t, d.do("GetActivity", with(sd, ref))["my_queue"], "offered")
	g.join(c)
	c.expect("EPOCH_STALE", "DecideSeatOffer", accept)
}

func TestQB04ChangeRoundExpiryAndCancellation(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b, c := f.register(), f.register(), f.register()
	g := a.create()
	sa, sb, sc := g.scope(a), g.join(b), g.join(c)
	at := p.Now() + 90*minute
	start := appointment(at, "workshop")
	card := a.do("CreateActivity", operation(with(sa, obj{"appointment": start, "capacity": 1, "signup_deadline": at - minute})))
	ref := obj{"activity_id": card["schedule_id"]}
	join := with(ref, obj{"expected_version": 1})
	a.do("JoinActivity", operation(with(sa, join)))
	b.do("SetWaitlist", operation(with(sb, with(join, obj{"enabled": true}))))
	c.do("SetWaitlist", operation(with(sc, with(join, obj{"enabled": true}))))
	a.do("LeaveActivity", operation(with(sa, with(join, obj{"participation_version": 1}))))
	old := b.do("GetActivity", with(sb, ref))
	a.do("UpdateActivity", operation(with(sa, with(join, obj{"appointment": with(start, obj{"location": "park"})}))))
	latest := b.do("GetActivity", with(sb, ref))
	check(t, latest["round"], 2)
	if latest["offer_id"] == old["offer_id"] {
		t.Fatal("old offer retained")
	}
	b.expect("VERSION_CONFLICT", "DecideSeatOffer", operation(with(sb, with(join, obj{"offer_id": old["offer_id"], "accept": true, "round": 1}))))
	runDue(t, f, p.Now()+31*minute)
	check(t, b.do("GetActivity", with(sb, ref))["my_queue"], "")
	check(t, c.do("GetActivity", with(sc, ref))["my_queue"], "offered")
	a.do("CancelActivity", operation(with(sa, with(ref, obj{"expected_version": 2}))))
	check(t, c.do("GetActivity", with(sc, ref))["reserved_count"], 0)
}

func markEnded(t *testing.T, f *fixture, id any, until int64) {
	t.Helper()
	if err := f.app.DB["calendar"].Model(&calendar.Entry{}).Where(p.Fields{"entry_id": id}).Updates(p.Fields{"end_ms": until, "start_ms": until - 60*minute}).Error; err != nil {
		t.Fatal(err)
	}
}

func TestQB05CopyManagedHistory(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b := f.register(), f.register()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	now := p.Now()
	id := a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(now+minute, "origin"), "enable_feedback": true})))["schedule_id"]
	ref := obj{"activity_id": id}
	b.do("JoinActivity", operation(with(sb, with(ref, obj{"expected_version": 1, "preferences": obj{"note": "private"}}))))
	check(t, one(t, b.do("ListGroupActivities", with(sb, obj{"filter": "joined"})), "schedules")["preferences"], nil)
	markEnded(t, f, id, now-1)
	check(t, len(items(a.do("ListGroupActivities", sa), "schedules")), 0)
	check(t, one(t, a.do("ListManagedHistory", sa), "schedules")["schedule_id"], id)
	check(t, len(items(b.do("ListManagedHistory", sb), "schedules")), 0)
	b.expect("FORBIDDEN", "GetActivityTemplate", with(sb, ref))
	tmpl := a.do("GetActivityTemplate", with(sa, ref))
	check(t, tmpl["duration_ms"], 60*minute)
	copyReq := operation(with(sa, obj{"source_id": id, "source_version": 1, "appointment": appointment(now+100*minute, "again")}))
	res := a.do("CopyActivity", copyReq)
	check(t, res["joined_count"], 0)
	check(t, res["enable_feedback"], false)
	check(t, a.desktop().do("CopyActivity", copyReq)["card_message_id"], res["card_message_id"])
	if res["schedule_id"] == id {
		t.Fatal("same ID")
	}
	check(t, len(items(b.do("GetHistory", sb), "messages")), 2)
}

func TestQB06SelfReportAndSuppression(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b, c := f.register(), f.register(), f.register()
	g := a.create()
	sa, sb, sc := g.scope(a), g.join(b), g.join(c)
	at := p.Now() - minute
	id := a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(at, "current"), "enable_feedback": true})))["schedule_id"]
	ref := obj{"activity_id": id}
	member := with(sb, with(ref, obj{"expected_version": 1}))
	b.do("JoinActivity", operation(member))
	c.expect("FORBIDDEN", "SetActivityCheckin", operation(with(sc, with(ref, obj{"expected_version": 1, "round": 1, "enabled": true}))))
	req := operation(with(member, obj{"enabled": true, "round": 1}))
	for range 2 {
		check(t, b.do("SetActivityCheckin", req)["report_version"], 1)
	}
	check(t, a.do("GetActivityParticipationSummary", with(sa, ref))["self_checkins"], 1)
	check(t, c.do("GetActivityParticipationSummary", with(sc, ref))["self_checkins"], 0)
	markEnded(t, f, id, p.Now()-1)
	b.expect("ACTIVITY_CLOSED", "SetActivityCheckin", operation(req))
	answer := operation(with(member, obj{"answer": "yes", "round": 1, "report_version": 1}))
	check(t, b.do("SetActivityFeedback", answer)["answer"], "yes")
	markEnded(t, f, id, p.Now()-49*time.Hour.Milliseconds())
	summary := a.do("GetActivityParticipationSummary", with(sa, ref))
	check(t, summary["suppressed"], true)
	check(t, len(summary["feedback"].(obj)), 0)
}

func TestQB15VoluntaryTaskClaims(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b, c := f.register(), f.register(), f.register()
	g := a.create()
	sa, sb, sc := g.scope(a), g.join(b), g.join(c)
	id := a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(p.Now()+60*minute, "future")})))["schedule_id"]
	ref := obj{"activity_id": id}
	tasks := operation(with(sa, with(ref, obj{"expected_version": 1, "items": []obj{{"title": "gear"}}})))
	row := one(t, a.do("PublishActivityTasks", tasks), "items")
	check(t, one(t, a.do("PublishActivityTasks", tasks), "items")["task_id"], row["task_id"])
	claim := with(ref, obj{"task_id": row["task_id"], "task_version": 1, "expected_version": 1, "action": "claim"})
	res := race(func() answer { return b.request("ChangeTaskState", operation(with(sb, claim))) }, func() answer { return c.request("ChangeTaskState", operation(with(sc, claim))) })
	if res[1].code == "OK" {
		b, c = c, b
		sb, sc = sc, sb
		res[0], res[1] = res[1], res[0]
	}
	requireOK(t, res[0])
	check(t, res[1].code, "VERSION_CONFLICT")
	check(t, b.do("GetActivity", with(sb, ref))["joined"], false)
	view := one(t, c.do("ListActivityTasks", with(sc, ref)), "items")
	check(t, view["state"], "claimed")
	check(t, view["claimant_id"], b.uid)
	c.expect("FORBIDDEN", "ChangeTaskState", operation(with(sc, with(claim, obj{"task_version": 2, "action": "complete"}))))
	g.act(a, "remove", b)
	check(t, one(t, a.do("ListActivityTasks", with(sa, ref)), "items")["state"], "open")
	c.do("ChangeTaskState", operation(with(sc, with(claim, obj{"task_version": 2}))))
	pump(t, f, "group")
	result := c.do("ChangeTaskState", operation(with(sc, with(claim, obj{"task_version": 3, "action": "complete"}))))
	check(t, one(t, result, "items")["state"], "done")
}

func TestQB20WeeklySeriesAndExceptions(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b := f.register(), f.register()
	at := p.Now() + 60*minute
	week := int64(7 * 24 * 60 * minute)
	a.do("CreateSchedule", operation(obj{"appointment": appointment(at+2*week, "single")}))
	preview := operation(obj{"appointment": appointment(at, "weekly"), "count": 4, "preferences": obj{"remind": true, "minutes_before": 1}})
	v := a.do("PreviewWeeklySeries", preview)
	check(t, v["needs_confirmation"], true)
	check(t, len(items(a.do("ListSchedules", interval(at)), "schedules")), 0)
	commit := operation(obj{"preview_id": v["preview_id"], "expected_version": 0})
	a.expect("VERSION_CONFLICT", "CommitWeeklySeries", commit)
	commit["allow_conflicts"] = true
	x := a.do("CommitWeeklySeries", commit)
	check(t, a.desktop().do("CommitWeeklySeries", commit)["series_id"], x["series_id"])
	query := obj{"series_id": x["series_id"]}
	b.expect("NOT_FOUND", "GetWeeklySeries", query)
	occurrences := items(x, "occurrences")
	check(t, len(occurrences), 4)
	check(t, one(t, a.do("ListSchedules", interval(at)), "schedules")["series_id"], x["series_id"])
	id := func(n int) any { return occurrences[n-1].(obj)["schedule_id"] }
	a.expect("VERSION_CONFLICT", "DeleteSchedule", operation(obj{"schedule_id": id(1), "expected_version": 1}))
	draft := func(n int, ver int, op, scope string, offset int64) obj {
		args := with(query, obj{"expected_version": ver, "occurrence_id": id(n), "action": op, "scope": scope})
		if op == "edit" {
			args["appointment"] = appointment(at+offset, "changed")
		}
		target := a.do("PreviewWeeklySeries", operation(args))
		return operation(obj{"expected_version": ver, "preview_id": target["preview_id"], "allow_conflicts": true})
	}
	stale := draft(2, 1, "cancel", "future", 0)
	a.do("CommitWeeklySeries", draft(3, 1, "edit", "single", 3*week+120*minute))
	a.expect("VERSION_CONFLICT", "CommitWeeklySeries", stale)
	a.do("CommitWeeklySeries", draft(4, 2, "cancel", "single", 0))
	out := a.do("CommitWeeklySeries", draft(2, 3, "edit", "future", week+15*minute))
	check(t, len(items(out, "changed_ids")), 1)
	rows := items(out, "occurrences")
	check(t, rows[0].(obj)["appointment"].(obj)["start_time"], at)
	check(t, rows[1].(obj)["appointment"].(obj)["start_time"], at+week+15*minute)
	check(t, rows[2].(obj)["appointment"].(obj)["start_time"], at+3*week+120*minute)
	check(t, rows[3].(obj)["status"], "cancelled")
	check(t, len(items(a.do("ListSchedules", interval(at+3*week)), "schedules")), 1)
	a.do("CommitWeeklySeries", draft(2, 4, "cancel", "future", 0))
	runDue(t, f, at+4*week)
	check(t, len(notifications(a, "reminder")), 0)
}

func TestQB04PlanCannotBypassAdmission(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b, c, d := f.register(), f.register(), f.register(), f.register()
	g := a.create()
	sa, sb, sc, sd := g.scope(a), g.join(b), g.join(c), g.join(d)
	a.do("SetGroupAI", operation(with(sa, obj{"enabled": true})))
	at := p.Now() + 60*minute
	card := a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(at, "one seat"), "capacity": 1, "signup_deadline": at})))
	target := obj{"activity_id": card["schedule_id"]}
	args := with(target, obj{"expected_version": 1})
	v := c.do("PreviewEvent", with(planSelection(sc, "save", card["card_message_id"]), obj{"preferences": obj{}}))
	check(t, v["kind"], "join")
	b.do("JoinActivity", operation(with(sb, args)))
	c.expect("CAPACITY_FULL", "ConfirmPlan", planDecision(v))
	wait := with(args, obj{"enabled": true})
	first := c.do("SetWaitlist", operation(with(sc, wait)))
	leave := operation(with(sc, with(args, obj{"queue_version": first["queue_version"]})))
	c.do("SetWaitlist", leave)
	c.do("SetWaitlist", operation(with(sc, wait)))
	check(t, c.do("SetWaitlist", leave)["my_queue"], "waiting")
	c.expect("VERSION_CONFLICT", "SetWaitlist", operation(leave))
	d.do("SetWaitlist", operation(with(sd, wait)))
	b.do("LeaveActivity", operation(with(sb, with(args, obj{"participation_version": 1}))))
	offered := c.do("GetActivity", with(sc, target))
	c.expect("CAPACITY_FULL", "ConfirmPlan", planDecision(v))
	c.do("DecideSeatOffer", operation(with(sc, with(args, obj{"offer_id": offered["offer_id"], "round": 1}))))
	check(t, d.do("GetActivity", with(sd, target))["my_queue"], "offered")
	check(t, len(items(c.do("ListSchedules", interval(at)), "schedules")), 0)
}

func TestQB06FixedStatistics(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a := f.register()
	g := a.create()
	sa := g.scope(a)
	voters := []device{f.register(), f.register(), f.register(), f.register(), f.register()}
	scopes := make([]obj, len(voters))
	for i, v := range voters {
		scopes[i] = g.join(v)
	}
	for _, num := range []int{4, 5} {
		card := a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(p.Now()+90*minute, "feedback"), "enable_feedback": true})))
		id := card["schedule_id"]
		ref := obj{"activity_id": id}
		args := with(ref, obj{"expected_version": 1})
		for i, v := range voters {
			v.do("JoinActivity", operation(with(scopes[i], args)))
		}
		markEnded(t, f, id, p.Now()-minute)
		// Leaving a completed activity does not rewrite end-of-activity eligibility.
		voters[0].do("LeaveActivity", operation(with(scopes[0], with(args, obj{"participation_version": 1}))))
		for i, v := range voters[:num] {
			answer := operation(with(scopes[i], with(args, obj{"round": 1, "answer": "yes"})))
			v.do("SetActivityFeedback", answer)
			if i == 0 {
				edit := operation(with(answer, obj{"answer": "unsure", "report_version": 1}))
				check(t, v.do("SetActivityFeedback", edit)["answer"], "unsure")
				check(t, v.do("SetActivityFeedback", answer)["answer"], "unsure")
			}
		}
		q := with(sa, ref)
		check(t, a.do("GetActivityParticipationSummary", q)["suppressed"], true)
		markEnded(t, f, id, p.Now()-49*time.Hour.Milliseconds())
		summary := a.do("GetActivityParticipationSummary", q)
		check(t, summary["suppressed"], num < 5)
		counts := summary["feedback"].(obj)
		if num < 5 {
			check(t, len(counts), 0)
		} else {
			check(t, counts["yes"], 4)
			check(t, counts["unsure"], 1)
			g.act(a, "remove", voters[0])
			check(t, a.do("GetActivityParticipationSummary", q)["feedback"].(obj)["unsure"], 1)
		}
		var n int64
		if err := f.app.DB["calendar"].Model(&calendar.Report{}).Where(p.Fields{"entry_id": id}).Count(&n).Error; err != nil {
			t.Fatal(err)
		}
		check(t, n, 0)
	}
}

func TestQB20WeeklyBoundsAndChangedConflict(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a := f.register()
	startAt := time.Now().UTC().Add(3 * time.Hour)
	at := startAt.UnixMilli()
	item := with(appointment(at, "series"), obj{"time_zone": "UTC"})
	req := operation(obj{"appointment": item, "until": startAt.AddDate(0, 0, 7).Format(time.DateOnly)})
	a.expect("INVALID_ARGUMENT", "PreviewWeeklySeries", operation(obj{"appointment": item, "count": 53}))
	a.expect("INVALID_ARGUMENT", "PreviewWeeklySeries", operation(with(req, obj{"count": 2})))
	v := a.do("PreviewWeeklySeries", req)
	check(t, len(items(v, "occurrences")), 2)
	check(t, len(items(v, "local_times")), 2)
	check(t, a.do("PreviewWeeklySeries", req)["preview_id"], v["preview_id"])
	a.do("CreateSchedule", operation(obj{"appointment": item}))
	a.expect("VERSION_CONFLICT", "CommitWeeklySeries", operation(obj{"preview_id": v["preview_id"], "allow_conflicts": true}))
	check(t, len(items(a.do("ListSchedules", interval(at)), "schedules")), 1)
	a.expect("VERSION_CONFLICT", "PreviewWeeklySeries", req)
}
