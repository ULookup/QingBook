package tests

import (
	"context"
	"strconv"
	"testing"
	"time"

	"google.golang.org/grpc"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	authpb "qingbook/internal/services/auth/proto"
	"qingbook/internal/services/calendar"
	messagepb "qingbook/internal/services/message/proto"
)

func TestCalendarAcceptanceMixedAdmission(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b, c := f.register(), f.register(), f.register()
	g := a.create()
	sa, sb, sc := g.scope(a), g.join(b), g.join(c)
	a.do("SetGroupAI", operation(with(sa, obj{"enabled": true})))
	at := p.Now() + 180*minute
	card := a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(at, "one"), "capacity": 1, "signup_deadline": at})))
	ref := obj{"activity_id": card["schedule_id"]}
	args := with(ref, obj{"expected_version": 1})
	plan := c.do("PreviewEvent", with(planSelection(sc, "save", card["card_message_id"]), obj{"preferences": obj{}}))
	direct := operation(with(sb, args))
	confirm := planDecision(plan)
	res := race(func() answer { return b.request("JoinActivity", direct) }, func() answer { return c.request("ConfirmPlan", confirm) })
	win, lose, sl, cmd, req := b, c, sc, "JoinActivity", direct
	if res[1].code == "OK" {
		win, lose, sl, cmd, req = c, b, sb, "ConfirmPlan", confirm
		res[0], res[1] = res[1], res[0]
	}
	requireOK(t, res[0])
	check(t, res[1].code, "CAPACITY_FULL")
	win.do(cmd, req)
	win.desktop().do(cmd, req)
	check(t, a.do("GetActivity", with(sa, ref))["joined_count"], 1)
	check(t, len(items(win.do("ListSchedules", interval(at)), "schedules")), 1)
	check(t, len(items(lose.do("ListSchedules", interval(at)), "schedules")), 0)
	check(t, lose.do("GetActivity", with(sl, ref))["my_queue"], "")
	check(t, lose.do("SetWaitlist", operation(with(sl, with(args, obj{"enabled": true}))))["my_queue"], "waiting")
}

func TestCalendarAcceptanceCopyRecovery(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b := f.register(), f.register()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	at := p.Now() + 100*minute
	old := b.do("CreateActivity", operation(with(sb, obj{"appointment": appointment(at, "old"), "capacity": 1, "signup_deadline": at})))
	id := old["schedule_id"]
	q := obj{"activity_id": id}
	a.do("JoinActivity", operation(with(sa, with(q, obj{"expected_version": 1, "preferences": obj{"remind": true, "minutes_before": 5, "note": "secret"}}))))
	c := f.register()
	sc := g.join(c)
	c.do("SetWaitlist", operation(with(sc, with(q, obj{"expected_version": 1, "enabled": true}))))
	check(t, b.do("GetActivity", with(sb, q))["waiting_count"], 1)
	markEnded(t, f, id, p.Now()-7*24*60*minute)
	a.expect("FORBIDDEN", "GetActivityTemplate", with(sa, q))
	tmpl := b.do("GetActivityTemplate", with(sb, q))
	check(t, len(tmpl), 6)
	req := operation(with(sb, obj{"source_id": id, "source_version": 1, "appointment": appointment(at, "new")}))
	b.expect("INVALID_ARGUMENT", "CopyActivity", operation(with(req, obj{"appointment": obj{"title": "no date"}})))
	check(t, len(items(b.do("ListGroupActivities", sb), "schedules")), 0)
	g.act(a, "mute", b)
	b.expect("MUTED", "CopyActivity", req)
	check(t, len(items(b.do("ListGroupActivities", sb), "schedules")), 0)
	g.act(a, "unmute", b)
	db := f.app.DB["calendar"]
	restore := failUpdate(t, db, calendar.Entry{}.TableName(), "card_mid", func(any) bool { return true })
	draft := b.do("CopyActivity", req)
	restore()
	check(t, draft["status"], "publishing")
	next := obj{"activity_id": draft["schedule_id"]}
	a.expect("NOT_FOUND", "GetActivity", with(sa, next))
	check(t, b.desktop().do("CopyActivity", req)["schedule_id"], draft["schedule_id"])
	if err := db.Model(&calendar.Entry{}).Where(p.Fields{"entry_id": draft["schedule_id"]}).Update("retry_at", 0).Error; err != nil {
		t.Fatal(err)
	}
	if err := f.app.Calendar.RecoverCards(t.Context()); err != nil {
		t.Fatal(err)
	}
	result := b.do("CopyActivity", req)
	check(t, result["status"], "active")
	check(t, result["joined"], false)
	check(t, result["joined_count"], 0)
	check(t, result["waiting_count"], 0)
	check(t, c.do("GetActivity", with(sc, next))["my_queue"], "")
	if result["card_message_id"] == old["card_message_id"] || result["schedule_id"] == id {
		t.Fatal("duplicate identifiers")
	}
	check(t, len(items(b.do("GetHistory", sb), "messages")), 2)
	check(t, len(items(a.do("ListSchedules", interval(at)), "schedules")), 0)
	check(t, len(items(b.do("ListSchedules", interval(at)), "schedules")), 0)
	f.app.Calendar.Message = rejectCopyCard{f.app.Calendar.Message}
	failedReq := operation(req)
	failure := b.do("CopyActivity", failedReq)
	check(t, failure["status"], "failed")
	check(t, failure["publish_error"], "FORBIDDEN")
	check(t, b.do("CopyActivity", failedReq)["schedule_id"], failure["schedule_id"])
	check(t, b.do("GetActivity", with(sb, q))["status"], "active")
	check(t, len(items(b.do("GetHistory", sb), "messages")), 2)
	g.act(a, "remove", b)
	newScope := g.join(b)
	b.expect("EPOCH_STALE", "CopyActivity", operation(req))
	b.expect("FORBIDDEN", "CopyActivity", operation(with(req, newScope)))
}

func TestCalendarAcceptanceReports(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b, c := f.register(), f.register(), f.register()
	g := a.create()
	sa, sb, sc := g.scope(a), g.join(b), g.join(c)
	pc := b.desktop()
	at := p.Now() + 10*minute
	for _, cancel := range []bool{false, true} {
		id := a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(at, "report"), "enable_feedback": true})))["schedule_id"]
		ref := obj{"activity_id": id}
		q := with(sa, ref)
		args := with(sb, with(ref, obj{"expected_version": 1}))
		b.do("JoinActivity", operation(args))
		sign := operation(with(args, obj{"round": 1, "enabled": true}))
		b.expect("ACTIVITY_CLOSED", "SetActivityCheckin", sign)
		markEnded(t, f, id, p.Now()+59*minute)
		b.do("SetActivityCheckin", sign)
		check(t, pc.do("SetActivityCheckin", sign)["report_version"], 1)
		check(t, a.do("GetActivityParticipationSummary", q)["self_checkins"], 1)
		if cancel {
			a.do("UpdateActivity", operation(with(q, obj{"expected_version": 1, "appointment": appointment(at, "moved")})))
			summary := a.do("GetActivityParticipationSummary", q)
			check(t, summary["round"], 2)
			check(t, summary["self_checkins"], 0)
			g.act(a, "remove", b)
			fresh := g.join(b)
			b.expect("EPOCH_STALE", "SetActivityCheckin", sign)
			check(t, b.do("GetActivityParticipationSummary", with(fresh, ref))["eligible"], false)
			a.do("CancelActivity", operation(with(q, obj{"expected_version": 2})))
			a.expect("ACTIVITY_CLOSED", "GetActivityParticipationSummary", q)
			continue
		}
		pc.do("SetActivityCheckin", operation(with(sign, obj{"report_version": 1, "enabled": false})))
		check(t, b.do("SetActivityCheckin", sign)["checked"], false)
		check(t, a.do("GetActivityParticipationSummary", q)["self_checkins"], 0)
		check(t, one(t, pc.do("ListSchedules", interval(at)), "schedules")["participation_version"], 1)
		markEnded(t, f, id, p.Now()-1)
		feedback := with(args, obj{"round": 1, "answer": "yes", "report_version": 2})
		pc.do("SetActivityFeedback", operation(feedback))
		b.do("SetActivityFeedback", operation(with(feedback, obj{"report_version": 3, "answer": "no"})))
		check(t, pc.do("GetActivityParticipationSummary", with(sb, ref))["answer"], "no")
		check(t, c.do("GetActivityParticipationSummary", with(sc, ref))["answer"], "")
	}
}

func TestCalendarAcceptanceTaskReentry(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b := f.register(), f.register()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	at := p.Now() + 120*minute
	id := a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(at, "prepare")})))["schedule_id"]
	ref := obj{"activity_id": id}
	q := with(sa, ref)
	rows := items(a.do("PublishActivityTasks", operation(with(q, obj{"expected_version": 1, "items": []obj{{"title": "one"}, {"title": "two"}}}))), "items")
	task := func(i, v, ver int, action string) obj {
		return operation(with(sb, with(ref, obj{"task_id": rows[i].(obj)["task_id"], "task_version": v, "expected_version": ver, "action": action})))
	}
	b.do("ChangeTaskState", task(0, 1, 1, "claim"))
	b.do("ChangeTaskState", task(0, 2, 1, "release"))
	b.do("ChangeTaskState", task(0, 3, 1, "claim"))
	done := task(0, 4, 1, "complete")
	b.do("ChangeTaskState", done)
	check(t, items(b.desktop().do("ChangeTaskState", done), "items")[0].(obj)["version"], 5)
	check(t, len(items(b.do("ListSchedules", interval(at)), "schedules")), 0)
	b.do("ChangeTaskState", task(1, 1, 1, "claim"))
	old := task(1, 2, 1, "complete")
	g.act(a, "remove", b)
	sb = g.join(b)
	check(t, items(a.do("ListActivityTasks", q), "items")[1].(obj)["state"], "open")
	b.do("ChangeTaskState", task(1, 2, 1, "claim"))
	pump(t, f, "group")
	b.expect("EPOCH_STALE", "ChangeTaskState", old)
	check(t, items(a.do("ListActivityTasks", q), "items")[1].(obj)["claimant_id"], b.uid)
	b.do("JoinActivity", operation(with(sb, with(ref, obj{"expected_version": 1}))))
	a.do("UpdateActivity", operation(with(q, obj{"expected_version": 1, "appointment": appointment(at+minute, "changed")})))
	check(t, items(a.do("ListActivityTasks", q), "items")[1].(obj)["state"], "claimed")
	b.do("LeaveActivity", operation(with(sb, with(ref, obj{"expected_version": 2, "participation_version": 1}))))
	check(t, items(a.do("ListActivityTasks", q), "items")[1].(obj)["state"], "open")
	a.do("CancelActivity", operation(with(q, obj{"expected_version": 2})))
	b.expect("ACTIVITY_CLOSED", "ChangeTaskState", task(1, 4, 3, "claim"))
}

func TestCalendarAcceptanceWeeklyOffsets(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a := f.register()
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	sh, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	// The second Sunday in March is the spring transition.
	first := time.Date(time.Now().Year()+2, time.March, 1, 9, 0, 0, 0, ny)
	first = first.AddDate(0, 0, (7-int(first.Weekday()))%7)
	draft := operation(obj{"count": 2, "appointment": with(appointment(first.UnixMilli(), "run"), obj{"time_zone": ny.String()})})
	v := a.do("PreviewWeeklySeries", draft)
	out := a.do("CommitWeeklySeries", operation(obj{"preview_id": v["preview_id"]}))
	for i, item := range items(out, "occurrences") {
		ms, err := strconv.ParseInt(item.(obj)["appointment"].(obj)["start_time"].(string), 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		at := time.UnixMilli(ms)
		check(t, at.In(ny).Hour(), 9)
		check(t, at.In(sh).Hour(), 22-i)
	}
}

type rejectCopyCard struct{ messagepb.MessageClient }

func (rejectCopyCard) PublishActivityCard(context.Context, *messagepb.PublishCard, ...grpc.CallOption) (*messagepb.Commit, error) {
	return nil, p.Forbidden
}

type beforeCalendarReminder struct {
	authpb.AuthClient
	before func()
}

func (s beforeCalendarReminder) ExistingUsers(ctx context.Context, r *authpb.UserLookup, opts ...grpc.CallOption) (*commonpb.IDs, error) {
	s.before()
	return s.AuthClient.ExistingUsers(ctx, r, opts...)
}

func TestCalendarAcceptanceWeeklyRace(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a := f.register()
	pc := a.desktop()
	at := p.Now() + 60*minute
	week := int64(7 * 24 * 60 * minute)
	v := a.do("PreviewWeeklySeries", operation(obj{"count": 3, "appointment": appointment(at, "week"), "preferences": obj{"remind": true, "minutes_before": 1}}))
	out := a.do("CommitWeeklySeries", operation(obj{"preview_id": v["preview_id"]}))
	rows := items(out, "occurrences")
	next := rows[1].(obj)["schedule_id"]
	query := obj{"series_id": out["series_id"]}
	args := with(query, obj{"expected_version": 1, "occurrence_id": next, "scope": "future", "action": "cancel"})
	stale := pc.do("PreviewWeeklySeries", operation(args))
	edit := a.do("PreviewWeeklySeries", operation(with(args, obj{"scope": "single", "action": "edit", "appointment": appointment(at+week+minute, "override")})))
	a.do("CommitWeeklySeries", operation(obj{"preview_id": edit["preview_id"], "expected_version": 1}))
	pc.expect("VERSION_CONFLICT", "CommitWeeklySeries", operation(obj{"preview_id": stale["preview_id"], "expected_version": 1}))
	pc.expect("VERSION_CONFLICT", "DeleteSchedule", operation(obj{"schedule_id": next, "expected_version": 2}))
	check(t, pc.do("GetWeeklySeries", query)["version"], 2)
	runDue(t, f, at+week)
	initial := notifications(pc, "reminder")
	check(t, len(initial), 1)
	oldID := initial[0]["notification_id"]
	cancel := pc.do("PreviewWeeklySeries", operation(with(args, obj{"expected_version": 2})))
	// ExistingUsers executes after the reminder lease is acquired and before
	// the final write. Commit cancellation through the second login here.
	claimed := false
	f.app.Calendar.Auth = beforeCalendarReminder{f.app.Calendar.Auth, func() {
		claimed = true
		pc.do("CommitWeeklySeries", operation(obj{"preview_id": cancel["preview_id"], "expected_version": 2}))
	}}
	if err := f.app.Calendar.RunReminders(t.Context(), at+2*week); err != nil {
		t.Fatal(err)
	}
	check(t, claimed, true)
	runDue(t, f, at+2*week)
	old := storedEvent(t, f, "calendar", func(e p.Event) bool { return e.Notice == "reminder" && e.ID == oldID })
	if err := f.app.Space.Project(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	check(t, len(notifications(a, "reminder")), 1)
	check(t, notifications(a, "reminder")[0]["unavailable"], true)
	for _, when := range []int64{at + week, at + 2*week} {
		check(t, len(items(a.do("CheckScheduleConflicts", interval(when)), "schedules")), 0)
	}
	check(t, one(t, a.do("ListSchedules", interval(at)), "schedules")["schedule_id"], rows[0].(obj)["schedule_id"])
}

func TestCalendarAcceptanceOfferExpiry(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b, c, d := f.register(), f.register(), f.register(), f.register()
	g := a.create()
	sa, sb, sc, sd := g.scope(a), g.join(b), g.join(c), g.join(d)
	at := p.Now() + 180*minute
	for _, rejoin := range []bool{false, true} {
		card := a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(at, "expiry"), "capacity": 1, "signup_deadline": at})))
		id := card["schedule_id"]
		ref := obj{"activity_id": id}
		args := with(ref, obj{"expected_version": 1})
		a.do("JoinActivity", operation(with(sa, args)))
		wait := with(args, obj{"enabled": true})
		b.do("SetWaitlist", operation(with(sb, wait)))
		c.do("SetWaitlist", operation(with(sc, wait)))
		d.do("SetWaitlist", operation(with(sd, wait)))
		a.do("LeaveActivity", operation(with(sa, with(args, obj{"participation_version": 1}))))
		old := b.do("GetActivity", with(sb, ref))
		if rejoin {
			g.act(a, "remove", b)
			sb = g.join(b)
			check(t, b.do("GetActivity", with(sb, ref))["my_queue"], "")
			pump(t, f, "group")
		} else {
			runDue(t, f, p.Now()+31*minute)
			runDue(t, f, p.Now()+31*minute)
			check(t, len(notifications(c, "seat_offer")), 1)
		}
		offer := c.do("GetActivity", with(sc, ref))
		check(t, offer["my_queue"], "offered")
		check(t, d.do("GetActivity", with(sd, ref))["waiting_count"], 0)
		c.do("DecideSeatOffer", operation(with(sc, with(args, obj{"offer_id": offer["offer_id"], "round": 1, "accept": !rejoin}))))
		if rejoin {
			check(t, d.do("GetActivity", with(sd, ref))["my_queue"], "offered")
			continue
		}
		check(t, one(t, b.do("ListNotifications", nil), "notifications")["unavailable"], true)
		b.expect("VERSION_CONFLICT", "DecideSeatOffer", operation(with(sb, with(args, obj{"offer_id": old["offer_id"], "round": 1, "accept": true}))))
		check(t, d.do("GetActivity", with(sd, ref))["my_queue"], "waiting")
		if err := f.app.DB["calendar"].Model(&calendar.ActivityPolicy{}).Where(p.Fields{"entry_id": id}).Update("deadline", p.Now()).Error; err != nil {
			t.Fatal(err)
		}
		c.do("LeaveActivity", operation(with(sc, with(args, obj{"participation_version": 1}))))
		d.expect("ACTIVITY_CLOSED", "JoinActivity", operation(with(sd, args)))
		check(t, d.do("GetActivity", with(sd, ref))["my_queue"], "")
	}
}

func TestCalendarAcceptanceOfferRound(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b, c, d := f.register(), f.register(), f.register(), f.register()
	g := a.create()
	sa, sb, sc, sd := g.scope(a), g.join(b), g.join(c), g.join(d)
	at := p.Now() + 120*minute
	start := appointment(at, "round")
	id := a.do("CreateActivity", operation(with(sa, obj{"appointment": start, "capacity": 2, "signup_deadline": at})))["schedule_id"]
	ref := obj{"activity_id": id}
	args := with(ref, obj{"expected_version": 1})
	a.do("JoinActivity", operation(with(sa, args)))
	b.do("JoinActivity", operation(with(sb, args)))
	wait := with(args, obj{"enabled": true})
	c.do("SetWaitlist", operation(with(sc, wait)))
	d.do("SetWaitlist", operation(with(sd, wait)))
	a.do("LeaveActivity", operation(with(sa, with(args, obj{"participation_version": 1}))))
	old := c.do("GetActivity", with(sc, ref))
	a.do("UpdateActivity", operation(with(sa, with(args, obj{"appointment": with(start, obj{"location": "new"})}))))
	next := c.do("GetActivity", with(sc, ref))
	check(t, next["joined_count"], 1)
	check(t, next["my_queue"], "offered")
	check(t, d.do("GetActivity", with(sd, ref))["my_queue"], "waiting")
	check(t, b.do("GetActivity", with(sb, ref))["joined"], true)
	req := operation(with(sc, with(args, obj{"offer_id": old["offer_id"], "round": 1, "accept": true})))
	c.expect("VERSION_CONFLICT", "DecideSeatOffer", req)
	a.do("CancelActivity", operation(with(sa, with(ref, obj{"expected_version": 2}))))
	c.expect("ACTIVITY_CLOSED", "DecideSeatOffer", req)
	check(t, c.do("GetActivity", with(sc, ref))["reserved_count"], 0)
	check(t, len(items(c.do("ListSchedules", interval(at)), "schedules")), 0)
}

func TestQB05AcceptancePollCopy(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b := f.register(), f.register()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	at := (p.Now()/minute + 180) * minute
	slot := func(t int64) obj { return obj{"start_time": t, "end_time": t + 60*minute} }
	invite := obj{"user_id": b.uid, "membership_epoch": sb["membership_epoch"]}
	preview := a.do("PreviewTimePoll", operation(with(sa, obj{"title": "原场投票", "time_zone": "Asia/Shanghai", "deadline": at - minute, "slots": []obj{slot(at), slot(at + 120*minute)}, "invitees": []obj{invite}})))
	poll := obj{"poll_id": a.do("ConfirmPlan", planDecision(preview))["poll_id"]}
	qa, qb := with(sa, poll), with(sb, poll)
	b.do("VoteTimePoll", operation(obj{"poll": qb, "slot_numbers": []int{1}}))
	a.do("CloseTimePoll", qa)
	plan := a.do("PlanPollActivity", operation(obj{"poll": qa, "slot_number": 1}))
	id := a.do("ConfirmPlan", planDecision(plan))["result_id"]
	ref := obj{"activity_id": id}
	b.do("JoinActivity", operation(with(sb, with(ref, obj{"expected_version": 1, "preferences": obj{"remind": true, "minutes_before": 5, "note": "不带到下一期"}}))))
	markEnded(t, f, id, p.Now()-7*24*60*minute)
	count := func(model any) int64 {
		t.Helper()
		var n int64
		if err := f.app.DB["calendar"].Model(model).Count(&n).Error; err != nil {
			t.Fatal(err)
		}
		return n
	}
	events := count(&p.Outbox{})
	tmpl := a.do("GetActivityTemplate", with(sa, ref))
	check(t, len(tmpl), 6)
	check(t, tmpl["title"], "原场投票")
	check(t, tmpl["duration_ms"], 60*minute)
	req := with(sa, obj{"source_id": id, "source_version": tmpl["source_version"]})
	a.expect("INVALID_ARGUMENT", "CopyActivity", operation(with(req, obj{"appointment": obj{"title": tmpl["title"]}})))
	check(t, count(&calendar.Entry{}), 1)
	check(t, count(&p.Outbox{}), events)
	copy := a.do("CopyActivity", operation(with(req, obj{"appointment": appointment(at, "再次发起")})))
	check(t, copy["joined_count"], 0)
	check(t, count(&calendar.Participant{}), 1)
	check(t, count(&calendar.Poll{}), 1)
	check(t, count(&calendar.PollVoter{}), 1)
	check(t, a.do("GetTimePoll", qa)["activity_id"], id)
	check(t, one(t, b.do("ListTimePolls", sb), "polls")["poll_id"], poll["poll_id"])
	for _, d := range []device{a, b} {
		check(t, len(items(d.do("ListSchedules", interval(at)), "schedules")), 0)
	}
}
