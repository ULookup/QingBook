package tests

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"qingbook/internal/app"
	"qingbook/internal/events"
	p "qingbook/internal/platform"
	"qingbook/internal/services/calendar"
)

const minute = int64(time.Minute / time.Millisecond)

func appointment(at int64, title string) obj {
	return obj{"title": title, "start_time": at, "end_time": at + 60*minute, "time_zone": "Asia/Shanghai", "location": "体育场"}
}
func interval(at int64) obj { return obj{"from_time": at - 24*60*minute, "to_time": at + 24*60*minute} }

func TestCalendarPersonalPrivacyAndConflicts(t *testing.T) {
	f := start(t, false)
	a, b := f.register(), f.register()
	pc := a.desktop()
	now := p.Now() + 5*60*minute
	for _, bad := range []obj{{"time_zone": "Local"}, {"time_zone": "Asia/Missing"}, {"start_time": now + 60*minute}, {"title": "  "}} {
		a.expect("INVALID_ARGUMENT", "CreateSchedule", operation(obj{"appointment": with(appointment(now, "面试"), bad)}))
	}
	oneHour := obj{"remind": true, "minutes_before": 60, "note": "个人备注"}
	create := operation(obj{"appointment": appointment(now, "面试"), "preferences": oneHour})
	initial := a.do("CreateSchedule", create)["schedule"].(obj)
	check(t, initial["reminder_time"], now-60*minute)
	ref := obj{"schedule_id": initial["schedule_id"]}
	check(t, pc.do("CreateSchedule", create)["schedule"].(obj)["schedule_id"], ref["schedule_id"])
	b.expect("NOT_FOUND", "GetSchedule", ref)
	check(t, len(items(b.do("ListSchedules", interval(now)), "schedules")), 0)
	b.expect("NOT_FOUND", "DeleteSchedule", operation(with(ref, obj{"expected_version": 1})))
	a.expect("IDEMPOTENCY_CONFLICT", "CreateSchedule", with(create, obj{"appointment": appointment(now, "改标题")}))
	second := operation(obj{"appointment": appointment(now+minute, "打球")})
	pending := a.do("CreateSchedule", second)
	check(t, pending["needs_confirmation"], true)
	check(t, pending["schedule"], nil)
	check(t, one(t, pending, "conflicts")["schedule_id"], ref["schedule_id"])
	check(t, one(t, pc.do("CheckScheduleConflicts", obj{"from_time": now, "to_time": now + minute}), "schedules")["schedule_id"], ref["schedule_id"])
	check(t, len(items(a.do("CheckScheduleConflicts", obj{"from_time": now + 60*minute, "to_time": now + 61*minute}), "schedules")), 0)
	a.do("CreateSchedule", with(second, obj{"allow_conflicts": true}))
	schedules := a.do("ListSchedules", interval(now))
	check(t, len(items(schedules, "schedules")), 2)
	check(t, len(items(items(schedules, "schedules")[0].(obj), "conflict_ids")), 1)
	page := pc.do("ListSchedules", with(interval(now), obj{"limit": 1}))
	check(t, one(t, page, "schedules")["schedule_id"], ref["schedule_id"])
	check(t, one(t, pc.do("ListSchedules", with(interval(now), obj{"limit": 1, "cursor": page["next"]})), "schedules")["appointment"].(obj)["title"], "打球")
	edit := operation(with(ref, obj{"expected_version": 1, "appointment": with(appointment(now+180*minute, "改期"), obj{"time_zone": "America/New_York"}), "preferences": obj{"remind": false}}))
	b.expect("NOT_FOUND", "UpdateSchedule", edit)
	updated := pc.do("UpdateSchedule", edit)["schedule"].(obj)
	check(t, updated["reminder_time"], 0)
	check(t, updated["version"], 2)
	check(t, updated["previous_start"], now)
	check(t, updated["appointment"].(obj)["time_zone"], "America/New_York")
	a.expect("VERSION_CONFLICT", "UpdateSchedule", operation(edit))
	del := operation(with(ref, obj{"expected_version": 2}))
	a.do("DeleteSchedule", del)
	pc.do("DeleteSchedule", del)
	check(t, a.do("CreateSchedule", create)["schedule"].(obj)["status"], "deleted")
	a.expect("NOT_FOUND", "GetSchedule", ref)
	check(t, len(items(a.do("ListSchedules", interval(now)), "schedules")), 1)
}

func TestCalendarActivityLifecycle(t *testing.T) {
	f := start(t, true)
	a, b, c := f.register(), f.register(), f.register()
	pc := b.desktop()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	now := p.Now() + 60*minute
	fixture := appointment(now, "周末球赛")
	g.act(a, "mute", b)
	b.expect("MUTED", "CreateActivity", operation(with(sb, obj{"appointment": fixture})))
	g.act(a, "unmute", b)
	a.expect("INVALID_ARGUMENT", "SendMessage", with(sa, obj{"type": "activity", "text": "伪造", "client_msg_id": "fake"}))
	a.expect("INVALID_ARGUMENT", "SendMessage", with(sa, obj{"text": "伪造", "client_msg_id": "fake", "activity": obj{"activity_id": "act-fake"}}))
	a.expect("INVALID_ARGUMENT", "PublishActivityCard", nil)
	create := operation(with(sa, obj{"appointment": fixture}))
	card := a.do("CreateActivity", create)
	check(t, card["status"], "active")
	check(t, card["joined"], false)
	check(t, a.do("CreateActivity", create)["card_message_id"], card["card_message_id"])
	msg := one(t, b.do("GetHistory", sb), "messages")
	check(t, msg["type"], "activity")
	id := msg["activity"].(obj)["activity_id"]
	check(t, id, card["schedule_id"])
	refA, refB := with(sa, obj{"activity_id": id}), with(sb, obj{"activity_id": id})
	c.expect("NOT_MEMBER", "GetActivity", refB)
	check(t, len(items(b.do("ListSchedules", interval(now)), "schedules")), 0)
	check(t, len(items(a.do("ListSchedules", interval(now)), "schedules")), 0)
	prefs := obj{"remind": true, "minutes_before": 30, "note": "只给自己看"}
	join := operation(with(refB, obj{"expected_version": 1, "preferences": prefs}))
	results := race(func() answer { return b.request("JoinActivity", join) }, func() answer { return pc.viaGateway(1).request("JoinActivity", operation(join)) })
	for _, result := range results {
		r := requireOK(t, result)["schedule"].(obj)
		check(t, r["joined"], true)
		check(t, r["participation_version"], 1)
		check(t, r["reminder_time"], now-30*minute)
	}
	check(t, a.do("GetActivity", refA)["preferences"], nil)
	b.expect("FORBIDDEN", "CancelActivity", operation(with(refB, obj{"expected_version": 1})))
	changed := a.do("UpdateActivity", operation(with(refA, obj{"expected_version": 1, "appointment": appointment(now+120*minute, "球赛改期")})))
	check(t, changed["version"], 2)
	check(t, changed["previous_start"], now)
	check(t, pc.do("GetActivity", refB)["appointment"].(obj)["start_time"], now+120*minute)
	check(t, awaitNotice(t, b, "activity_rescheduled")["schedule_id"], id)
	b.expect("VERSION_CONFLICT", "JoinActivity", operation(join))
	mine := one(t, b.do("ListSchedules", interval(now)), "schedules")
	check(t, mine["preferences"].(obj)["note"], prefs["note"])
	check(t, mine["reminder_time"], now+90*minute)
	adjusted := pc.do("SetActivityPreferences", operation(with(refB, obj{"expected_version": 2, "participation_version": 1, "preferences": obj{"note": "取消提醒"}})))
	check(t, adjusted["reminder_time"], 0)
	check(t, adjusted["participation_version"], 2)
	b.expect("VERSION_CONFLICT", "LeaveActivity", operation(with(refB, obj{"expected_version": 2, "participation_version": 1})))
	b.do("LeaveActivity", operation(with(refB, obj{"expected_version": 2, "participation_version": 2})))
	check(t, len(items(pc.do("ListSchedules", interval(now)), "schedules")), 0)
	b.do("JoinActivity", operation(with(join, obj{"expected_version": 2})))
	a.do("Recall", operation(with(sa, obj{"message_id": msg["message_id"]})))
	recalled := one(t, b.do("GetHistory", sb), "messages")
	check(t, recalled["recalled"], true)
	check(t, recalled["activity"], nil)
	check(t, one(t, b.do("ListSchedules", interval(now)), "schedules")["schedule_id"], id)
	cancel := operation(with(refA, obj{"expected_version": 2}))
	check(t, a.do("CancelActivity", cancel)["status"], "cancelled")
	check(t, a.do("CancelActivity", cancel)["version"], 3)
	check(t, pc.do("GetActivity", refB)["status"], "cancelled")
	check(t, awaitNotice(t, pc, "activity_cancelled")["schedule_id"], id)
	check(t, len(items(pc.do("ListSchedules", interval(now)), "schedules")), 0)
	b.expect("ACTIVITY_CLOSED", "JoinActivity", operation(with(join, obj{"expected_version": 3})))
	a.expect("ACTIVITY_CLOSED", "UpdateActivity", operation(with(refA, obj{"expected_version": 3, "appointment": fixture})))
}

func pump(t *testing.T, f *fixture, domain string) {
	t.Helper()
	relay := events.Relay{DB: f.app.DB[domain], Deliver: func(ctx context.Context, batch []p.Event) error {
		for i := 0; i < 2; i++ {
			if err := f.app.Project(ctx, batch); err != nil {
				return err
			}
		}
		return nil
	}}
	if _, err := relay.Pump(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func runDue(t *testing.T, f *fixture, now int64) {
	t.Helper()
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := f.app.Calendar.RunReminders(context.Background(), now); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	pump(t, f, "calendar")
}

func TestCalendarEpochAndReminderReplay(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b, c := f.register(), f.register(), f.register()
	g := a.create()
	sa, sb, sc := g.scope(a), g.join(b), g.join(c)
	now := p.Now() + 60*minute
	card := a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(now, "版本一")})))
	id := card["schedule_id"]
	join := obj{"activity_id": id, "expected_version": 1, "preferences": obj{"remind": true, "minutes_before": 30}}
	b.do("JoinActivity", operation(with(sb, join)))
	c.do("JoinActivity", operation(with(sc, join)))
	a.do("UpdateActivity", operation(with(sa, obj{"activity_id": id, "expected_version": 1, "appointment": appointment(now+60*minute, "版本二")})))
	runDue(t, f, now-30*minute)
	check(t, len(notifications(b, "reminder")), 0)
	g.act(a, "remove", b)
	check(t, len(items(b.do("ListSchedules", interval(now)), "schedules")), 0)
	sb2 := g.join(b)
	check(t, len(items(b.do("ListSchedules", interval(now)), "schedules")), 0)
	b.expect("EPOCH_STALE", "GetActivity", with(sb, obj{"activity_id": id}))
	b.do("JoinActivity", operation(with(sb2, with(join, obj{"expected_version": 2}))))
	g.act(c, "leave", c)
	// Replay all earlier events twice after rejoining. Neither an old leave
	// nor a delayed calendar notification may restore or erase new membership.
	pump(t, f, "group")
	check(t, one(t, b.do("ListSchedules", interval(now)), "schedules")["membership_epoch"], sb2["membership_epoch"])
	runDue(t, f, now+30*minute)
	runDue(t, f, now+31*minute)
	check(t, len(notifications(b, "reminder")), 1)
	check(t, len(notifications(c, "reminder")), 0)
	check(t, notifications(c, "activity_rescheduled")[0]["unavailable"], true)
	a.do("UpdateActivity", operation(with(sa, obj{"activity_id": id, "expected_version": 2, "appointment": appointment(now+120*minute, "版本三")})))
	a.do("CancelActivity", operation(with(sa, obj{"activity_id": id, "expected_version": 3})))
	runDue(t, f, now+90*minute)
	check(t, len(notifications(b, "reminder")), 1)
	data, _ := json.Marshal(notifications(b, "reminder"))
	if strings.Contains(string(data), "版本") {
		t.Fatal("notification exposed appointment data")
	}
}

func TestCalendarOrganizerExitAndDissolution(t *testing.T) {
	f := start(t, false)
	owner, organizer, member := f.register(), f.register(), f.register()
	g := owner.create()
	sa, sb, sc := g.scope(owner), g.join(organizer), g.join(member)
	now := p.Now() + minute*70
	id := organizer.do("CreateActivity", operation(with(sb, obj{"appointment": appointment(now, "比赛")})))["schedule_id"]
	update := operation(with(sa, obj{"activity_id": id, "expected_version": 1, "appointment": appointment(now+minute, "群主接管")}))
	owner.expect("FORBIDDEN", "UpdateActivity", update)
	member.do("JoinActivity", operation(with(sc, obj{"activity_id": id, "expected_version": 1})))
	g.act(organizer, "leave", organizer)
	sb2 := g.join(organizer)
	organizer.expect("FORBIDDEN", "UpdateActivity", operation(with(update, sb2)))
	check(t, owner.do("UpdateActivity", update)["organizer_id"], owner.uid)
	g.act(owner, "dissolve", owner)
	member.expect("NOT_MEMBER", "GetActivity", with(sc, obj{"activity_id": id}))
	check(t, len(items(member.do("ListSchedules", interval(now)), "schedules")), 0)
	if f.app != nil {
		pump(t, f, "group")
		var row calendar.Entry
		if err := f.app.DB["calendar"].Where(p.Fields{"entry_id": id}).Take(&row).Error; err != nil {
			t.Fatal(err)
		}
		check(t, row.EntryStatus, "cancelled")
	}
}

func TestCalendarLostCardReplyAndRetry(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a := f.register()
	g := a.create()
	sa := g.scope(a)
	db := f.app.DB["calendar"]
	restore := failUpdate(t, db, calendar.Entry{}.TableName(), "card_mid", func(any) bool { return true })
	create := operation(with(sa, obj{"appointment": appointment(p.Now()+minute, "可恢复")}))
	card := a.do("CreateActivity", create)
	check(t, card["status"], "publishing")
	mid := one(t, a.do("GetHistory", sa), "messages")["message_id"]
	restore()
	if err := db.Model(&calendar.Entry{}).Where(p.Fields{"entry_id": card["schedule_id"]}).Update("retry_at", 0).Error; err != nil {
		t.Fatal(err)
	}
	if err := f.app.Calendar.RecoverCards(context.Background()); err != nil {
		t.Fatal(err)
	}
	check(t, a.do("CreateActivity", create)["card_message_id"], mid)
	check(t, len(items(a.do("GetHistory", sa), "messages")), 1)
}

func TestCalendarOfflineReminder(t *testing.T) {
	f := start(t, true)
	a := f.register()
	id := a.do("CreateSchedule", operation(obj{"appointment": appointment(p.Now()+45*1000, "不应推送正文"), "preferences": obj{"remind": true, "minutes_before": 1}}))["schedule"].(obj)["schedule_id"]
	n := awaitNotice(t, a.desktop(), "reminder")
	check(t, n["schedule_id"], id)
	check(t, n["unavailable"], false)
	check(t, a.do("GetSchedule", obj{"schedule_id": id})["reminder_time"], 0)
}

func TestCalendarNoteEditDoesNotResend(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b := f.register(), f.register()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	at := p.Now() + 60*minute
	pref := obj{"remind": true, "minutes_before": 10}
	when := appointment(at, "个人")
	id := b.do("CreateSchedule", operation(obj{"appointment": when, "preferences": pref}))["schedule"].(obj)["schedule_id"]
	activity := a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(at+60*minute, "群活动")})))
	ref := with(sb, obj{"activity_id": activity["schedule_id"]})
	join := operation(with(ref, obj{"preferences": pref, "expected_version": 1}))
	b.do("JoinActivity", join)
	runDue(t, f, at+51*minute)
	check(t, len(notifications(b, "reminder")), 2)
	changed := with(pref, obj{"note": "仅修改备注"})
	b.do("UpdateSchedule", operation(obj{"schedule_id": id, "appointment": when, "preferences": changed, "expected_version": 1}))
	b.do("SetActivityPreferences", operation(with(ref, obj{"expected_version": 1, "participation_version": 1, "preferences": changed})))
	runDue(t, f, at+52*minute)
	check(t, len(notifications(b, "reminder")), 2)
	a.do("UpdateActivity", operation(with(sa, obj{"activity_id": activity["schedule_id"], "expected_version": 1, "appointment": appointment(at+30*minute, "碰到个人日程")})))
	page := b.do("ListSchedules", with(interval(at), obj{"limit": 1}))
	check(t, items(one(t, page, "schedules"), "conflict_ids")[0], activity["schedule_id"])
}

func TestCalendarReminderRechecksWithoutProjection(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	owner, leaver, disabled, ended := f.register(), f.register(), f.register(), f.register()
	g := owner.create()
	sa, sb := g.scope(owner), g.join(leaver)
	at := p.Now() + 180*minute
	prefs := obj{"remind": true, "minutes_before": 10}
	id := owner.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(at, "已经退群")})))["schedule_id"]
	leaver.do("JoinActivity", operation(with(sb, obj{"activity_id": id, "expected_version": 1, "preferences": prefs})))
	disabled.do("CreateSchedule", operation(obj{"appointment": appointment(at, "已停用"), "preferences": prefs}))
	ended.do("CreateSchedule", operation(obj{"appointment": appointment(at-120*minute, "已结束"), "preferences": prefs}))
	g.act(leaver, "leave", leaver)

	if err := f.app.Auth.SetEnabled(t.Context(), disabled.uid, false); err != nil {
		t.Fatal(err)
	}
	// Deliberately leave the group outbox untouched until all jobs run.
	runDue(t, f, at)
	if err := f.app.Auth.SetEnabled(t.Context(), disabled.uid, true); err != nil {
		t.Fatal(err)
	}
	disabled = disabled.login("Login", disabled.account, "phone")
	var pending int64
	if err := f.app.DB["calendar"].Model(&calendar.Participant{}).Where(p.Ne("due_at", 0)).Count(&pending).Error; err != nil {
		t.Fatal(err)
	}
	check(t, pending, 0)
	for _, d := range []device{leaver, disabled, ended} {
		check(t, len(notifications(d, "reminder")), 0)
	}
}

func TestCalendarJoinDuringReschedule(t *testing.T) {
	f := start(t, false)
	a, b := f.register(), f.register()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	at := p.Now() + 120*minute
	card := a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(at, "开场")})))
	ref := obj{"activity_id": card["schedule_id"], "expected_version": 1}
	update := operation(with(sa, with(ref, obj{"appointment": appointment(at+90*minute, "延后")})))
	join := operation(with(sb, with(ref, obj{"preferences": obj{"remind": true, "minutes_before": 10, "note": "个人备注"}})))
	updateDone := make(chan answer, 1)
	go func() { updateDone <- a.request("UpdateActivity", update) }()
	joined := b.viaGateway(1).request("JoinActivity", join)
	check(t, requireOK(t, <-updateDone)["version"], 2)
	switch joined.code {
	case "OK":
		if joined.err != nil {
			t.Fatal(joined.err)
		}
	case "VERSION_CONFLICT":
		check(t, len(items(b.do("ListSchedules", interval(at)), "schedules")), 0)
		b.do("JoinActivity", operation(with(join, obj{"expected_version": 2})))
	default:
		t.Fatalf("join response %s: %v", joined.code, joined.err)
	}
	s := one(t, b.do("ListSchedules", interval(at)), "schedules")
	check(t, s["version"], 2)
	check(t, s["appointment"].(obj)["start_time"], at+90*minute)
	check(t, s["reminder_time"], at+80*minute)
	check(t, s["preferences"].(obj)["note"], "个人备注")
}
