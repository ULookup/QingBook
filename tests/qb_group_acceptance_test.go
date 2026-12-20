package tests

import (
	"strconv"
	"testing"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
	"qingbook/internal/services/group"
)

func TestQB09AcceptanceDelayedNudge(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b, c := f.register(), f.register(), f.register()
	g := a.create()
	sa, sb, sc := g.scope(a), g.join(b), g.join(c)
	g.act(a, "promote", c)
	a.do("ChangeMember", with(g.change(a, "announce", a), obj{
		"require_ack": true, "announcement": "集合点改到南门", "ack_deadline": p.Now() + 3*24*60*minute,
	}))
	pump(t, f, "group")
	original := one(t, b.do("ListNotifications", nil), "notifications")
	version := b.do("GetAnnouncementAck", sb)["version"]
	action := func(scope obj) obj { return operation(with(scope, obj{"version": version})) }
	first := action(sa)
	started := p.Now()
	nudge := a.do("NudgeAnnouncement", first)
	next, err := strconv.ParseInt(nudge["progress"].(obj)["next_nudge_at"].(string), 10, 64)
	if err != nil || next < started+24*60*minute || next > p.Now()+24*60*minute {
		t.Fatalf("unexpected cooldown %d (%v)", next, err)
	}
	c.expect("RATE_LIMITED", "NudgeAnnouncement", action(sc))
	b.do("AcknowledgeAnnouncement", action(sb))
	pump(t, f, "group")
	for _, n := range notifications(b, "announcement_ack") {
		check(t, n["unavailable"], true)
		check(t, n["conversation_id"], "")
	}
	unread := items(b.do("ListNotifications", obj{"unread_only": true}), "notifications")
	check(t, len(unread), 1)
	check(t, unread[0].(obj)["notification_id"], original["notification_id"])
	waiting := notifications(c, "announcement_ack")
	check(t, len(waiting), 2)
	for _, n := range waiting {
		check(t, n["unavailable"], false)
	}
	a.do("ChangeMember", with(g.change(a, "announce", a), obj{"replace_ack": true}))
	check(t, a.do("NudgeAnnouncement", first)["status"], "none")
	a.expect("VERSION_CONFLICT", "NudgeAnnouncement", action(sa))
	c.expect("VERSION_CONFLICT", "AcknowledgeAnnouncement", action(sc))
	pump(t, f, "group")
	old := notifications(c, "announcement_ack")
	check(t, len(old), 2)
	for _, n := range old {
		check(t, n["unavailable"], true)
		check(t, n["conversation_id"], "")
	}
}

func TestQB09AcceptanceNudgeRetry(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b, c := f.register(), f.register(), f.register()
	g := a.create()
	g.join(b)
	g.join(c)
	a.do("ChangeMember", with(g.change(a, "announce", a), obj{
		"require_ack": true, "announcement": "到场确认", "ack_deadline": p.Now() + minute,
	}))
	pump(t, f, "group")
	v := one(t, c.do("ListNotifications", nil), "notifications")["version"].(string)
	version, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	b.expect("INVALID_ARGUMENT", "FilterAnnouncementNudges", obj{"conversation_id": g.id, "version": version, "user_ids": []string{c.uid}})
	e := p.Event{ID: p.ID("ev"), Kind: "notification.requested", Notice: "announcement_ack", Change: "announcement_nudge", Reference: g.id, Version: version, Users: []string{b.uid, c.uid}, Time: p.Now()}
	restore := failReads(t, f.app.DB["group"], group.AckTarget{})
	if err = f.app.Space.Project(t.Context(), e); err == nil {
		t.Fatal("projection acknowledged a failed target check")
	}
	restore()
	check(t, len(notifications(c, "announcement_ack")), 1)
	g.act(b, "leave", b)
	g.join(b)
	deliver := func() {
		t.Helper()
		if err := f.app.Space.Project(t.Context(), e); err != nil {
			t.Fatal(err)
		}
	}
	deliver()
	deliver()
	check(t, len(notifications(b, "announcement_ack")), 1)
	check(t, len(notifications(c, "announcement_ack")), 2)
	if err := f.app.DB["group"].Model(&group.AnnouncementRound{}).Where(p.Fields{"cid": g.id}).Update("deadline", p.Now()).Error; err != nil {
		t.Fatal(err)
	}
	e.ID = p.ID("ev")
	deliver()
	check(t, len(notifications(c, "announcement_ack")), 2)
	a.do("ChangeMember", with(g.change(a, "announce", a), obj{
		"require_ack": true, "announcement": "第二轮确认", "ack_deadline": p.Now() + minute,
	}))
	e.ID = p.ID("ev")
	deliver()
	check(t, len(notifications(c, "announcement_ack")), 2)
}

func TestQB16AcceptanceVisibilityAndApproval(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b, c, d, e := f.register(), f.register(), f.register(), f.register(), f.register()
	g := a.create()
	sa, sc := g.scope(a), g.join(c)
	g.join(d)
	g.act(a, "promote", c)
	a.do("ChangeMember", with(g.change(a, "entry_only", a), obj{"entry_only": true}))
	a.send(sa, "未公开群历史")
	startAt := p.Now() + 60*minute
	id := a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(startAt, "私有活动信息")})))["schedule_id"].(string)
	c.do("JoinActivity", operation(with(sc, obj{"activity_id": id, "expected_version": 1})))
	published := publishQBRecruitment(t, a, sa, id)
	post := obj{"post_id": published["post_id"]}
	repost := b.do("CreatePost", operation(obj{"visibility": "public", "text": "转发招募", "repost_id": post["post_id"]}))
	check(t, repost["original"].(obj)["post_id"], post["post_id"])
	search := b.do("SearchPosts", obj{"query": "公开招募"})
	check(t, one(t, search, "posts")["post_id"], post["post_id"])
	preview := b.do("GetRecruitment", post)
	check(t, preview["my_state"], "eligible")
	for _, view := range []obj{b.do("GetPost", post), repost, search, preview} {
		requirePrivateEntry(t, view, g.id, c.uid, d.uid, id, "未公开群历史", "私有活动信息", "体育场", "周末球赛")
	}
	restricted := applyQBEntry(e.do("GetRecruitment", post))
	a.do("ChangeContact", operation(obj{"user_id": e.uid, "action": "block"}))
	e.expect("NOT_FOUND", "ApplyFromEntry", restricted)
	check(t, len(items(e.do("ListMyEntryRequests", nil), "items")), 0)
	b.expect("FORBIDDEN", "ChangeMember", g.change(b, "apply", b))
	req := b.do("ApplyFromEntry", applyQBEntry(preview))
	ref := obj{"join_request_id": req["join_request_id"]}
	d.expect("FORBIDDEN", "ChangeMember", with(g.change(d, "approve", b), ref))
	pump(t, f, "group")
	pump(t, f, "space")
	for _, view := range []obj{req, b.do("GetEntryRequest", ref), b.do("ListMyEntryRequests", nil), b.do("ListNotifications", nil)} {
		requirePrivateEntry(t, view, g.id, id, "未公开群历史")
	}
	check(t, len(items(b.do("SyncOverview", nil), "conversations")), 0)
	check(t, one(t, c.do("ListEntryRequests", sc), "items")["join_request_id"], ref["join_request_id"])
	c.do("ChangeMember", with(g.change(c, "approve", b), ref))
	sb := g.scope(b)
	found := false
	for _, message := range items(b.do("GetHistory", sb), "messages") {
		if message.(obj)["text"] == "未公开群历史" {
			found = true
		}
	}
	check(t, found, true)
	check(t, b.overview(g.id)["unread"], 0)
	check(t, b.do("GetEntryRequest", ref)["activity_id"], id)
	check(t, len(items(b.do("ListSchedules", interval(startAt)), "schedules")), 0)
	b.do("JoinActivity", operation(with(sb, obj{"activity_id": id, "expected_version": 1})))
	check(t, len(items(b.do("ListSchedules", interval(startAt)), "schedules")), 1)
}

func TestQB16AcceptanceCapacityAndDeletion(t *testing.T) {
	f := start(t, false, func(config *app.Config) { config.MaxMembers = 2 })
	a, b, c, d := f.register(), f.register(), f.register(), f.register()
	g := a.create()
	sa := g.scope(a)
	startAt := p.Now() + 60*minute
	id := a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(startAt, "名额已满"), "capacity": 1, "signup_deadline": startAt - minute})))["schedule_id"]
	join := obj{"activity_id": id, "expected_version": 1}
	a.do("JoinActivity", operation(with(sa, join)))
	post := obj{"post_id": publishQBRecruitment(t, a, sa, id)["post_id"]}
	old := applyQBEntry(d.do("GetRecruitment", post))
	req := c.do("ApplyFromEntry", applyQBEntry(c.do("GetRecruitment", post)))
	a.do("DeletePost", operation(with(post, obj{"expected_version": 1})))
	d.expect("NOT_FOUND", "ApplyFromEntry", old)
	a.expect("VERSION_CONFLICT", "ChangeMember", qbApprove(g, c, req))
	post = obj{"post_id": publishQBRecruitment(t, a, sa, id)["post_id"]}
	rb := b.do("ApplyFromEntry", applyQBEntry(b.do("GetRecruitment", post)))
	rc := c.do("ApplyFromEntry", applyQBEntry(c.do("GetRecruitment", post)))
	a.do("ChangeMember", qbApprove(g, b, rb))
	a.expect("GROUP_FULL", "ChangeMember", qbApprove(g, c, rc))
	check(t, len(items(c.do("ListGroups", nil), "groups")), 0)
	sb := g.scope(b)
	card := b.do("GetActivity", with(sb, obj{"activity_id": id}))
	check(t, card["joined"], false)
	check(t, card["reserved_count"], 0)
	check(t, card["my_queue"], "")
	b.expect("CAPACITY_FULL", "JoinActivity", operation(with(sb, join)))
	check(t, b.do("SetWaitlist", operation(with(sb, with(join, obj{"enabled": true}))))["my_queue"], "waiting")
	check(t, len(items(b.do("ListSchedules", interval(startAt)), "schedules")), 0)
	a.do("DeletePost", operation(with(post, obj{"expected_version": 1})))
	check(t, b.do("GetActivity", with(sb, obj{"activity_id": id}))["my_queue"], "waiting")
	a.expect("VERSION_CONFLICT", "ChangeMember", qbApprove(g, c, rc))
}

func TestQB19AcceptanceJoinAndRevoke(t *testing.T) {
	f := start(t, false)
	a, b, c := f.register(), f.register(), f.register()
	g := a.create()
	sc := g.join(c)
	g.act(a, "promote", c)
	build := createQBLink(sc)
	original := c.do("CreateJoinLink", build)
	secret := obj{"secret": original["secret"]}
	guest := device{fixture: f}
	guest.expect("UNAUTHENTICATED", "ResolveJoinLink", secret)
	replayed := c.do("CreateJoinLink", build)
	check(t, replayed["secret"], "")
	listed := one(t, c.do("ListJoinLinks", sc), "items")
	check(t, listed["link_id"], replayed["link_id"])
	check(t, listed["secret"], "")
	revoke := func(link obj) {
		c.do("RevokeJoinLink", operation(with(sc, obj{"link_id": link["link_id"], "version": link["version"]})))
	}
	stale := applyQBEntry(b.do("ResolveJoinLink", secret))
	revoke(replayed)
	b.expect("NOT_FOUND", "ResolveJoinLink", secret)
	b.expect("NOT_FOUND", "ApplyFromEntry", stale)
	check(t, len(items(b.do("ListMyEntryRequests", nil), "items")), 0)
	fresh := c.do("CreateJoinLink", createQBLink(sc))
	next := obj{"secret": fresh["secret"]}
	pc := b.desktop()
	preview := b.do("ResolveJoinLink", next)
	if preview["history_notice"] == "" {
		t.Fatal("history notice missing")
	}
	requirePrivateEntry(t, preview, g.id, a.uid, c.uid, fresh["secret"].(string))
	phoneForm, pcForm := applyQBEntry(preview), applyQBEntry(pc.do("ResolveJoinLink", next))
	res := race(func() answer { return b.request("ApplyFromEntry", phoneForm) }, func() answer { return pc.request("ApplyFromEntry", pcForm) })
	req := requireOK(t, res[0])
	check(t, requireOK(t, res[1])["join_request_id"], req["join_request_id"])
	check(t, len(items(b.do("ListGroups", nil), "groups")), 0)
	check(t, len(items(c.do("ListEntryRequests", sc), "items")), 1)
	ref := obj{"join_request_id": req["join_request_id"]}
	c.do("ChangeMember", with(g.change(c, "approve", b), ref))
	revoke(fresh)
	check(t, b.do("GetEntryRequest", ref)["conversation_id"], g.id)
	check(t, one(t, b.do("ListGroups", nil), "groups")["conversation_id"], g.id)
	audit := c.do("GroupAudit", sc)
	requirePrivateEntry(t, audit, original["secret"].(string), fresh["secret"].(string))
	counts := map[string]int{}
	for _, raw := range items(audit, "items") {
		row := raw.(obj)
		if row["target_id"] == original["link_id"] || row["target_id"] == fresh["link_id"] {
			counts[row["action"].(string)]++
		}
	}
	check(t, counts["link_create"], 2)
	check(t, counts["link_revoke"], 2)
}

func TestQB09AcceptanceReadAndAck(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b, c, d := f.register(), f.register(), f.register(), f.register()
	g := a.create()
	sa, sb, sc := g.scope(a), g.join(b), g.join(c)
	a.do("ChangeMember", with(g.change(a, "announce", a), obj{"announcement": "山顶集合", "require_ack": true, "ack_deadline": p.Now() + minute}))
	pump(t, f, "group")
	n := one(t, b.do("ListNotifications", nil), "notifications")
	check(t, b.do("GetAnnouncementAck", sb)["announcement"], "山顶集合")
	b.do("MarkNotificationsRead", obj{"notification_ids": []string{n["notification_id"].(string)}})
	pc := c.desktop()
	cmd := with(sc, obj{"version": n["version"]})
	answers := race(func() answer { return c.request("AcknowledgeAnnouncement", operation(cmd)) }, func() answer { return pc.request("AcknowledgeAnnouncement", operation(cmd)) })
	for _, r := range answers {
		check(t, requireOK(t, r)["my_state"], "acknowledged")
	}
	check(t, b.do("GetAnnouncementAck", sb)["my_state"], "pending")
	g.act(a, "promote", c)
	status := a.do("GetAnnouncementAck", sa)
	check(t, status["version"], n["version"])
	progress := status["progress"].(obj)
	check(t, progress["target_count"], 2)
	check(t, progress["acknowledged_count"], 1)
	check(t, progress["pending_count"], 1)
	g.act(c, "leave", c)
	for _, who := range []device{c, d} {
		m := who.do("GetAnnouncementAck", g.join(who))
		check(t, m["my_state"], "not_required")
		check(t, m["announcement"], "山顶集合")
	}
	pump(t, f, "group")
	check(t, len(notifications(d, "announcement_ack")), 0)
}
