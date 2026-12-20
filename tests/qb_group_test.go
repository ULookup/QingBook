package tests

import (
	"encoding/json"
	"strings"
	"testing"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
	"qingbook/internal/services/group"
)

func TestQB09AckProgressAndNudge(t *testing.T) {
	f := start(t, true)
	owner, b, c, d := f.register(), f.register(), f.register(), f.register()
	g := owner.create()
	sa, sb, sc := g.scope(owner), g.join(b), g.join(c)
	pc := b.desktop()
	announce := func(text string) {
		payload := with(g.change(owner, "announce", owner), obj{"announcement": text, "require_ack": true, "ack_deadline": p.Now() + 3*24*60*minute})
		owner.do("ChangeMember", payload)
		owner.do("ChangeMember", payload)
	}
	announce("请注意调整后的集合点")
	alert := awaitNotice(t, b, "announcement_ack")
	check(t, alert["conversation_id"], g.id)
	b.do("MarkNotificationsRead", obj{"notification_ids": []string{alert["notification_id"].(string)}})
	check(t, b.do("GetAnnouncementAck", sb)["my_state"], "pending")
	check(t, b.do("GetAnnouncementAck", sb)["progress"], nil)
	read := func() obj { return owner.do("GetAnnouncementAck", sa)["progress"].(obj) }
	check(t, read()["target_count"], 2)
	check(t, read()["acknowledged_count"], 0)
	version := owner.do("GetAnnouncementAck", sa)["version"]
	cmd := operation(with(sb, obj{"version": version}))
	b.expect("FORBIDDEN", "NudgeAnnouncement", cmd)
	g.act(owner, "mute", b)
	results := race(func() answer { return b.request("AcknowledgeAnnouncement", cmd) }, func() answer { return pc.request("AcknowledgeAnnouncement", operation(cmd)) })
	for _, r := range results {
		check(t, requireOK(t, r)["my_state"], "acknowledged")
	}
	check(t, read()["acknowledged_count"], 1)
	check(t, one(t, b.do("ListNotifications", nil), "notifications")["unavailable"], true)
	g.act(owner, "promote", c)
	check(t, read()["pending_count"], 1)
	req := operation(with(sa, obj{"version": version}))
	concurrent := race(func() answer { return owner.request("NudgeAnnouncement", req) }, func() answer { return c.request("NudgeAnnouncement", operation(with(sc, obj{"version": version}))) })
	if concurrent[0].code == "OK" {
		owner.do("NudgeAnnouncement", req)
		check(t, concurrent[1].code, "RATE_LIMITED")
	} else {
		check(t, concurrent[0].code, "RATE_LIMITED")
		requireOK(t, concurrent[1])
	}
	check(t, read()["nudge_count"], 1)
	g.act(b, "leave", b)
	check(t, read()["target_count"], 1)
	check(t, read()["acknowledged_count"], 0)
	newScope := g.join(b)
	b.expect("EPOCH_STALE", "AcknowledgeAnnouncement", cmd)
	check(t, b.do("GetAnnouncementAck", newScope)["my_state"], "not_required")
	sd := g.join(d)
	check(t, d.do("GetAnnouncementAck", sd)["my_state"], "not_required")
	check(t, read()["target_count"], 1)
	owner.expect("VERSION_CONFLICT", "ChangeMember", with(g.change(owner, "announce", owner), obj{"announcement": "旧客户端"}))
	announce("集合点再次调整")
	b.expect("VERSION_CONFLICT", "AcknowledgeAnnouncement", operation(with(newScope, obj{"version": version})))
	check(t, read()["target_count"], 3)
	check(t, read()["acknowledged_count"], 0)
	owner.do("ChangeMember", with(g.change(owner, "announce", owner), obj{"replace_ack": true}))
	check(t, c.do("GetAnnouncementAck", sc)["status"], "none")
}

func createQBLink(scope obj) obj {
	return operation(with(scope, obj{"expires_at": p.Now() + 30*minute, "public_intro": "周末阅读活动", "acknowledge_history": true}))
}
func applyQBEntry(preview obj) obj {
	return operation(obj{"entry_ref": preview["entry_ref"], "source_version": preview["source_version"], "acknowledge_history": true})
}
func qbApprove(g team, d device, request obj) obj {
	return with(g.change(g.owner, "approve", d), obj{"join_request_id": request["join_request_id"]})
}
func requirePrivateEntry(t *testing.T, resp obj, private ...string) {
	t.Helper()
	data, _ := json.Marshal(resp)
	for _, v := range private {
		if v != "" && strings.Contains(string(data), v) {
			t.Fatalf("private data returned in %s", data)
		}
	}
}

func TestQB19RestrictedApplications(t *testing.T) {
	f := start(t, false)
	a, b, c := f.register(), f.register(), f.register()
	g := a.create()
	sa := g.scope(a)
	a.send(sa, "原群历史")
	a.do("ChangeMember", with(g.change(a, "entry_only", a), obj{"entry_only": true}))
	b.expect("FORBIDDEN", "ChangeMember", g.change(b, "apply", b))
	build := createQBLink(sa)
	a.expect("INVALID_ARGUMENT", "CreateJoinLink", with(build, obj{"public_intro": "群号 " + g.id}))
	link := a.do("CreateJoinLink", build)
	replay := a.do("CreateJoinLink", build)
	check(t, replay["link_id"], link["link_id"])
	check(t, replay["secret"], "")
	check(t, one(t, a.do("ListJoinLinks", sa), "items")["secret"], "")
	secret := obj{"secret": link["secret"]}
	preview := b.do("ResolveJoinLink", secret)
	requirePrivateEntry(t, preview, g.id, a.uid)
	check(t, preview["my_state"], "eligible")
	if preview["history_notice"] == "" {
		t.Fatal("missing history notice")
	}
	apply := applyQBEntry(preview)
	c.expect("NOT_FOUND", "ApplyFromEntry", apply)
	b.expect("NOT_FOUND", "ApplyFromEntry", operation(with(apply, obj{"source_version": 20})))
	b.expect("INVALID_ARGUMENT", "ApplyFromEntry", operation(with(apply, obj{"acknowledge_history": false})))
	pending := b.do("ApplyFromEntry", apply)
	requirePrivateEntry(t, pending, g.id, a.uid)
	check(t, pending["my_state"], "pending")
	check(t, b.do("ApplyFromEntry", apply)["join_request_id"], pending["join_request_id"])
	check(t, b.do("ResolveJoinLink", secret)["my_state"], "pending")
	check(t, len(items(b.do("ListGroups", nil), "groups")), 0)
	check(t, one(t, b.do("ListMyEntryRequests", nil), "items")["conversation_id"], "")
	check(t, one(t, a.do("ListEntryRequests", sa), "items")["applicant_id"], b.uid)
	c.expect("NOT_FOUND", "GetEntryRequest", obj{"join_request_id": pending["join_request_id"]})
	a.expect("VERSION_CONFLICT", "ChangeMember", g.change(a, "approve", b))
	approve := qbApprove(g, b, pending)
	a.do("ChangeMember", approve)
	a.do("ChangeMember", approve)
	state := b.do("GetEntryRequest", obj{"join_request_id": pending["join_request_id"]})
	check(t, state["my_state"], "approved")
	check(t, state["conversation_id"], g.id)
	check(t, b.overview(g.id)["unread"], 0)
	check(t, one(t, b.do("GetHistory", g.scope(b)), "messages")["text"], "原群历史")
	b.expect("FORBIDDEN", "CreateJoinLink", createQBLink(g.scope(b)))
	g.act(b, "leave", b)
	check(t, b.do("ApplyFromEntry", apply)["conversation_id"], "")
}

func TestQB19RevokeTransferAndLimits(t *testing.T) {
	f := start(t, false, func(c *app.Config) { c.MaxMembers = 3 })
	a, b, c, d := f.register(), f.register(), f.register(), f.register()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	g.act(a, "promote", b)
	link := b.do("CreateJoinLink", createQBLink(sb))
	secret := obj{"secret": link["secret"]}
	fromC := applyQBEntry(c.do("ResolveJoinLink", secret))
	fromD := applyQBEntry(d.do("ResolveJoinLink", secret))
	pending := c.do("ApplyFromEntry", fromC)
	g.act(a, "demote", b)
	g.act(a, "promote", b)
	d.expect("NOT_FOUND", "ApplyFromEntry", fromD)
	c.expect("NOT_FOUND", "ResolveJoinLink", secret)
	a.expect("VERSION_CONFLICT", "ChangeMember", qbApprove(g, c, pending))
	check(t, c.do("GetEntryRequest", obj{"join_request_id": pending["join_request_id"]})["my_state"], "invalid")
	link = a.do("CreateJoinLink", createQBLink(sa))
	secret = obj{"secret": link["secret"]}
	next := a.do("ListJoinLinks", with(sa, obj{"limit": 1}))["next"]
	other := a.create()
	a.expect("INVALID_ARGUMENT", "ListJoinLinks", with(other.scope(a), obj{"cursor": next}))
	a.expect("NOT_FOUND", "RevokeJoinLink", operation(with(other.scope(a), obj{"link_id": link["link_id"], "version": 1})))
	pending = c.do("ApplyFromEntry", applyQBEntry(c.do("ResolveJoinLink", secret)))
	old := applyQBEntry(d.do("ResolveJoinLink", secret))
	revoke := operation(with(sa, obj{"link_id": link["link_id"], "version": 1}))
	check(t, b.do("ListJoinLinks", sb)["items"].([]any)[0].(obj)["secret"], "")
	check(t, a.do("RevokeJoinLink", revoke)["status"], "revoked")
	a.do("RevokeJoinLink", revoke)
	d.expect("NOT_FOUND", "ApplyFromEntry", old)
	a.expect("VERSION_CONFLICT", "ChangeMember", qbApprove(g, c, pending))
	link = a.do("CreateJoinLink", createQBLink(sa))
	secret = obj{"secret": link["secret"]}
	pending = c.do("ApplyFromEntry", applyQBEntry(c.do("ResolveJoinLink", secret)))
	reqD := d.do("ApplyFromEntry", applyQBEntry(d.do("ResolveJoinLink", secret)))
	a.do("ChangeMember", qbApprove(g, c, pending))
	a.expect("GROUP_FULL", "ChangeMember", qbApprove(g, d, reqD))
	check(t, d.do("WithdrawEntryRequest", operation(obj{"join_request_id": reqD["join_request_id"]}))["my_state"], "withdrawn")
	a.do("ChangeContact", operation(obj{"user_id": d.uid, "action": "block"}))
	d.expect("NOT_FOUND", "ResolveJoinLink", secret)
}

func TestQB19ExpiredBetweenPreviewAndSubmit(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b := f.register(), f.register()
	g := a.create()
	link := a.do("CreateJoinLink", createQBLink(g.scope(a)))
	secret := obj{"secret": link["secret"]}
	form := applyQBEntry(b.do("ResolveJoinLink", secret))
	if err := f.app.DB["group"].Model(&group.JoinLink{}).Where(p.Fields{"link_id": link["link_id"]}).Update("expiry", p.Now()).Error; err != nil {
		t.Fatal(err)
	}
	b.expect("NOT_FOUND", "ApplyFromEntry", form)
	b.expect("NOT_FOUND", "ResolveJoinLink", secret)
	check(t, len(items(b.do("ListMyEntryRequests", nil), "items")), 0)
}

func TestQB09DeadlineFreezesTargets(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b, c := f.register(), f.register(), f.register()
	g := a.create()
	sa, sb, sc := g.scope(a), g.join(b), g.join(c)
	a.do("ChangeMember", with(g.change(a, "announce", a), obj{"announcement": "活动时间更新", "require_ack": true, "ack_deadline": p.Now() + minute}))
	version := a.do("GetAnnouncementAck", sa)["version"]
	b.do("AcknowledgeAnnouncement", operation(with(sb, obj{"version": version})))
	if err := f.app.DB["group"].Model(&group.AnnouncementRound{}).Where(p.Fields{"cid": g.id}).Update("deadline", p.Now()).Error; err != nil {
		t.Fatal(err)
	}
	c.expect("VERSION_CONFLICT", "AcknowledgeAnnouncement", operation(with(sc, obj{"version": version})))
	a.expect("VERSION_CONFLICT", "NudgeAnnouncement", operation(with(sa, obj{"version": version})))
	check(t, c.do("GetAnnouncementAck", sc)["my_state"], "expired")
	g.act(b, "leave", b)
	check(t, b.do("GetAnnouncementAck", g.join(b))["my_state"], "not_required")
	status := a.do("GetAnnouncementAck", sa)
	check(t, status["status"], "closed")
	progress := status["progress"].(obj)
	check(t, progress["acknowledged_count"], 1)
	check(t, progress["target_count"], 2)
	check(t, progress["next_nudge_at"], 0)
}

func TestQB19DecisionRaces(t *testing.T) {
	f := start(t, false)
	a, b := f.register(), f.register()
	pc := b.desktop()
	g := a.create()
	sa := g.scope(a)
	link := a.do("CreateJoinLink", createQBLink(sa))
	preview := b.do("ResolveJoinLink", obj{"secret": link["secret"]})
	form := applyQBEntry(preview)
	applied := race(func() answer { return b.request("ApplyFromEntry", form) }, func() answer { return pc.request("ApplyFromEntry", form) }, func() answer { return pc.request("ApplyFromEntry", operation(form)) })
	req := requireOK(t, applied[0])
	for _, other := range applied[1:] {
		check(t, requireOK(t, other)["join_request_id"], req["join_request_id"])
	}
	check(t, one(t, a.do("ListJoinLinks", sa), "items")["request_count"], 1)
	approve := qbApprove(g, b, req)
	withdraw := operation(obj{"join_request_id": req["join_request_id"]})
	results := race(func() answer { return a.request("ChangeMember", approve) }, func() answer { return b.request("WithdrawEntryRequest", withdraw) })
	state := b.do("ApplyFromEntry", operation(form))
	if results[0].code == "OK" {
		check(t, results[1].code, "VERSION_CONFLICT")
		check(t, state["my_state"], "approved")
		check(t, state["conversation_id"], g.id)
	} else {
		check(t, results[0].code, "VERSION_CONFLICT")
		requireOK(t, results[1])
		check(t, state["my_state"], "withdrawn")
		check(t, state["conversation_id"], "")
	}
	check(t, len(items(a.do("ListEntryRequests", sa), "items")), 0)
	check(t, one(t, b.do("ListMyEntryRequests", nil), "items")["join_request_id"], req["join_request_id"])
}
