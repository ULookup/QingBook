package tests

import (
	"testing"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
	"qingbook/internal/services/user"
)

type team struct {
	owner device
	id    string
}

func (d device) create() team {
	g := d.do("CreateGroup", operation(obj{"name": "周末球赛"}))
	return team{d, g["conversation_id"].(string)}
}
func (g team) state(d device) obj { return d.do("GetGroup", obj{"conversation_id": g.id}) }
func (g team) scope(d device) obj {
	info := g.state(d)
	for _, v := range items(info, "members") {
		member := v.(obj)
		if member["user_id"] == d.uid {
			return obj{"conversation_id": g.id, "membership_epoch": member["membership_epoch"]}
		}
	}
	return obj{"conversation_id": g.id}
}

func (g team) change(d device, action string, target device) obj {
	return operation(with(g.scope(d), obj{"expected_version": g.state(d)["member_version"], "action": action, "user_id": target.uid}))
}

func (g team) act(d device, action string, target device) obj {
	d.t.Helper()
	return d.do("ChangeMember", g.change(d, action, target))
}

func (g team) join(d device) obj {
	d.t.Helper()
	g.act(d, "apply", d)
	g.act(g.owner, "approve", d)
	return g.scope(d)
}

func TestGroupHistoryReadersAndReentry(t *testing.T) {
	f := start(t, false)
	a, b, c, d := f.register(), f.register(), f.register(), f.register()
	g := a.create()
	sa := g.scope(a)
	sb := g.join(b)
	m := a.send(sa, "入群前的历史")
	m2 := a.send(sa, "保留这条")
	b.viewed(sb, m)
	b.viewed(sb, m)
	a.viewed(sa, m)
	check(t, a.readers(sa, m)["count"], 1)
	sc := g.join(c)
	check(t, c.overview(g.id)["unread"], "0")
	check(t, len(items(c.do("GetHistory", sc), "messages")), 2)
	check(t, a.readers(sa, m)["count"], 1)
	c.viewed(sc, m)
	check(t, a.readers(sa, m)["count"], 2)
	query := with(sa, obj{"message_id": m["message_id"], "limit": 1, "include_profiles": true})
	snapshot := a.do("GetReaders", query)
	check(t, len(items(snapshot, "readers")), 1)
	firstID := items(snapshot, "readers")[0]
	check(t, one(t, snapshot, "profiles")["user_id"], firstID)
	other := b
	if b.uid == firstID {
		other = c
	}
	other.do("UpdateProfile", obj{"nickname": "翻页前修改", "fields": obj{"company": "仅好友", "school": "公开"}, "visibility": obj{"company": "friends", "school": "public"}})
	next := with(query, obj{"cursor": snapshot["next"]})
	nextPage := a.do("GetReaders", next)
	check(t, nextPage["count"], 2)
	card := one(t, nextPage, "profiles")
	check(t, card["user_id"], other.uid)
	check(t, card["nickname"], "翻页前修改")
	check(t, len(card["fields"].(obj)), 1)
	check(t, card["fields"].(obj)["school"], "公开")
	check(t, len(card["visibility"].(obj)), 0)
	b.do("DeleteForMe", operation(with(sb, obj{"message_id": m2["message_id"]})))
	g.act(b, "leave", b)
	a.expect("READERS_CHANGED", "GetReaders", next)
	check(t, a.readers(sa, m)["count"], 1)
	check(t, items(a.readers(sa, m), "readers")[0], c.uid)
	b.expect("NOT_MEMBER", "GetHistory", sb)
	b.expect("NOT_MEMBER", "GetReaders", with(sb, obj{"message_id": m["message_id"]}))
	sb2 := g.join(b)
	b.expect("EPOCH_STALE", "GetHistory", sb)
	b.expect("EPOCH_STALE", "SendMessage", with(sb, obj{"client_msg_id": p.ID("c"), "text": "stale"}))
	check(t, one(t, b.do("GetHistory", sb2), "messages")["message_id"], m["message_id"])
	check(t, a.readers(sa, m)["count"], 1)
	check(t, b.overview(g.id)["unread"], "0")
	g.act(a, "invite", d)
	check(t, one(t, d.do("ListGroups", nil), "groups")["invited"], true)
	g.act(d, "accept", d)
	sd := g.scope(d)
	b.viewed(sb2, m)
	snapshot = a.do("GetReaders", query)
	d.viewed(sd, m)
	check(t, a.do("GetReaders", with(query, obj{"cursor": snapshot["next"]}))["count"], 2)
	check(t, a.readers(sa, m)["count"], 3)
	g.act(a, "remove", b)
	b.expect("NOT_MEMBER", "PullTimeline", sb2)
	g.act(a, "dissolve", a)
	c.expect("NOT_MEMBER", "GetHistory", sc)
}

func TestRolesMentionsAndBlocking(t *testing.T) {
	f := start(t, false)
	a, b, c := f.register(), f.register(), f.register()
	g := a.create()
	sa := g.scope(a)
	sb := g.join(b)
	sc := g.join(c)
	denied := g.change(b, "mute", c)
	b.expect("FORBIDDEN", "ChangeMember", denied)
	b.expect("FORBIDDEN", "ChangeMember", denied)
	check(t, g.state(a)["member_version"], denied["expected_version"])
	b.expect("FORBIDDEN", "GroupAudit", sb)
	rejections := 0
	for _, row := range items(a.do("GroupAudit", sa), "items") {
		v := row.(obj)
		if v["action"] == "mute" {
			rejections++
			check(t, v["result"], "FORBIDDEN")
			check(t, v["operator_id"], b.uid)
			check(t, v["target_id"], c.uid)
			check(t, v["version"], denied["expected_version"])
		} else {
			check(t, v["result"], "OK")
		}
	}
	check(t, rejections, 1)
	a.expect("FORBIDDEN", "ChangeMember", g.change(a, "leave", a))
	g.act(a, "promote", b)
	b.expect("FORBIDDEN", "ChangeMember", g.change(b, "remove", a))
	g.act(b, "mute", c)
	c.expect("MUTED", "SendMessage", with(sc, obj{"client_msg_id": "muted", "text": "test"}))
	g.act(b, "unmute", c)
	b.do("ChangeMember", with(g.change(b, "announce", b), obj{"announcement": "周六见"}))
	check(t, g.state(c)["announcement"], "周六见")
	mention := with(sc, obj{"client_msg_id": "mention", "text": "@重名", "mention_ids": []string{a.uid}})
	c.do("SendMessage", mention)
	check(t, one(t, a.do("GetHistory", sa), "messages")["mentioned_me"], true)
	check(t, one(t, b.do("GetHistory", sb), "messages")["mentioned_me"], false)
	a.do("ChangeContact", operation(obj{"user_id": c.uid, "action": "block"}))
	c.do("SendMessage", with(mention, obj{"client_msg_id": "blocked-mention"}))
	check(t, items(a.do("GetHistory", sa), "messages")[1].(obj)["mentioned_me"], false)
	g.act(a, "transfer", b)
	g.act(a, "leave", a)
	c.expect("MENTION_INVALID", "SendMessage", with(mention, obj{"client_msg_id": "missing"}))
	if len(items(b.do("GroupAudit", sb), "items")) < 8 {
		t.Fatal("missing audit history")
	}
}

func TestGroupLimitAndVersion(t *testing.T) {
	f := start(t, false, func(c *app.Config) { c.MaxMembers = 2 })
	a, b, c := f.register(), f.register(), f.register()
	g := a.create()
	g.act(b, "apply", b)
	g.act(c, "apply", c)
	bReq := g.change(a, "approve", b)
	cReq := g.change(a, "approve", c)
	a.do("ChangeMember", bReq)
	a.do("ChangeMember", bReq)
	a.expect("VERSION_CONFLICT", "ChangeMember", cReq)
	a.expect("GROUP_FULL", "ChangeMember", g.change(a, "approve", c))
}

func TestReaderProfilesUnavailable(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b := f.register(), f.register()
	scope := a.connect(b)
	m := a.send(scope, "已读与资料分别获取")
	b.viewed(scope, m)
	restore := failReads(t, f.app.DB["user"], user.Profile{})
	base := a.readers(scope, m)
	check(t, base["count"], 1)
	check(t, base["profiles_retryable"], false)
	query := with(scope, obj{"message_id": m["message_id"], "include_profiles": true})
	page := a.do("GetReaders", query)
	check(t, page["count"], 1)
	check(t, items(page, "readers")[0], b.uid)
	check(t, page["profiles_retryable"], true)
	check(t, len(items(page, "profiles")), 0)
	restore()
	page = a.do("GetReaders", query)
	check(t, page["profiles_retryable"], false)
	check(t, one(t, page, "profiles")["user_id"], b.uid)
}
