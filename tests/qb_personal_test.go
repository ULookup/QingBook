package tests

import (
	"context"
	"testing"
	"time"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
)

func TestQB08LaterPermissionsAndReplay(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b := f.register(), f.register()
	pc := b.desktop()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	msg := a.send(sa, "private")
	due := p.Now() + minute
	req := operation(with(sb, obj{"message_id": msg["message_id"], "remind_at": due}))
	x := b.do("SaveForLater", req)
	id := obj{"item_id": x["item_id"]}
	check(t, pc.do("SaveForLater", operation(req))["item_id"], x["item_id"])
	a.expect("NOT_FOUND", "LocateLaterItem", id)
	check(t, len(items(a.do("ListLaterItems", nil), "items")), 0)
	check(t, one(t, pc.do("ListLaterItems", nil), "items")["message_id"], msg["message_id"])
	check(t, a.readers(sa, msg)["count"], 0)
	edit := operation(with(id, obj{"action": "complete", "expected_version": 1}))
	pc.do("SetLaterItem", edit)
	b.do("SetLaterItem", edit)
	b.expect("VERSION_CONFLICT", "SetLaterItem", operation(edit))
	if err := f.app.Conversation.RunLaterReminders(context.Background(), due+1); err != nil {
		t.Fatal(err)
	}
	check(t, b.do("LocateLaterItem", id)["state"], "done")
	check(t, b.do("SetLaterItem", operation(with(id, obj{"action": "reopen", "expected_version": 2})))["remind_at"], 0)
	b.do("DeleteForMe", operation(with(sb, obj{"message_id": msg["message_id"]})))
	gone := pc.do("LocateLaterItem", id)
	check(t, gone["state"], "unavailable")
	check(t, gone["message_id"], "")
	pc.do("SetLaterItem", operation(with(id, obj{"action": "remove", "expected_version": gone["version"]})))
	check(t, len(items(b.do("ListLaterItems", nil), "items")), 0)
}

func TestQB08DurableReminder(t *testing.T) {
	f := start(t, true, func(c *app.Config) { c.ReminderInterval = 100 * time.Millisecond })
	a, b := f.register(), f.register()
	scope := a.connect(b)
	m := a.send(scope, "do not copy")
	x := b.do("SaveForLater", operation(with(scope, obj{"message_id": m["message_id"], "remind_at": p.Now() + 700})))
	check(t, awaitNotice(t, b, "later_reminder")["later_item_id"], x["item_id"])
	a.do("Recall", operation(with(scope, obj{"message_id": m["message_id"]})))
	check(t, awaitNotice(t, b, "later_reminder")["unavailable"], true)
	check(t, len(notifications(b, "later_reminder")), 1)
}

func TestQB11PrivateLabels(t *testing.T) {
	f := start(t, false)
	a, b, c := f.register(), f.register(), f.register()
	a.connect(b)
	pc := a.desktop()
	v := a.do("GetContact", obj{"user_id": b.uid})["version"]
	create := operation(obj{"action": "create", "name": "球友"})
	group := a.do("ManageContactGroup", create)
	pc.expect("VERSION_CONFLICT", "ManageContactGroup", operation(obj{"name": " 球友 ", "action": "create"}))
	check(t, pc.do("ManageContactGroup", create)["group_id"], group["group_id"])
	req := operation(obj{"peer_id": b.uid, "relation_version": v, "alias": "老王", "group_ids": []any{group["group_id"]}})
	a.do("SetContactLabel", req)
	check(t, pc.do("SetContactLabel", req)["version"], 1)
	check(t, one(t, pc.do("ListContactLabels", obj{"group_id": group["group_id"]}), "labels")["alias"], "老王")
	for _, peer := range []device{b, c} {
		check(t, len(items(peer.do("ListContactLabels", nil), "labels")), 0)
	}
	a.do("ManageContactGroup", operation(obj{"action": "delete", "group_id": group["group_id"], "expected_version": 1}))
	pc.expect("VERSION_CONFLICT", "SetContactLabel", operation(with(req, obj{"label_version": 1})))
	check(t, len(items(one(t, pc.do("ListContactLabels", nil), "labels"), "group_ids")), 0)
	b.do("ChangeContact", operation(obj{"action": "delete_friend", "user_id": a.uid, "expected_version": v}))
	check(t, len(items(a.do("ListContactLabels", nil), "labels")), 0)
}

func TestQB10IndependentMeetup(t *testing.T) {
	f := start(t, false)
	a, b, c := f.register(), f.register(), f.register()
	now := p.Now() + 60*minute
	scope := a.connect(b)
	slot := func(at int64) obj {
		return obj{"start_time": at, "end_time": at + minute, "time_zone": "Asia/Shanghai"}
	}
	req := operation(with(scope, obj{"slots": []obj{slot(now), slot(now + 10*minute)}, "deadline": now - minute, "title": "ball"}))
	card := a.do("CreateMeetup", req)
	id := obj{"meetup_id": card["meetup_id"]}
	check(t, a.do("CreateMeetup", req)["meetup_id"], id["meetup_id"])
	check(t, one(t, b.do("GetHistory", scope), "messages")["meetup_id"], id["meetup_id"])
	c.expect("NOT_FOUND", "GetMeetup", id)
	choice := operation(with(id, obj{"slot_id": 1, "expected_version": 1}))
	a.expect("FORBIDDEN", "ChooseMeetup", choice)
	b.do("ChooseMeetup", choice)
	b.expect("VERSION_CONFLICT", "ChooseMeetup", operation(with(choice, obj{"slot_id": 2})))
	for _, who := range []device{a, b} {
		check(t, len(items(who.do("ListSchedules", interval(now)), "schedules")), 0)
	}
	save := operation(with(id, obj{"slot_id": 1, "expected_version": 2}))
	own := a.do("SaveMeetup", save)["schedule"].(obj)
	check(t, a.desktop().do("SaveMeetup", operation(save))["schedule"].(obj)["schedule_id"], own["schedule_id"])
	check(t, b.do("GetMeetup", id)["my_schedule_id"], "")
	b.do("CreateSchedule", operation(obj{"appointment": appointment(now, "private")}))
	check(t, b.do("SaveMeetup", save)["needs_confirmation"], true)
	b.do("SaveMeetup", with(save, obj{"allow_conflicts": true}))
	check(t, len(items(a.do("ListSchedules", interval(now)), "schedules")), 1)
	v := a.do("GetContact", obj{"user_id": b.uid})["version"]
	a.do("ChangeContact", operation(obj{"user_id": b.uid, "action": "delete_friend", "expected_version": v}))
	a.connect(b)
	a.expect("CONTACT_RESTRICTED", "GetMeetup", id)
	b.expect("CONTACT_RESTRICTED", "SaveMeetup", operation(save))
	check(t, a.do("GetSchedule", obj{"schedule_id": own["schedule_id"]})["status"], "active")
}

func TestQB12AuthorFeed(t *testing.T) {
	f := start(t, false)
	a, b := f.register(), f.register()
	for _, scope := range []string{"public", "public", "friends", "private"} {
		a.do("CreatePost", operation(obj{"visibility": scope, "text": scope}))
	}
	req := operation(obj{"author_id": a.uid, "enabled": true})
	row := b.do("SetAuthorFollow", req)
	check(t, row["state"], "following")
	check(t, b.desktop().do("SetAuthorFollow", req)["version"], 1)
	check(t, b.do("GetContact", obj{"user_id": a.uid})["direct_allowed"], false)
	feed := obj{"feed": "following", "limit": 1}
	page := b.do("ListPosts", feed)
	check(t, one(t, page, "posts")["visibility"], "public")
	more := with(feed, obj{"cursor": page["next"]})
	check(t, one(t, b.do("ListPosts", more), "posts")["visibility"], "public")
	a.do("ManageFollower", operation(obj{"follower_id": b.uid, "action": "remove", "expected_version": 1}))
	b.expect("INVALID_ARGUMENT", "ListPosts", more)
	b.expect("CONTACT_RESTRICTED", "SetAuthorFollow", operation(with(req, obj{"expected_version": 2})))
	a.do("ManageFollower", operation(obj{"follower_id": b.uid, "action": "allow", "expected_version": 2}))
	b.do("SetAuthorFollow", operation(with(req, obj{"expected_version": 3})))
	v := a.do("ChangeContact", operation(obj{"user_id": b.uid, "action": "block", "expected_version": 0}))
	a.do("ChangeContact", operation(obj{"user_id": b.uid, "action": "unblock", "expected_version": v["version"]}))
	check(t, len(items(b.do("ListPosts", feed), "posts")), 0)
}

func TestQB08DueOrderAndDelayedDeparture(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b := f.register(), f.register()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	due := p.Now() + minute
	save := func(mid any, at int64) obj {
		return b.do("SaveForLater", operation(with(sb, obj{"message_id": mid, "remind_at": at})))
	}
	first := a.send(sa, "first")["message_id"]
	old := save(first, due)
	other := save(a.send(sa, "second")["message_id"], 0)
	for range 2 {
		if err := f.app.Conversation.RunLaterReminders(t.Context(), due+1); err != nil {
			t.Fatal(err)
		}
	}
	page := b.do("ListLaterItems", obj{"limit": 1})
	check(t, one(t, page, "items")["item_id"], old["item_id"])
	more := obj{"cursor": page["next"]}
	check(t, one(t, b.do("ListLaterItems", more), "items")["item_id"], other["item_id"])
	a.expect("INVALID_ARGUMENT", "ListLaterItems", more)
	b.expect("INVALID_ARGUMENT", "ListLaterItems", with(more, obj{"state": "done"}))
	pump(t, f, "conversation")
	check(t, len(notifications(b, "later_reminder")), 1)
	g.act(a, "remove", b)
	sb = g.join(b)
	current := save(first, 0)
	pump(t, f, "group")
	check(t, b.do("LocateLaterItem", obj{"item_id": old["item_id"]})["state"], "unavailable")
	check(t, b.do("LocateLaterItem", obj{"item_id": current["item_id"]})["state"], "pending")
	check(t, one(t, b.do("ListNotifications", nil), "notifications")["unavailable"], true)
}
