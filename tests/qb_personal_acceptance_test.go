package tests

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant"
	"qingbook/internal/services/calendar"
	calendarpb "qingbook/internal/services/calendar/proto"
	"qingbook/internal/services/recommendation"
	"qingbook/internal/services/space"
)

func storedEvent(t *testing.T, f *fixture, domain string, match func(p.Event) bool) p.Event {
	t.Helper()
	var rows []p.Outbox
	if err := f.app.DB[domain].Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		var event p.Event
		if err := json.Unmarshal(row.Payload, &event); err != nil {
			t.Fatal(err)
		}
		if match(event) {
			return event
		}
	}
	t.Fatalf("no matching event in %s outbox", domain)
	return p.Event{}
}

func TestQB08AcceptanceAccessAndRecovery(t *testing.T) {
	f := start(t, false, func(c *app.Config) { c.Prune = true })
	a, b, owner, other := f.register(), f.register(), f.register(), f.register()
	group := owner.create()
	sa, sb := group.join(a), group.join(b)
	cold := a.send(sa, "cold")
	direct := a.connect(b)
	dm := a.send(direct, "direct")
	at := p.Now() + minute
	saved := func(scope, msg obj) obj {
		in := with(scope, obj{"message_id": msg["message_id"], "remind_at": at})
		out := b.do("SaveForLater", operation(in))
		check(t, b.desktop().do("SaveForLater", operation(in))["item_id"], out["item_id"])
		check(t, b.do("LocateLaterItem", obj{"item_id": out["item_id"]})["seq"], msg["seq"])
		return out
	}
	checkRequests := func() {
		t.Helper()
		var count int64
		if err := f.app.DB["assistant"].Model(&assistant.RequestState{}).Where(p.Fields{"uid": b.uid}).Count(&count).Error; err != nil {
			t.Fatal(err)
		}
		check(t, count, 0)
	}
	checkRequests()
	groupItem, private := saved(sb, cold), saved(direct, dm)
	checkRequests()
	check(t, len(items(b.do("ListLaterItems", nil), "items")), 2)
	check(t, a.readers(sa, cold)["count"], 0)
	b.expect("FORBIDDEN", "ListGroupRequests", sb)
	target := obj{"item_id": groupItem["item_id"]}
	for _, who := range []device{owner, other, a} {
		who.expect("NOT_FOUND", "LocateLaterItem", target)
		who.expect("NOT_FOUND", "SetLaterItem", operation(with(target, obj{"action": "remove", "expected_version": 1})))
	}
	pc := b.desktop()
	pc.do("SetLaterItem", operation(obj{"item_id": private["item_id"], "action": "complete", "expected_version": 1}))
	check(t, b.desktop().do("LocateLaterItem", obj{"item_id": private["item_id"]})["state"], "done")
	// Move both conversations into the cold tier, then simulate an object outage.
	for range 3 {
		archived, err := f.app.Store.ArchiveOnce(t.Context(), p.Now(), 10, true)
		if err != nil {
			t.Fatal(err)
		}
		if !archived {
			break
		}
	}
	files, err := filepath.Glob(filepath.Join(f.app.Config.DataDir, "objects", "*"))
	if err != nil || len(files) == 0 {
		t.Fatal(err, files)
	}
	rename := func(from, to string) {
		for _, file := range files {
			if err := os.Rename(file+from, file+to); err != nil {
				t.Fatal(err)
			}
		}
	}
	rename("", ".away")
	b.expect("ARCHIVE_UNAVAILABLE", "GetHistory", sb)
	check(t, b.do("LocateLaterItem", target)["state"], "pending")
	rename(".away", "")
	check(t, one(t, b.do("GetHistory", sb), "messages")["text"], "cold")
	for range 2 {
		if err := f.app.Conversation.RunLaterReminders(t.Context(), at+1); err != nil {
			t.Fatal(err)
		}
	}
	pump(t, f, "conversation")
	check(t, one(t, b.do("ListNotifications", nil), "notifications")["later_item_id"], groupItem["item_id"])
	for _, who := range []device{owner, other, a} {
		check(t, len(notifications(who, "later_reminder")), 0)
	}
	b.do("DeleteForMe", operation(with(sb, obj{"message_id": cold["message_id"]})))
	check(t, one(t, b.do("ListNotifications", nil), "notifications")["unavailable"], true)
}

func TestQB10AcceptanceDirectConsentAndRace(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b, outsider := f.register(), f.register(), f.register()
	pc := b.desktop()
	greet := a.do("SendGreeting", operation(obj{"user_id": b.uid, "text": "周末一起打球"}))
	scope := obj{"conversation_id": greet["conversation_id"]}
	at := p.Now() + 60*minute
	slot := func(offset int64) obj {
		return obj{"start_time": at + offset, "end_time": at + offset + minute, "time_zone": "Asia/Shanghai"}
	}
	req := with(scope, obj{"slots": []obj{slot(0), slot(2 * minute)}, "deadline": at - minute, "title": "打球"})
	a.expect("GREETING_PENDING", "CreateMeetup", operation(req))
	contact := b.do("DecideGreeting", operation(obj{"user_id": a.uid, "id": greet["greeting_id"], "decision": "accept"}))
	check(t, contact["friends"], false)
	card := a.do("CreateMeetup", operation(req))
	id := obj{"meetup_id": card["meetup_id"]}
	outsider.expect("NOT_FOUND", "GetMeetup", id)
	choose := func(d device, slot int) answer {
		return d.request("ChooseMeetup", operation(with(id, obj{"slot_id": slot, "expected_version": 1})))
	}
	answers := race(func() answer { return choose(b, 1) }, func() answer { return choose(pc, 2) })
	if answers[0].code != "OK" {
		answers[0], answers[1] = answers[1], answers[0]
	}
	winner := requireOK(t, answers[0])
	check(t, answers[1].code, "VERSION_CONFLICT")
	save := with(id, obj{"slot_id": winner["selected_slot"], "expected_version": winner["version"]})
	commit := func(d device) answer {
		return d.request("SaveMeetup", operation(with(save, obj{"preferences": obj{"note": "privateXYZ"}})))
	}
	results := race(func() answer { return commit(b) }, func() answer { return commit(pc) })
	own := requireOK(t, results[0])["schedule"].(obj)
	check(t, requireOK(t, results[1])["schedule"].(obj)["schedule_id"], own["schedule_id"])
	check(t, len(items(b.do("ListSchedules", interval(at)), "schedules")), 1)
	check(t, a.do("GetMeetup", id)["my_schedule_id"], "")
	for _, result := range []obj{a.do("GetMeetup", id), a.do("GetHistory", scope), a.do("ListNotifications", nil)} {
		if strings.Contains(fmt.Sprint(result), "privateXYZ") || strings.Contains(fmt.Sprint(result), own["schedule_id"].(string)) {
			t.Fatal("private calendar data escaped")
		}
	}
	a.do("Recall", operation(with(scope, obj{"message_id": card["card_message_id"]})))
	a.expect("NOT_FOUND", "SaveMeetup", operation(save))
	check(t, b.do("GetSchedule", obj{"schedule_id": own["schedule_id"]})["status"], "active")
	a.expect("ACTIVITY_CLOSED", "CreateMeetup", operation(with(req, obj{"deadline": p.Now() - 1})))
	live := a.do("CreateMeetup", operation(req))
	ref := obj{"meetup_id": live["meetup_id"]}
	db := f.app.DB["calendar"]
	var row calendar.MeetupRecord
	if err := db.Where(p.Fields{"meetup_id": live["meetup_id"]}).Take(&row).Error; err != nil {
		t.Fatal(err)
	}
	var details calendarpb.Meetup
	if err := proto.Unmarshal(row.Details, &details); err != nil {
		t.Fatal(err)
	}
	details.Deadline = p.Now() - 1
	data, err := proto.Marshal(&details)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&row).Update("details", data).Error; err != nil {
		t.Fatal(err)
	}
	check(t, pc.do("GetMeetup", ref)["status"], "expired")
	b.expect("ACTIVITY_CLOSED", "ChooseMeetup", operation(with(ref, obj{"slot_id": 1, "expected_version": 1})))
}

func TestQB11AcceptancePrivateGrouping(t *testing.T) {
	f := start(t, false)
	a, b, c := f.register(), f.register(), f.register()
	pc := a.desktop()
	for _, d := range []device{b, c} {
		d.do("UpdateProfile", obj{"nickname": "同名"})
	}
	a.connect(c)
	greet := a.do("SendGreeting", operation(obj{"user_id": b.uid, "text": "你好"}))
	b.do("DecideGreeting", operation(obj{"user_id": a.uid, "id": greet["greeting_id"], "decision": "accept"}))
	ver := a.do("GetContact", obj{"user_id": b.uid})["version"]
	newGroup := func(d device, name string) any {
		return d.do("ManageContactGroup", operation(obj{"action": "create", "name": name}))["group_id"]
	}
	first, second, outside := newGroup(a, "甲组"), newGroup(a, "乙组"), newGroup(c, "其他")
	base := obj{"peer_id": b.uid, "relation_version": ver, "alias": "秘密甲"}
	a.expect("VERSION_CONFLICT", "SetContactLabel", operation(with(base, obj{"group_ids": []any{outside}})))
	a.do("SetContactLabel", operation(with(base, obj{"group_ids": []any{first, second}})))
	a.do("SetContactLabel", operation(obj{"peer_id": c.uid, "relation_version": a.do("GetContact", obj{"user_id": c.uid})["version"], "alias": "秘密乙", "group_ids": []any{second}}))
	check(t, one(t, pc.do("ListContactLabels", obj{"group_id": first}), "labels")["peer_id"], b.uid)
	check(t, len(items(pc.do("ListContactLabels", obj{"group_id": second}), "labels")), 2)
	check(t, a.do("GetProfile", obj{"user_id": b.uid})["nickname"], "同名")
	post := b.do("CreatePost", operation(obj{"text": "仅好友", "visibility": "friends"}))
	a.expect("NOT_FOUND", "GetPost", obj{"post_id": post["post_id"]})
	g := a.create()
	sa, sb, sc := g.scope(a), g.join(b), g.join(c)
	a.send(with(sa, obj{"mention_ids": []string{b.uid}}), "@同名")
	for i, d := range []device{b, c} {
		scope := []obj{sb, sc}[i]
		for _, v := range []obj{d.do("GetHistory", scope), d.do("GetGroup", obj{"conversation_id": g.id}), d.do("GetProfile", obj{"user_id": a.uid}), d.do("ListContactLabels", nil)} {
			if strings.Contains(fmt.Sprint(v), "秘密") {
				t.Fatal("label leak")
			}
		}
	}
	a.do("ChangeContact", operation(obj{"user_id": b.uid, "action": "close", "expected_version": ver}))
	a.connect(b)
	check(t, len(items(pc.do("ListContactLabels", obj{"group_id": first}), "labels")), 0)
	check(t, one(t, pc.do("ListContactLabels", nil), "labels")["peer_id"], c.uid)
}

func TestQB12AcceptanceFeedSnapshot(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b := f.register(), f.register()
	pc := b.desktop()
	a.do("UpdateProfile", obj{"nickname": "发布者", "fields": obj{"school": "仅好友"}, "visibility": obj{"school": "friends"}})
	var ids []string
	for range 3 {
		post := a.do("CreatePost", operation(obj{"visibility": "public", "text": "公开原创", "image": chatPNG(t, 24, 24)}))
		ids = append(ids, post["post_id"].(string))
	}
	// Force the keyset tie instead of relying on millisecond timing.
	if e := f.app.DB["space"].Model(&space.Post{}).Where(p.Fields{"post_id": ids}).Update("created_at", p.Now()).Error; e != nil {
		t.Fatal(e)
	}
	slices.Sort(ids)
	slices.Reverse(ids)
	a.do("CreatePost", operation(obj{"visibility": "public", "repost_id": ids[0]}))
	friends := a.do("CreatePost", operation(obj{"visibility": "friends", "text": "仅好友"}))
	follow := operation(obj{"author_id": a.uid, "enabled": true})
	for _, r := range race(func() answer { return b.request("SetAuthorFollow", follow) }, func() answer { return pc.request("SetAuthorFollow", follow) }) {
		check(t, requireOK(t, r)["version"], 1)
	}
	check(t, one(t, a.do("ListFollows", obj{"direction": "followers"}), "items")["user_id"], b.uid)
	contact := b.do("GetContact", obj{"user_id": a.uid})
	check(t, contact["friends"], false)
	check(t, contact["application_id"], "")
	check(t, contact["direct_allowed"], false)
	check(t, b.do("GetProfile", obj{"user_id": a.uid})["fields"].(obj)["school"], nil)
	b.expect("NOT_FOUND", "GetPost", obj{"post_id": friends["post_id"]})
	feed := obj{"feed": "following", "limit": 1}
	more := feed
	for _, id := range ids {
		page := b.do("ListPosts", more)
		check(t, one(t, page, "posts")["post_id"], id)
		more = with(feed, obj{"cursor": page["next"]})
	}
	check(t, more["cursor"], "")
	next := with(feed, obj{"cursor": pc.do("ListPosts", feed)["next"]})
	ref := obj{"post_id": ids[1]}
	a.do("UpdatePost", operation(with(ref, obj{"visibility": "private", "expected_version": 1, "text": "私密", "image": chatPNG(t, 24, 24)})))
	check(t, one(t, b.do("ListPosts", next), "posts")["post_id"], ids[2])
	pc.expect("NOT_FOUND", "GetPost", ref)
	pc.expect("NOT_FOUND", "GetPostImage", ref)
	b.do("SetAuthorFollow", operation(obj{"author_id": a.uid, "enabled": false, "expected_version": 1}))
	check(t, pc.do("SetAuthorFollow", follow)["state"], "unfollowed")
	pc.expect("INVALID_ARGUMENT", "ListPosts", next)
	newFollow := operation(with(follow, obj{"expected_version": 2}))
	b.do("SetAuthorFollow", newFollow)
	a.do("ManageFollower", operation(obj{"follower_id": b.uid, "action": "remove", "expected_version": 3}))
	check(t, pc.do("SetAuthorFollow", newFollow)["state"], "unavailable")
	check(t, len(items(b.do("ListPosts", feed), "posts")), 0)

	// Keep the relationship outbox pending until the second device has refreshed.
	c := f.register()
	post := c.do("CreatePost", operation(obj{"visibility": "public", "text": "公开帖"}))
	old := operation(obj{"author_id": c.uid, "enabled": true})
	b.do("SetAuthorFollow", old)
	check(t, one(t, pc.do("ListPosts", feed), "posts")["post_id"], post["post_id"])
	block := c.do("ChangeContact", operation(obj{"action": "block", "user_id": b.uid}))
	pc.expect("CONTACT_RESTRICTED", "SetAuthorFollow", old)
	pc.expect("NOT_FOUND", "GetPost", obj{"post_id": post["post_id"]})
	check(t, len(items(pc.do("ListPosts", feed), "posts")), 0)
	c.do("ChangeContact", operation(obj{"action": "unblock", "user_id": b.uid, "expected_version": block["version"]}))
	for range 2 {
		check(t, pc.do("SetAuthorFollow", old)["state"], "none")
		check(t, len(items(pc.do("ListPosts", feed), "posts")), 0)
		pump(t, f, "friend")
	}
}

func TestQB17AcceptanceAlbumAccess(t *testing.T) {
	f := start(t, false)
	owner, author, reader, late := f.register(), f.register(), f.register(), f.register()
	g := owner.create()
	so, sa, sr := g.scope(owner), g.join(author), g.join(reader)
	event := owner.do("CreateActivity", operation(with(so, obj{"appointment": appointment(p.Now()+minute*120, "相册保密")})))
	id := obj{"activity_id": event["schedule_id"]}
	image := func(scope obj) any {
		base := with(scope, obj{"client_msg_id": p.ID("pic")})
		ref := author.do("UploadChatImage", with(base, obj{"image": chatPNG(t, 64, 64)}))
		return author.do("SendMessage", with(base, obj{"type": "image", "upload_id": ref["upload_id"]}))["message_id"]
	}
	other := author.create()
	author.expect("NOT_FOUND", "AddAlbumPhoto", operation(with(sa, with(id, obj{"message_id": image(other.scope(author))}))))
	mid := image(sa)
	add := func(mid any) obj {
		v := author.do("AddAlbumPhoto", operation(with(sa, with(id, obj{"message_id": mid}))))
		return with(id, obj{"photo_id": v["photo_id"]})
	}
	ref := add(mid)
	fetch := func(d device, scope obj, code string) {
		t.Helper()
		for _, variant := range []string{"thumb", "full"} {
			args := with(scope, with(ref, obj{"variant": variant}))
			if code != "" {
				d.expect(code, "GetAlbumImage", args)
			} else {
				check(t, d.do("GetAlbumImage", args)["content_type"], "image/jpeg")
			}
		}
	}
	fetch(late, sr, "NOT_MEMBER")
	sl := g.join(late)
	fetch(late, sl, "")
	reader.do("DeleteForMe", operation(with(sr, obj{"message_id": mid})))
	fetch(reader, sr, "NOT_FOUND")
	fetch(owner, so, "")
	fetch(late, sl, "")
	g.act(late, "leave", late)
	fetch(late, sl, "NOT_MEMBER")
	newScope := g.join(late)
	fetch(late, sl, "EPOCH_STALE")
	author.do("Recall", operation(with(sa, obj{"message_id": mid})))
	for _, test := range []struct {
		d     device
		scope obj
	}{{owner, so}, {author, sa}, {late, newScope}} {
		fetch(test.d, test.scope, "NOT_FOUND")
	}
	ref = add(image(sa))
	draft := author.do("PrepareAlbumPost", operation(with(sa, with(ref, obj{"rights_confirmed": true}))))
	check(t, len(items(author.do("ListPosts", obj{"feed": "author", "author_id": author.uid}), "posts")), 0)
	g.act(author, "leave", author)
	g.join(author)
	fetch(owner, so, "NOT_FOUND")
	author.expect("EPOCH_STALE", "PublishAlbumPost", operation(obj{"draft_id": draft["draft_id"], "expected_version": 1, "visibility": "public"}))
	check(t, len(items(late.do("ListPosts", obj{"feed": "author", "author_id": author.uid}), "posts")), 0)
}

func TestQB18AcceptanceReduceUndoAndReset(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b, c, viewer := f.register(), f.register(), f.register(), f.register()
	pc := viewer.desktop()
	post := func(d device) any {
		return d.do("CreatePost", operation(obj{"text": "日常", "visibility": "public"}))["post_id"]
	}
	liked, favorite, hidden, blocked := post(a), post(a), post(b), post(c)
	post(b)
	viewer.do("SetPostLike", operation(obj{"post_id": liked, "enabled": true}))
	viewer.do("SetFavorite", operation(obj{"post_id": favorite, "enabled": true}))
	viewer.do("SetAuthorFollow", operation(obj{"author_id": a.uid, "enabled": true}))
	viewer.do("ChangeContact", operation(obj{"user_id": c.uid, "action": "block"}))
	viewer.do("RecordRecommendationFeedback", operation(obj{"post_id": hidden, "action": "not_interested"}))
	pump(t, f, "space")
	feed := obj{"feed": "recommended"}
	count := func(want int, reason string) {
		t.Helper()
		n := 0
		for _, it := range items(pc.do("ListPosts", feed), "posts") {
			v := it.(obj)
			if v["post_id"] == hidden || v["post_id"] == blocked {
				t.Fatal("explicit exclusion was lost")
			}
			if v["author_id"] == a.uid {
				n++
				if reason != "" {
					check(t, v["reason_code"], reason)
				}
			}
		}
		check(t, n, want)
	}
	count(2, "author_interaction")
	viewer.do("SetAuthorReduction", operation(obj{"author_id": a.uid, "enabled": true}))
	count(1, "author_interaction")
	viewer.do("SetAuthorReduction", operation(obj{"author_id": a.uid, "expected_version": 1}))
	count(2, "author_interaction")
	cursor := pc.do("ListPosts", with(feed, obj{"limit": 1}))["next"]
	if cursor == "" {
		t.Fatal("missing cursor")
	}
	reset := operation(obj{"expected_version": 2})
	check(t, viewer.do("ResetRankingPreferences", reset)["version"], 3)
	pc.expect("INVALID_ARGUMENT", "ListPosts", with(feed, obj{"cursor": cursor}))
	check(t, pc.do("ResetRankingPreferences", reset)["version"], 3)
	count(2, "")
	check(t, pc.do("GetPost", obj{"post_id": liked})["liked"], true)
	check(t, pc.do("GetPost", obj{"post_id": favorite})["favorited"], true)
	check(t, pc.do("GetAuthorFollow", obj{"user_id": a.uid})["state"], "following")
	check(t, pc.do("GetContact", obj{"user_id": c.uid})["blocked_by_me"], true)
	disarm := failReads(t, f.app.DB["recommendation"], recommendation.Feature{})
	defer disarm()
	fallback := viewer.do("ListPosts", feed)
	check(t, fallback["mode"], "latest")
	check(t, fallback["next"], "")
	count(2, "latest")
}
