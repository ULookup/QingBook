package tests

import (
	"bytes"
	"encoding/json"
	"image"
	"image/png"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
	"qingbook/internal/services/friend"
)

func management(t *testing.T, method, url, token string, body obj, want int) obj {
	t.Helper()
	data, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(method, url, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != want {
		t.Fatalf("%s %s expected %d, got %d", method, url, want, resp.StatusCode)
	}
	var dataOut obj
	if want == 200 && json.Unmarshal(raw, &dataOut) != nil {
		t.Fatal("management response was not a JSON object")
	}
	return dataOut
}

func notifications(d device, kind string) []obj {
	out := []obj{}
	for _, v := range items(d.do("ListNotifications", obj{"limit": 100}), "notifications") {
		if n := v.(obj); n["kind"] == kind {
			out = append(out, n)
		}
	}
	return out
}

func awaitNotice(t *testing.T, d device, kind string) obj {
	t.Helper()
	until := time.Now().Add(20 * time.Second)
	for {
		n := notifications(d, kind)
		if len(n) > 0 {
			return n[0]
		}
		if time.Now().After(until) {
			t.Fatalf("missing durable notification %q", kind)
		}
		time.Sleep(75 * time.Millisecond)
	}
}

func TestSpaceVisibilityIntersection(t *testing.T) {
	f := start(t, true)
	a, b, c, d := f.register(), f.register(), f.register(), f.register()
	var img bytes.Buffer
	if err := png.Encode(&img, image.NewNRGBA(image.Rect(0, 0, 16, 16))); err != nil {
		t.Fatal(err)
	}
	write := operation(obj{"text": "仅原帖授权后可见", "visibility": "public", "image": obj{"content_type": "image/png", "data": img.Bytes()}})
	post := a.do("CreatePost", write)
	root := obj{"post_id": post["post_id"]}
	check(t, a.do("CreatePost", write)["post_id"], root["post_id"])
	a.expect("IDEMPOTENCY_CONFLICT", "CreatePost", with(write, obj{"text": "改内容"}))
	check(t, b.do("GetPostImage", root)["content_type"], "image/jpeg")
	first := b.do("CreatePost", operation(obj{"visibility": "public", "repost_id": root["post_id"], "text": "转发一"}))
	next := c.do("CreatePost", operation(obj{"visibility": "public", "repost_id": first["post_id"], "text": "转发二", "mention_ids": []string{d.uid}}))
	second := obj{"post_id": next["post_id"]}
	check(t, next["original"].(obj)["text"], write["text"])
	check(t, d.do("SetFavorite", operation(with(second, obj{"enabled": true})))["favorited"], true)
	d.do("CreateComment", operation(with(second, obj{"text": "评论内容"})))
	check(t, awaitNotice(t, d, "mention")["post_id"], second["post_id"])
	greeting := d.do("SendGreeting", operation(obj{"user_id": a.uid, "text": "来自生活空间", "source": "space"}))
	check(t, a.do("DecideGreeting", operation(obj{"id": greeting["greeting_id"], "user_id": d.uid, "decision": "accept"}))["friends"], false)
	a.do("UpdatePost", operation(with(root, obj{"text": write["text"], "visibility": "friends", "expected_version": 1})))
	for _, ref := range []obj{root, {"post_id": first["post_id"]}, second} {
		d.expect("NOT_FOUND", "GetPost", ref)
	}
	d.expect("NOT_FOUND", "GetPostImage", root)
	d.expect("NOT_FOUND", "ListComments", second)
	d.expect("NOT_FOUND", "CreatePost", operation(obj{"visibility": "public", "repost_id": second["post_id"]}))
	favorite := one(t, d.do("ListPosts", obj{"feed": "favorites"}), "posts")
	check(t, favorite["unavailable"], true)
	check(t, favorite["original"], nil)
	check(t, favorite["author_id"], "")
	check(t, notifications(d, "mention")[0]["unavailable"], true)
	check(t, notifications(d, "mention")[0]["post_id"], "")
	a.connect(d)
	check(t, d.do("GetPost", second)["original"].(obj)["has_image"], true)
	check(t, one(t, d.do("ListPosts", obj{"feed": "friends"}), "posts")["post_id"], post["post_id"])
	check(t, awaitNotice(t, d, "friend_request")["actor_id"], a.uid)
	a.do("DeletePost", operation(with(root, obj{"expected_version": 2})))
	d.expect("NOT_FOUND", "GetPost", second)
	d.do("SetFavorite", operation(with(second, obj{"enabled": false})))
	check(t, len(items(d.do("ListPosts", obj{"feed": "favorites"}), "posts")), 0)
	check(t, len(items(a.do("ListPosts", obj{"feed": "favorites"}), "posts")), 0)
}

func TestSpaceThreadReplaysAndInbox(t *testing.T) {
	f := start(t, false)
	a, b, c := f.register(), f.register(), f.register()
	pc := b.desktop()
	post := a.do("CreatePost", operation(obj{"visibility": "public", "text": "话题"}))
	ref := obj{"post_id": post["post_id"]}
	like := operation(with(ref, obj{"enabled": true}))
	likeResults := race(func() answer { return b.request("SetPostLike", like) }, func() answer { return pc.viaGateway(1).request("SetPostLike", operation(like)) })
	for _, result := range likeResults {
		check(t, requireOK(t, result)["like_count"], 1)
	}
	pc.do("SetPostLike", operation(with(ref, obj{"enabled": false})))
	check(t, b.do("SetPostLike", like)["like_count"], 0)
	check(t, len(notifications(a, "like")), 1)
	check(t, len(notifications(b, "like")), 0)
	root := b.do("CreateComment", operation(with(ref, obj{"text": "第一层"})))
	reply := operation(with(ref, obj{"text": "第二层", "parent_comment_id": root["comment_id"], "mention_ids": []string{b.uid}}))
	middle := a.do("CreateComment", reply)
	check(t, a.do("CreateComment", reply)["comment_id"], middle["comment_id"])
	tail := c.do("CreateComment", operation(with(ref, obj{"text": "第三层", "parent_comment_id": middle["comment_id"]})))
	check(t, tail["root_comment_id"], root["comment_id"])
	check(t, tail["reply_to_user_id"], a.uid)
	check(t, one(t, c.do("ListComments", ref), "comments")["comment_id"], root["comment_id"])
	remove := operation(with(ref, obj{"comment_id": middle["comment_id"]}))
	b.expect("FORBIDDEN", "DeleteComment", remove)
	check(t, len(notifications(b, "reply")), 1)
	check(t, len(notifications(b, "mention")), 0)
	id := notifications(b, "reply")[0]["notification_id"]
	c.do("MarkNotificationsRead", obj{"notification_ids": []any{id}})
	check(t, notifications(b, "reply")[0]["read"], false)
	b.do("MarkNotificationsRead", obj{"notification_ids": []any{id}})
	check(t, notifications(pc, "reply")[0]["read"], true)
	a.do("DeleteComment", remove)
	query := with(ref, obj{"root_comment_id": root["comment_id"], "limit": 1})
	page := c.do("ListComments", query)
	tombstone := one(t, page, "comments")
	check(t, tombstone["deleted"], true)
	check(t, tombstone["text"], "")
	check(t, tombstone["author_id"], "")
	check(t, one(t, c.do("ListComments", with(query, obj{"cursor": page["next"]})), "comments")["parent_comment_id"], middle["comment_id"])
	check(t, c.do("GetPost", ref)["comment_count"], 2)
	check(t, notifications(b, "reply")[0]["unavailable"], true)
	a.do("SetNotificationMute", operation(obj{"user_id": c.uid, "muted": true}))
	check(t, items(a.do("ListNotificationMutes", nil), "user_ids")[0], c.uid)
	c.do("CreateComment", operation(with(ref, obj{"text": "被静音的评论"})))
	check(t, len(notifications(a, "comment")), 1)
	relationship := a.do("GetContact", obj{"user_id": c.uid})
	a.do("ChangeContact", operation(obj{"action": "block", "user_id": c.uid, "expected_version": relationship["version"]}))
	c.expect("NOT_FOUND", "GetPost", ref)
	c.expect("NOT_FOUND", "SetPostLike", operation(like))
	check(t, len(items(c.do("ListPosts", obj{"feed": "author", "author_id": a.uid}), "posts")), 0)
	a.expect("CONTACT_RESTRICTED", "CreateComment", operation(with(ref, obj{"text": "回复", "parent_comment_id": tail["comment_id"]})))
	a.expect("NOT_FOUND", "ReportContent", operation(with(ref, obj{"reason": "不可见", "comment_id": tail["comment_id"]})))
}

func TestSpaceLegacyGreetingReports(t *testing.T) {
	token := p.Random(32)
	f := start(t, false, func(c *app.Config) { c.ModerationToken = token })
	a, b := f.register(), f.register()
	hello := a.do("SendGreeting", operation(obj{"user_id": b.uid, "text": "迁移前招呼"}))
	db := f.app.DB["friend"]
	at := p.Now() - 24*time.Hour.Milliseconds()
	if err := db.Create(&friend.GreetingReport{GreetingID: hello["greeting_id"].(string), Reporter: b.uid, Reason: "旧版举报原因", ReportedAt: at}).Error; err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := f.app.Friend.RecoverReports(t.Context()); err != nil {
			t.Fatal(err)
		}
		pump(t, f, "friend")
	}
	report := one(t, b.do("ListMyReports", nil), "reports")
	check(t, report["reported_at"], at)
	check(t, report["target_type"], "greeting")
	path := f.app.AdminURL + "/admin/v1/reports/" + report["report_id"].(string)
	proof := management(t, "GET", path, token, nil, 200)["evidence"].(obj)
	check(t, proof["text"], "迁移前招呼")
	check(t, proof["reason"], "旧版举报原因")
	management(t, "PUT", path, token, obj{"status": "dismissed", "reason": "已核实"}, 200)
	if err := f.app.Friend.RecoverReports(t.Context()); err != nil {
		t.Fatal(err)
	}
	pump(t, f, "friend")
	check(t, one(t, b.do("ListMyReports", nil), "reports")["status"], "dismissed")
}

func TestSpaceFeedPagination(t *testing.T) {
	f := start(t, false)
	a, b := f.register(), f.register()
	for i := 0; i < 5; i++ {
		v := "public"
		if i%2 == 0 {
			v = "private"
		}
		a.do("CreatePost", operation(obj{"visibility": v, "text": p.ID("body")}))
	}
	for _, tc := range []struct {
		viewer device
		count  int
	}{{a, 5}, {b, 2}} {
		seen := map[any]bool{}
		cursor := ""
		for {
			page := tc.viewer.do("ListPosts", obj{"feed": "author", "author_id": a.uid, "limit": 1, "cursor": cursor})
			for _, post := range items(page, "posts") {
				id := post.(obj)["post_id"]
				if seen[id] {
					t.Fatal("repeated post on cursor page")
				}
				seen[id] = true
			}
			cursor = page["next"].(string)
			if cursor == "" {
				break
			}
		}
		check(t, len(seen), tc.count)
	}
	b.expect("INVALID_ARGUMENT", "ListPosts", obj{"cursor": "broken!"})
}

func TestSpaceModerationAndGreeting(t *testing.T) {
	token := p.Random(32)
	f := start(t, true, func(c *app.Config) { c.ModerationToken = token })
	a, b := f.register(), f.register()
	post := a.do("CreatePost", operation(obj{"visibility": "public", "text": "仅查看被举报内容"}))
	args := operation(obj{"post_id": post["post_id"], "reason": "原因"})
	report := b.do("ReportContent", args)
	check(t, b.do("ReportContent", operation(args))["report_id"], report["report_id"])
	check(t, len(items(a.do("ListMyReports", nil), "reports")), 0)
	path := "/admin/v1/reports/" + report["report_id"].(string)
	management(t, "GET", f.url+path, token, nil, 404)
	management(t, "GET", f.app.AdminURL+path, b.token, nil, 401)
	data := management(t, "GET", f.app.AdminURL+path, token, nil, 200)
	check(t, data["evidence"].(obj)["text"], post["text"])
	reason := obj{"status": "upheld", "reason": "已核实并移除"}
	management(t, "PUT", f.app.AdminURL+path, token, reason, 200)
	management(t, "PUT", f.app.AdminURL+path, token, reason, 409)
	management(t, "GET", f.app.AdminURL+path, token, nil, 404)
	b.expect("NOT_FOUND", "GetPost", obj{"post_id": post["post_id"]})
	check(t, one(t, b.do("ListMyReports", nil), "reports")["result_reason"], reason["reason"])
	check(t, awaitNotice(t, b, "report_resolved")["report_id"], report["report_id"])
	hello := a.do("SendGreeting", operation(obj{"user_id": b.uid, "text": "招呼证据"}))
	b.do("ReportGreeting", obj{"user_id": a.uid, "greeting_id": hello["greeting_id"], "reason": "测试"})
	until := time.Now().Add(4 * time.Second)
	for {
		pending := management(t, "GET", f.app.AdminURL+"/admin/v1/reports", token, nil, 200)
		if entries, ok := pending["reports"].([]any); ok && len(entries) > 0 {
			id := entries[0].(obj)["report_id"].(string)
			proof := management(t, "GET", f.app.AdminURL+"/admin/v1/reports/"+id, token, nil, 200)
			check(t, proof["evidence"].(obj)["text"], "招呼证据")
			break
		}
		if time.Now().After(until) {
			t.Fatal("greeting report missing")
		}
		time.Sleep(40 * time.Millisecond)
	}
	for _, domain := range []string{"friend", "space"} {
		var rows []p.Outbox
		if err := f.app.DB[domain].Select("payload").Find(&rows).Error; err != nil {
			t.Fatal(err)
		}
		for _, row := range rows {
			raw := string(row.Payload)
			if strings.Contains(raw, "证据") || strings.Contains(raw, "已核实") {
				t.Fatal("evidence in the event stream")
			}
		}
	}
}

func TestSpaceModerationVersionAndCommentEvidence(t *testing.T) {
	token := p.Random(32)
	f := start(t, false, func(c *app.Config) { c.ModerationToken = token })
	author, viewer := f.register(), f.register()
	var img bytes.Buffer
	if err := png.Encode(&img, image.NewNRGBA(image.Rect(0, 0, 8, 8))); err != nil {
		t.Fatal(err)
	}
	post := author.do("CreatePost", operation(obj{"visibility": "public", "text": "被举报的版本", "image": obj{"content_type": "image/png", "data": img.Bytes()}}))
	ref := obj{"post_id": post["post_id"]}
	author.expect("INVALID_ARGUMENT", "ReportContent", operation(with(ref, obj{"reason": "本人"})))
	report := viewer.do("ReportContent", operation(with(ref, obj{"reason": "核实原文"})))
	revised := author.do("UpdatePost", operation(with(ref, obj{"visibility": "public", "text": "已更正消息", "expected_version": 1, "remove_image": true})))
	check(t, revised["version"], 2)
	path := f.app.AdminURL + "/admin/v1/reports/"
	evidence := management(t, "GET", path+report["report_id"].(string), token, nil, 200)
	check(t, evidence["evidence"].(obj)["text"], "被举报的版本")
	check(t, evidence["image"].(obj)["content_type"], "image/jpeg")
	verdict := obj{"status": "upheld", "reason": "违规部分已经移除"}
	management(t, "PUT", path+report["report_id"].(string), token, verdict, 200)
	check(t, viewer.do("GetPost", ref)["text"], "已更正消息")
	viewer.expect("NOT_FOUND", "GetPostImage", ref)
	root := author.do("CreateComment", operation(with(ref, obj{"text": "举报目标"})))
	child := viewer.do("CreateComment", operation(with(ref, obj{"text": "评论回复", "parent_comment_id": root["comment_id"]})))
	q := with(ref, obj{"reason": "核实评论", "comment_id": root["comment_id"]})
	comment := viewer.do("ReportContent", operation(q))
	check(t, comment["target_type"], "comment")
	url := path + comment["report_id"].(string)
	check(t, management(t, "GET", url, token, nil, 200)["evidence"].(obj)["text"], "举报目标")
	management(t, "PUT", url, token, obj{"status": "upheld", "reason": ""}, 400)
	management(t, "PUT", url, token, verdict, 200)
	check(t, one(t, viewer.do("ListComments", ref), "comments")["deleted"], true)
	check(t, one(t, viewer.do("ListComments", with(ref, obj{"root_comment_id": root["comment_id"]})), "comments")["comment_id"], child["comment_id"])
	check(t, viewer.do("GetPost", ref)["comment_count"], 1)
	viewer.expect("NOT_FOUND", "ReportContent", operation(q))
	first := viewer.do("ListMyReports", obj{"limit": 1})
	second := viewer.do("ListMyReports", obj{"limit": 1, "cursor": first["next"]})
	if one(t, first, "reports")["report_id"] == one(t, second, "reports")["report_id"] {
		t.Fatal("repeated report")
	}
	check(t, second["next"], "")
	check(t, len(notifications(viewer, "report_resolved")), 2)
}
