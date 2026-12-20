package tests

import (
	"testing"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
	"qingbook/internal/services/recommendation"
)

func TestQB17AlbumRightsAndIndependentPost(t *testing.T) {
	f := start(t, false)
	a, b, c := f.register(), f.register(), f.register()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	id := a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(p.Now()+60*minute, "private event")})))["schedule_id"]
	src := with(sb, obj{"client_msg_id": "photo-1"})
	upload := b.do("UploadChatImage", with(src, obj{"image": chatPNG(t, 100, 40)}))
	mid := b.do("SendMessage", with(src, obj{"type": "image", "upload_id": upload["upload_id"]}))["message_id"]
	req := obj{"message_id": mid, "activity_id": id}
	a.expect("NOT_FOUND", "AddAlbumPhoto", operation(with(sa, req)))
	photo := b.do("AddAlbumPhoto", operation(with(sb, req)))
	check(t, b.do("AddAlbumPhoto", operation(with(sb, req)))["photo_id"], photo["photo_id"])
	ref := obj{"photo_id": photo["photo_id"], "activity_id": id}
	list := with(sa, obj{"activity_id": id})
	check(t, one(t, a.do("ListAlbumPhotos", list), "photos")["message_id"], mid)
	check(t, a.do("GetAlbumImage", with(sa, with(ref, obj{"variant": "thumb"})))["content_type"], "image/jpeg")
	b.expect("FORBIDDEN", "PrepareAlbumPost", operation(with(sb, ref)))
	export := with(ref, obj{"rights_confirmed": true})
	a.expect("FORBIDDEN", "PrepareAlbumPost", operation(with(sa, export)))
	draft := func() obj {
		d := b.do("PrepareAlbumPost", operation(with(sb, export)))
		return operation(obj{"draft_id": d["draft_id"], "expected_version": d["version"], "visibility": "public", "text": "周末"})
	}
	publish, stale := draft(), draft()
	a.expect("NOT_FOUND", "PublishAlbumPost", publish)
	post := b.do("PublishAlbumPost", publish)
	check(t, b.desktop().do("PublishAlbumPost", publish)["post_id"], post["post_id"])
	b.expect("VERSION_CONFLICT", "PublishAlbumPost", operation(publish))
	for _, key := range []string{"conversation_id", "activity_id", "photo_id", "message_id", "draft_id"} {
		check(t, post[key], nil)
	}
	b.do("Recall", operation(with(sb, obj{"message_id": mid})))
	check(t, len(items(a.do("ListAlbumPhotos", list), "photos")), 0)
	b.expect("NOT_FOUND", "PublishAlbumPost", stale)
	a.expect("NOT_FOUND", "GetAlbumImage", with(sa, with(ref, obj{"variant": "full"})))
	check(t, c.do("GetPostImage", obj{"post_id": post["post_id"]})["content_type"], "image/jpeg")
	a.do("RemoveAlbumPhoto", operation(with(sa, with(ref, obj{"expected_version": 1}))))
	check(t, len(items(b.do("ListAlbumPhotos", with(sb, obj{"activity_id": id})), "photos")), 0)
}

func TestQB18PolicyCursorResetAndReplay(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b, viewer := f.register(), f.register(), f.register()
	post := func(d device) any {
		return d.do("CreatePost", operation(obj{"visibility": "public", "text": "分享"}))["post_id"]
	}
	liked, hidden := post(a), post(b)
	post(a)
	post(b)
	feed := obj{"feed": "recommended"}
	viewer.do("SetPostLike", operation(obj{"post_id": liked, "enabled": true}))
	viewer.do("RecordRecommendationFeedback", operation(obj{"action": "not_interested", "post_id": hidden}))
	seen := operation(obj{"action": "impression", "post_id": liked})
	viewer.do("RecordRecommendationFeedback", seen)
	old := storedEvent(t, f, "space", func(e p.Event) bool { return e.Change == "interaction" && e.Key == liked })
	open := operation(obj{"action": "open", "post_id": liked})
	viewer.do("RecordRecommendationFeedback", open)
	pump(t, f, "space")
	first := viewer.do("ListPosts", with(feed, obj{"limit": 1}))
	if one(t, first, "posts")["reason_code"] == "" || first["next"] == "" {
		t.Fatal("missing reason or cursor")
	}
	reduce := operation(obj{"author_id": a.uid, "enabled": true})
	check(t, viewer.do("SetAuthorReduction", reduce)["version"], 1)
	check(t, viewer.desktop().do("SetAuthorReduction", reduce)["version"], 1)
	viewer.expect("INVALID_ARGUMENT", "ListPosts", with(feed, obj{"cursor": first["next"]}))
	check(t, len(items(a.do("ListRecommendationPreferences", nil), "reduced_authors")), 0)
	assertReduced := func() {
		page := viewer.do("ListPosts", feed)
		check(t, page["policy_version"], 1)
		rows := items(page, "posts")
		check(t, len(rows), 2)
		check(t, rows[0].(obj)["author_id"], b.uid)
		check(t, rows[1].(obj)["author_id"], a.uid)
	}
	assertReduced()
	disarm := failReads(t, f.app.DB["recommendation"], recommendation.Feature{})
	assertReduced()
	disarm()
	viewer.expect("VERSION_CONFLICT", "ResetRankingPreferences", operation(obj{}))
	reset := operation(obj{"expected_version": 1})
	for range 2 {
		check(t, viewer.do("ResetRankingPreferences", reset)["version"], 2)
	}
	check(t, len(items(viewer.do("ListRecommendationPreferences", nil), "reduced_authors")), 0)
	check(t, viewer.do("GetPost", obj{"post_id": liked})["liked"], true)
	viewer.do("RecordRecommendationFeedback", open)
	viewer.do("SetFavorite", operation(obj{"post_id": liked, "enabled": true}))
	if e := f.app.Space.RebuildRecommendations(t.Context()); e != nil {
		t.Fatal(e)
	}
	pump(t, f, "space")
	// Deliver pre-reset events after the new favorite and the rebuilt snapshot.
	if err := f.app.Recommendation.Project(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	viewer.desktop().do("RecordRecommendationFeedback", seen)
	var sig recommendation.Preference
	if e := f.app.DB["recommendation"].Where(p.Fields{"uid": p.RankingActor(viewer.uid, 1), "post_id": liked}).Take(&sig).Error; e != nil {
		t.Fatal(e)
	}
	if sig.Liked || !sig.Favorited || sig.OpenedAt != 0 || sig.SeenAt != 0 {
		t.Fatal("reset leaked old signals", sig)
	}
	rows := items(viewer.do("ListPosts", feed), "posts")
	check(t, len(rows), 3)
	for _, raw := range rows {
		if raw.(obj)["post_id"] == hidden {
			t.Fatal("lost explicit exclusion")
		}
	}
}
