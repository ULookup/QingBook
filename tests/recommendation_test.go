package tests

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
	"qingbook/internal/services/recommendation"
	"qingbook/internal/services/space"
	spacepb "qingbook/internal/services/space/proto"
)

func TestRecommendedFeedAndFeedback(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b, viewer := f.register(), f.register(), f.register()
	post := func(owner device, visibility string) any {
		return owner.do("CreatePost", operation(obj{"visibility": visibility, "text": "分享生活"}))["post_id"]
	}
	first, second := post(a, "public"), post(b, "public")
	self, friends := post(viewer, "public"), post(a, "friends")
	repost := b.do("CreatePost", operation(obj{"visibility": "public", "repost_id": first}))["post_id"]
	viewer.do("SetPostLike", operation(obj{"post_id": first, "enabled": true}))
	viewer.do("SetFavorite", operation(obj{"post_id": first, "enabled": true}))
	query := obj{"feed": "recommended"}
	latest := viewer.do("ListPosts", with(query, obj{"limit": 1}))
	check(t, latest["mode"], "latest")
	check(t, latest["next"], "")
	check(t, len(items(latest, "posts")), 1)

	// Deliver each event twice to exercise the local projection's retry path.
	pump(t, f, "space")
	check(t, viewer.do("ListPosts", obj{"feed": "public"})["mode"], "")
	page := viewer.do("ListPosts", with(query, obj{"limit": 1}))
	check(t, page["mode"], "recommended")
	if page["request_id"] != nil || page["strategy_version"] != nil {
		t.Fatal("internal ranking metadata escaped to the client")
	}
	check(t, one(t, page, "posts")["post_id"], first)
	if page["next"] == "" {
		t.Fatal("missing recommendation cursor")
	}
	more := with(query, obj{"cursor": page["next"]})
	tail := viewer.do("ListPosts", more)
	check(t, one(t, tail, "posts")["post_id"], second)
	check(t, tail["next"], "")
	a.expect("INVALID_ARGUMENT", "ListPosts", more)
	viewer.expect("INVALID_ARGUMENT", "ListPosts", with(query, obj{"author_id": a.uid}))
	viewer.expect("INVALID_ARGUMENT", "ListPosts", with(query, obj{"cursor": "invalid"}))
	viewer.expect("INVALID_ARGUMENT", "ListPosts", with(query, obj{"limit": -1}))

	const feedback = "RecordRecommendationFeedback"
	for _, id := range []any{self, friends, repost} {
		viewer.expect("NOT_FOUND", feedback, operation(obj{"post_id": id, "action": "open"}))
	}
	viewer.expect("INVALID_ARGUMENT", feedback, operation(obj{"post_id": first, "action": "invalid"}))
	viewer.do(feedback, operation(obj{"post_id": first, "action": "impression"}))
	viewer.do(feedback, operation(obj{"post_id": first, "action": "open"}))
	check(t, one(t, viewer.do("ListPosts", with(query, obj{"limit": 1})), "posts")["post_id"], second)
	hide := operation(obj{"post_id": second, "action": "not_interested"})
	viewer.do(feedback, hide)
	viewer.do(feedback, hide)
	viewer.expect("IDEMPOTENCY_CONFLICT", feedback, with(hide, obj{"action": "open"}))
	check(t, len(items(viewer.do("ListPosts", more), "posts")), 0)
	check(t, one(t, viewer.do("ListPosts", query), "posts")["post_id"], first)
	viewer.do(feedback, operation(obj{"post_id": first, "action": "not_interested"}))
	empty := viewer.do("ListPosts", query)
	check(t, empty["mode"], "recommended")
	check(t, len(items(empty, "posts")), 0)
	pump(t, f, "space")
	disarm := failReads(t, f.app.DB["recommendation"], recommendation.Feature{})
	degraded := viewer.do("ListPosts", query)
	check(t, degraded["mode"], "latest")
	check(t, len(items(degraded, "posts")), 0)
	viewer.do(feedback, operation(obj{"post_id": second, "action": "undo_not_interested"}))
	viewer.do(feedback, hide)
	check(t, one(t, viewer.do("ListPosts", query), "posts")["post_id"], second)
	disarm()
	// An undo takes effect even before the ranker receives its event.
	check(t, one(t, viewer.do("ListPosts", query), "posts")["post_id"], second)
	pump(t, f, "space")
	check(t, one(t, viewer.do("ListPosts", query), "posts")["post_id"], second)
}

func TestRecommendedFeedReauthorizesStaleCandidates(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	viewer, a, b, blocked, disabled := f.register(), f.register(), f.register(), f.register(), f.register()
	b.connect(viewer)
	post := func(owner device) any {
		return owner.do("CreatePost", operation(obj{"visibility": "public", "text": "原版"}))["post_id"]
	}
	survivor := post(b)
	edited, friends, deleted := post(b), post(b), post(b)
	post(blocked)
	post(disabled)
	leader := post(a)
	viewer.do("SetPostLike", operation(obj{"post_id": leader, "enabled": true}))
	pump(t, f, "space")
	query := obj{"feed": "recommended", "limit": 1}
	page := viewer.do("ListPosts", query)
	check(t, one(t, page, "posts")["post_id"], leader)
	cursor := page["next"].(string)

	// Leave the projection stale. The viewer may still read the friends-only
	// post directly, but it must disappear from the public recommendations.
	b.do("UpdatePost", operation(obj{"post_id": friends, "visibility": "friends", "text": "仅好友", "expected_version": 1}))
	check(t, viewer.do("GetPost", obj{"post_id": friends})["text"], "仅好友")
	b.do("UpdatePost", operation(obj{"post_id": edited, "visibility": "public", "text": "新版", "expected_version": 1}))
	b.do("DeletePost", operation(obj{"post_id": deleted, "expected_version": 1}))
	viewer.do("ChangeContact", operation(obj{"action": "block", "user_id": blocked.uid}))
	if err := f.app.Auth.SetEnabled(t.Context(), disabled.uid, false); err != nil {
		t.Fatal(err)
	}
	remaining := viewer.do("ListPosts", with(query, obj{"cursor": cursor}))
	check(t, one(t, remaining, "posts")["post_id"], survivor)
	if remaining["next"] != "" {
		last := viewer.do("ListPosts", with(query, obj{"cursor": remaining["next"]}))
		check(t, len(items(last, "posts")), 0)
		check(t, last["next"], "")
	}
	check(t, len(items(viewer.do("ListPosts", obj{"feed": "recommended"}), "posts")), 2)
	pump(t, f, "space")
	current := viewer.do("ListPosts", obj{"feed": "recommended"})
	check(t, len(items(current, "posts")), 3)

	// An unavailable ranker cannot authorize content or switch an existing
	// cursor over to the chronological feed.
	disarmPool := failReads(t, f.app.DB["recommendation"], recommendation.Feature{})
	defer disarmPool()
	disarmSnapshot := failReads(t, f.app.DB["recommendation"], recommendation.Snapshot{})
	defer disarmSnapshot()
	viewer.expect("UNAVAILABLE", "ListPosts", with(query, obj{"cursor": cursor}))
	fallback := viewer.do("ListPosts", obj{"feed": "recommended"})
	check(t, fallback["mode"], "latest")
	check(t, fallback["next"], "")
	check(t, len(items(fallback, "posts")), 3)
}

func TestRecommendationFeedbackRetryAndVisibilityCycle(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, viewer := f.register(), f.register()
	post := a.do("CreatePost", operation(obj{"visibility": "public", "text": "公开原创"}))["post_id"]
	const feedback = "RecordRecommendationFeedback"
	query := obj{"feed": "recommended"}
	hide := operation(obj{"post_id": post, "action": "not_interested"})
	viewer.do(feedback, hide)
	cold := viewer.do("ListPosts", query)
	check(t, cold["mode"], "latest")
	check(t, len(items(cold, "posts")), 0)
	pump(t, f, "space")
	a.do("UpdatePost", operation(obj{"post_id": post, "visibility": "private", "text": "暂时隐藏", "expected_version": 1}))
	a.do("UpdatePost", operation(obj{"post_id": post, "visibility": "public", "text": "重新公开", "expected_version": 2}))
	pump(t, f, "space")
	check(t, len(items(viewer.do("ListPosts", query), "posts")), 0)
	viewer.do(feedback, operation(obj{"post_id": post, "action": "undo_not_interested"}))
	check(t, one(t, viewer.do("ListPosts", query), "posts")["post_id"], post)

	// Space has already committed its receipt when the ranker fails. Retry
	// must apply the positive signal at its original time, exactly once.
	db := f.app.DB["recommendation"]
	var timestamp atomic.Int64
	disarm := failUpdate(t, db, recommendation.Preference{}.TableName(), "seen_at", func(v any) bool {
		timestamp.Store(v.(int64))
		return true
	})
	open := operation(obj{"post_id": post, "action": "open"})
	viewer.expect("UNAVAILABLE", feedback, open)
	disarm()
	if timestamp.Load() <= 0 {
		t.Fatal("missing original open time")
	}
	viewer.do(feedback, open)
	viewer.do(feedback, open)
	var pref recommendation.Preference
	if err := db.Where(p.Fields{"uid": viewer.uid, "post_id": post}).Take(&pref).Error; err != nil {
		t.Fatal(err)
	}
	check(t, pref.OpenedAt, timestamp.Load())
	check(t, pref.SeenAt, timestamp.Load())
}

func TestRecommendationExclusionRebuild(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	// Cross a full batch boundary within a viewer and then change viewers.
	rows := make([]space.RecommendationExclusion, 270)
	for i := range rows {
		rows[i] = space.RecommendationExclusion{
			UID: fmt.Sprintf("viewer-%d", i/260), PostID: fmt.Sprintf("post-%03d", i),
			Revision: int64(i + 1), Hidden: i%2 == 0,
		}
	}
	if err := f.app.DB["space"].CreateInBatches(&rows, 100).Error; err != nil {
		t.Fatal(err)
	}
	if err := f.app.Space.RebuildExclusions(t.Context()); err != nil {
		t.Fatal(err)
	}
	pump(t, f, "space")
	pump(t, f, "space")
	var prefs []recommendation.Preference
	if err := f.app.DB["recommendation"].Order(p.Asc("post_id")).Find(&prefs).Error; err != nil {
		t.Fatal(err)
	}
	check(t, len(prefs), len(rows))
	for i, pref := range prefs {
		if pref.PostID != rows[i].PostID || pref.UID != rows[i].UID || pref.Hidden != rows[i].Hidden || pref.ExclusionRevision != rows[i].Revision {
			t.Fatalf("exclusion %d restored incorrectly: %+v", i, pref)
		}
	}
}

func TestRecommendationTraceAcrossPages(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	author, viewer := f.register(), f.register()
	for _, text := range []string{"第一篇", "第二篇"} {
		author.do("CreatePost", operation(obj{"visibility": "public", "text": text}))
	}
	pump(t, f, "space")
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: viewer.uid, Session: viewer.sid})
	q := &spacepb.FeedQuery{Feed: "recommended", Limit: 1}
	for range 2 {
		req, span := provider.Tracer("test").Start(ctx, "ListPosts")
		page, err := f.app.Space.ListPosts(req, q)
		span.End()
		if err != nil || len(page.Posts) != 1 || page.Mode != "recommended" {
			t.Fatal(page, err)
		}
		q.Cursor = page.Next
	}
	var first string
	for _, span := range recorder.Ended() {
		fields := map[string]string{}
		for _, attr := range span.Attributes() {
			fields[string(attr.Key)] = attr.Value.AsString()
		}
		id := fields["recommendation.request_id"]
		if !p.ValidID(id) || id == viewer.uid || fields["recommendation.strategy_version"] == "" || first != "" && id != first {
			t.Fatal("missing or inconsistent ranking trace")
		}
		first = id
	}
	if first == "" || len(recorder.Ended()) != 2 || q.Cursor != "" {
		t.Fatal("missing paginated ranking spans")
	}
}
