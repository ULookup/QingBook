package tests

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/gorm"

	"qingbook/internal/app"
	"qingbook/internal/events"
	p "qingbook/internal/platform"
	"qingbook/internal/services/recommendation"
	"qingbook/internal/services/space"
)

// This also runs against distinct Space / Recommendation deployments.
// Never count the chronological fallback as proof that projection worked.
func TestRecommendedFeedPropagation(t *testing.T) {
	f := start(t, true)
	author, viewer := f.register(), f.register()
	post := author.do("CreatePost", operation(obj{"visibility": "public", "text": "推荐投影 " + p.Random(8)}))
	ref := obj{"post_id": post["post_id"]}
	viewer.do("SetFavorite", operation(with(ref, obj{"enabled": true})))
	query := obj{"feed": "recommended", "limit": 100}
	contains := func(page obj) bool {
		for _, item := range items(page, "posts") {
			if item.(obj)["post_id"] == ref["post_id"] {
				return true
			}
		}
		return false
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		page := viewer.do("ListPosts", query)
		if page["mode"] == "recommended" && contains(page) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("public post did not reach the recommendation service")
		}
		time.Sleep(100 * time.Millisecond)
	}
	for _, action := range []string{"impression", "open", "not_interested"} {
		args := operation(with(ref, obj{"action": action}))
		viewer.do("RecordRecommendationFeedback", args)
		viewer.viaGateway(1).do("RecordRecommendationFeedback", args)
	}
	check(t, contains(viewer.do("ListPosts", query)), false)
	author.do("DeletePost", operation(with(ref, obj{"expected_version": 1})))
	check(t, contains(viewer.do("ListPosts", query)), false)
}

func TestRebuildRecommendationSignals(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	db := f.app.DB["space"]
	ctx := t.Context()
	var posts []space.Post
	var likes []space.Interaction
	for i := 0; i < 104; i++ {
		post := space.Post{PostID: fmt.Sprintf("p%03d", i), Author: "owner", CreatedAt: 1, UpdatedAt: 1, Version: 1, Visibility: "public", BodyText: "old body"}
		switch i {
		case 1:
			post.Visibility = "private"
		case 2:
			post.Version = 2
		case 3:
			post.ParentID = "p000"
		case 4:
			post.Deleted = true
		default:
			post.LikeCount = 1
		}
		posts = append(posts, post)
		likes = append(likes, space.Interaction{UID: "legacy", PostID: post.PostID, Liked: true})
	}
	for i := 0; i < 110; i++ {
		likes = append(likes, space.Interaction{UID: fmt.Sprintf("old-%03d", i), PostID: "p000", SavedAt: 10})
	}
	if err := db.CreateInBatches(&posts, 80).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.CreateInBatches(&likes, 80).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&space.PublicInteraction{PostID: "p000", UID: "legacy", PublicSince: 1}).Error; err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := f.app.Space.RebuildRecommendations(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var rows []p.Outbox
	if err := db.Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	var batch []p.Event
	for _, row := range rows {
		var e p.Event
		if err := json.Unmarshal(row.Payload, &e); err != nil || strings.Contains(string(row.Payload), "old body") {
			t.Fatal("unsafe event", err)
		}
		batch = append(batch, e)
	}
	shared, rank := events.SplitTopics(batch)
	if len(shared) != 0 || len(rank) != 428 {
		t.Fatalf("unexpected replay count: %d shared, %d ranked", len(shared), len(rank))
	}
	slices.SortFunc(rank, func(a, b p.Event) int { return int(b.Revision - a.Revision) })
	if err := f.app.Project(ctx, rank); err != nil {
		t.Fatal(err)
	}
	rec := f.app.DB["recommendation"]
	var active, signals int64
	if err := rec.Model(&recommendation.Feature{}).Where(p.Fields{"active": true}).Count(&active).Error; err != nil || active != 101 {
		t.Fatalf("active=%d %v", active, err)
	}
	if err := rec.Model(&recommendation.Preference{}).Count(&signals).Error; err != nil || signals != 210 {
		t.Fatalf("signals=%d %v", signals, err)
	}
	var pref recommendation.Preference
	if err := rec.Where(p.Fields{"uid": "legacy", "post_id": "p000"}).Take(&pref).Error; err != nil || pref.Liked || pref.Favorited {
		t.Fatal("rebuild revived a cancelled interest", err)
	}
	var pending int64
	if err := db.Model(&space.PostProjection{}).Where(p.Fields{"pending": true}).Count(&pending).Error; err != nil || pending != 0 {
		t.Fatal("recommendation rebuild dirtied search index")
	}
}

// Fail the database insert inside the source transaction. A retry with the
// original operation ID must still be able to commit one complete change.
func TestPostProjectionRollbackAndRetry(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	author, viewer := f.register(), f.register()
	db := f.app.DB["space"]
	var offline atomic.Bool
	if err := db.Callback().Create().Before("gorm:create").Register("test:space_outbox_offline", func(tx *gorm.DB) {
		if offline.Load() && tx.Statement.Table == (p.Outbox{}).TableName() {
			_ = tx.AddError(errors.New("outbox unavailable"))
		}
	}); err != nil {
		t.Fatal(err)
	}
	count := func(model any, want int64) {
		t.Helper()
		var n int64
		if err := db.Model(model).Count(&n).Error; err != nil || n != want {
			t.Fatalf("count %T = %d, want %d, err %v", model, n, want, err)
		}
	}
	create := operation(obj{"visibility": "public", "text": "回滚与重试"})
	offline.Store(true)
	author.expect("UNAVAILABLE", "CreatePost", create)
	count(&space.Post{}, 0)
	count(&space.PostProjection{}, 0)
	count(&p.Outbox{}, 0)
	offline.Store(false)
	post := author.do("CreatePost", create)
	check(t, author.do("CreatePost", create)["post_id"], post["post_id"])
	count(&space.Post{}, 1)
	count(&space.PostProjection{}, 1)
	feedback := operation(obj{"post_id": post["post_id"], "action": "not_interested"})
	offline.Store(true)
	viewer.expect("UNAVAILABLE", "RecordRecommendationFeedback", feedback)
	count(&space.RecommendationExclusion{}, 0)
	offline.Store(false)
	viewer.do("RecordRecommendationFeedback", feedback)
	viewer.do("RecordRecommendationFeedback", feedback)
	var hidden space.RecommendationExclusion
	if err := db.Take(&hidden).Error; err != nil || !hidden.Hidden || hidden.Revision != 1 {
		t.Fatalf("unexpected exclusion %+v, %v", hidden, err)
	}
	var rows []p.Outbox
	if err := db.Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	for _, row := range rows {
		var e p.Event
		if err := json.Unmarshal(row.Payload, &e); err != nil {
			t.Fatal(err)
		}
		seen[e.Kind]++
	}
	check(t, seen["post.changed"], 1)
	check(t, seen["post.feedback"], 1)
}

func TestPostModerationProjectionFollowsReportedVersion(t *testing.T) {
	token := p.Random(32)
	f := start(t, false, func(c *app.Config) { c.ModerationToken = token })
	author, viewer := f.register(), f.register()
	post := author.do("CreatePost", operation(obj{"visibility": "public", "text": "原帖"}))
	id := post["post_id"].(string)
	report := func() string {
		r := viewer.do("ReportContent", operation(obj{"post_id": id, "reason": "核实版本"}))
		return f.app.AdminURL + "/admin/v1/reports/" + r["report_id"].(string)
	}
	old := report()
	author.do("UpdatePost", operation(obj{"post_id": id, "expected_version": 1, "visibility": "public", "text": "已更正"}))
	current := report()
	for i, url := range []string{old, current} {
		management(t, "PUT", url, token, obj{"status": "upheld", "reason": "已核实"}, 200)
		var head space.PostProjection
		want := int64(i + 2)
		if err := f.app.DB["space"].Where(p.Fields{"post_id": id}).Take(&head).Error; err != nil || head.Revision != want || head.Version != want || !head.Pending || (head.PublicSince > 0) != (i == 0) {
			t.Fatalf("after verdict %d: projection %+v, %v", i, head, err)
		}
		check(t, len(items(viewer.do("SearchPosts", obj{"query": "已更正"}), "posts")), 1-i)
	}
}
