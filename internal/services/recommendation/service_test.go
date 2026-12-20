package recommendation

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	p "qingbook/internal/platform"
	recommendationpb "qingbook/internal/services/recommendation/proto"
)

func testService(t *testing.T) *Service {
	t.Helper()
	db, err := p.Open(t.Context(), "recommendation", "", t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := db.Migrate(t.Context(), Models); err != nil {
		t.Fatal(err)
	}
	return &Service{DB: db}
}

func TestProjectIndependentRevisionsAndRetraction(t *testing.T) {
	s := testService(t)
	ctx := t.Context()
	interaction := func(revision int64, actor string, liked, saved bool) p.Event {
		return p.Event{Kind: "post.engaged", Key: "post", Version: 1, Revision: revision, Change: "interaction", Actor: actor,
			Post: &p.PostFeatures{Active: true, Author: "author", CreatedAt: 1000, LikeCount: revision, Liked: liked, Favorited: saved}}
	}
	events := []p.Event{
		interaction(5, "alice", false, false),
		interaction(2, "bob", true, true),
		interaction(3, "alice", true, true),
		interaction(4, "bob", false, true),
		interaction(5, "carol", true, false), // backfill at a shared revision
	}
	var wg sync.WaitGroup
	for range 3 {
		for _, e := range events {
			wg.Go(func() {
				if err := s.Project(ctx, e); err != nil {
					t.Error(err)
				}
			})
		}
	}
	wg.Wait()
	for _, want := range []Preference{
		{PostID: "post", UID: "alice", Revision: 5},
		{PostID: "post", UID: "bob", Revision: 4, Favorited: true},
		{PostID: "post", UID: "carol", Revision: 5, Liked: true},
	} {
		var got Preference
		if err := s.DB.Where(p.Fields{"uid": want.UID}).Take(&got).Error; err != nil || got != want {
			t.Fatalf("preference = %+v, want %+v: %v", got, want, err)
		}
	}
	var f Feature
	if err := s.DB.Take(&f).Error; err != nil || f.Revision != 5 || f.LikeCount != 5 || !f.Active {
		t.Fatalf("feature = %+v: %v", f, err)
	}
	for _, event := range []p.Event{
		{Kind: "post.changed", Key: "post", Version: 2, Revision: 6, Post: &p.PostFeatures{}},
		events[0], {Kind: "message.changed", Key: "private", Version: 1, Revision: 1, Post: events[0].Post},
	} {
		if err := s.Project(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	var all []Feature
	if err := s.DB.Find(&all).Error; err != nil || len(all) != 1 || all[0] != (Feature{PostID: "post", Version: 2, Revision: 6}) {
		t.Fatalf("retracted feature resurrected or unrelated event ingested: %+v, %v", all, err)
	}
}

func TestRankingUsesTimeHeatAffinityAndExposure(t *testing.T) {
	now := p.Now()
	day := (24 * time.Hour).Milliseconds()
	pool := []Feature{
		{PostID: "fresh", Author: "a", CreatedAt: now},
		{PostID: "other", Author: "b", CreatedAt: now - day/4},
		{PostID: "earlier", Author: "b", CreatedAt: now - 7*day},
	}
	assertFirst := func(want string, prefs ...Preference) {
		t.Helper()
		got := rank(pool, prefs, now)
		if len(got) == 0 || got[0].PostId != want {
			t.Fatalf("ranking = %v, want %q first", got, want)
		}
	}
	assertFirst("fresh")
	assertFirst("other", Preference{PostID: "earlier", Liked: true})
	assertFirst("other", Preference{PostID: "earlier", Favorited: true})
	pool[2].PublicSince = 3
	assertFirst("fresh", Preference{PostID: "earlier", Revision: 2, Liked: true, Favorited: true})
	assertFirst("other", Preference{PostID: "earlier", Revision: 3, Liked: true})
	assertFirst("other", Preference{PostID: "earlier", OpenedAt: now})
	assertFirst("fresh", Preference{PostID: "earlier", OpenedAt: now - 8*day})
	assertFirst("other", Preference{PostID: "fresh", SeenAt: now})
	assertFirst("fresh", Preference{PostID: "fresh", SeenAt: now - day})
	pool[1].CommentCount = 2
	assertFirst("other")
	assertFirst("fresh", Preference{PostID: "other", Hidden: true})
	pool[1].CreatedAt = now - 4*day
	assertFirst("fresh")
}

func TestRankingDiversityAndExploration(t *testing.T) {
	now := p.Now()
	var pool []Feature
	for i, author := range []string{"a", "a", "b", "c", "d", "e", "new"} {
		pool = append(pool, Feature{PostID: fmt.Sprint(i), Author: author, CreatedAt: now, LikeCount: int64(6 - i)})
	}
	got := rank(pool, nil, now)
	if len(got) != len(pool) || got[0].PostId != "0" || got[1].PostId != "2" || got[4].PostId != "6" {
		t.Fatalf("expected diversity and exploration: %v", got)
	}
	seen := map[string]bool{}
	for _, item := range got {
		if seen[item.PostId] {
			t.Fatal("repeated candidate", item)
		}
		seen[item.PostId] = true
	}
}

func TestSnapshotPagingAndFeedback(t *testing.T) {
	s := testService(t)
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "viewer"})
	page := func(cursor string, limit int32) *recommendationpb.Candidates {
		t.Helper()
		response, err := s.GetCandidates(ctx, &recommendationpb.CandidateQuery{Cursor: cursor, Limit: limit})
		if err != nil {
			t.Fatal(err)
		}
		if !p.ValidID(response.RequestId) || response.StrategyVersion != strategyVersion {
			t.Fatal("missing ranking attribution")
		}
		return response
	}
	if !page("", 1).ColdStart {
		t.Fatal("missing cold-start marker")
	}
	now := p.Now()
	for i, author := range []string{"a", "b", "c", "d", "viewer"} {
		if err := s.Project(ctx, p.Event{Kind: "post.changed", Key: "post-" + author, Version: 1, Revision: 1,
			Post: &p.PostFeatures{Active: true, Author: author, CreatedAt: now - int64(i)}}); err != nil {
			t.Fatal(err)
		}
	}
	first := page("", 1)
	if len(first.Candidates) != 1 || first.Candidates[0].PostId != "post-a" || first.Next == "" || first.Next != first.Candidates[0].Cursor {
		t.Fatalf("unexpected first page: %v", first)
	}
	if err := s.Project(ctx, p.Event{Kind: "post.engaged", Key: "post-d", Version: 1, Revision: 2,
		Post: &p.PostFeatures{Active: true, Author: "d", CreatedAt: now - 3, LikeCount: 80}}); err != nil {
		t.Fatal(err)
	}
	if got := page("", 0); got.RequestId == first.RequestId || len(got.Candidates) != 4 || got.Candidates[0].PostId != "post-d" || got.Next != "" {
		t.Fatalf("new query did not reflect engagement or included own post: %v", got)
	}

	hide := p.Event{Kind: "post.feedback", Key: "post-b", Actor: "viewer", Change: "not_interested", Revision: 1}
	if err := s.Project(ctx, hide); err != nil {
		t.Fatal(err)
	}
	if got := page("", 0); got.Candidates[3].PostId != "post-b" {
		t.Fatalf("negative signal did not deprioritize candidate: %v", got)
	}
	s = &Service{DB: s.DB} // a different replica serves the existing cursor
	second := page(first.Next, 1)
	if len(second.Candidates) != 1 || second.Candidates[0].PostId != "post-b" || second.Next == "" || second.Next == first.Next {
		t.Fatalf("old cursor must retain its order: %v", second)
	}
	last := page(second.Next, 2)
	_, snapshotID, parseErr := p.ParseCursor(strings.TrimPrefix(first.Next, cursorPrefix))
	if parseErr != nil || snapshotID == first.RequestId || first.RequestId != second.RequestId || first.RequestId != last.RequestId {
		t.Fatal("pagination lost its original request identity")
	}
	if len(last.Candidates) != 2 || last.Candidates[0].PostId != "post-c" || last.Candidates[1].PostId != "post-d" || last.Next != "" {
		t.Fatalf("snapshot order changed: %v", last)
	}
	undo := hide
	undo.Revision, undo.Change = 2, "undo_not_interested"
	for _, e := range []p.Event{undo, hide, hide} {
		if err := s.Project(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	feedback := func(at int64, action string) error {
		_, err := s.RecordFeedback(ctx, &recommendationpb.Feedback{PostId: "post-b", Action: action, OccurredAt: at})
		return err
	}
	if err := feedback(now, "impression"); err != nil {
		t.Fatal(err)
	}
	for _, at := range []int64{now - 100, now - 50, now - 100} {
		if err := feedback(at, "open"); err != nil {
			t.Fatal(err)
		}
	}
	var preference Preference
	if err := s.DB.Where(p.Fields{"uid": "viewer", "post_id": "post-b"}).Take(&preference).Error; err != nil || preference.Hidden || preference.ExclusionRevision != 2 || preference.OpenedAt != now-50 || preference.SeenAt != now {
		t.Fatalf("out of order updates lost feedback: %+v, %v", preference, err)
	}
	if err := feedback(now, "unknown"); !errors.Is(err, p.Invalid) {
		t.Fatalf("invalid action accepted: %v", err)
	}
	other := p.WithIdentity(t.Context(), p.Identity{UID: "other"})
	query := &recommendationpb.CandidateQuery{Cursor: first.Next}
	if _, err := s.GetCandidates(other, query); !errors.Is(err, p.Invalid) {
		t.Fatalf("other viewer used cursor: %v", err)
	}
	if err := s.DB.Model(&Snapshot{}).Where(p.Fields{"uid": "viewer"}).Update("expires_at", 1).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetCandidates(ctx, query); !errors.Is(err, p.Invalid) {
		t.Fatalf("expired cursor accepted: %v", err)
	}
	if err := s.Cleanup(t.Context()); err != nil {
		t.Fatal(err)
	}
	var remaining int64
	if err := s.DB.Model(&Snapshot{}).Count(&remaining).Error; err != nil || remaining != 0 {
		t.Fatalf("snapshot cleanup: %d remaining, %v", remaining, err)
	}
}

func TestRejectInvalidQueries(t *testing.T) {
	s := testService(t)
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "viewer"})
	for _, r := range []*recommendationpb.CandidateQuery{{Limit: -1}, {Scene: "unsupported"}, {Cursor: "rec."}, {Cursor: p.Cursor(1, "public")}} {
		if _, err := s.GetCandidates(ctx, r); !errors.Is(err, p.Invalid) {
			t.Fatalf("accepted invalid request %v: %v", r, err)
		}
	}
	if _, err := s.GetCandidates(context.Background(), &recommendationpb.CandidateQuery{}); !errors.Is(err, p.Unauthorized) {
		t.Fatalf("accepted anonymous query: %v", err)
	}
}

func TestBoundedPoolAndPartialBatchResume(t *testing.T) {
	s := testService(t)
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "reader"})
	now := p.Now()
	pool := make([]Feature, poolSize+7)
	for i := range pool {
		suffix := fmt.Sprintf("%04d", i)
		pool[i] = Feature{
			PostID: "item-" + suffix, Author: "author-" + suffix, CreatedAt: now,
			Version: int64(i + 1), Revision: int64(i + 1), Active: true, PublicSince: 1,
		}
	}
	if err := s.DB.CreateInBatches(&pool, 64).Error; err != nil {
		t.Fatal(err)
	}
	// Simulate Space stopping partway through an over-fetched batch. A page
	// can resume from any consumed hit, with no skip at the next boundary.
	r := &recommendationpb.CandidateQuery{Limit: 500}
	consumed := 0
	for {
		page, err := s.GetCandidates(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Candidates) != min(100, poolSize-consumed) {
			t.Fatalf("unexpected batch size %d at %d", len(page.Candidates), consumed)
		}
		for _, hit := range page.Candidates {
			want := pool[len(pool)-1-consumed]
			if hit.PostId != want.PostID || hit.Version != want.Version {
				t.Fatalf("hit %d = %v, want %+v", consumed, hit, want)
			}
			consumed++
			r.Cursor = hit.Cursor
			if consumed == 23 {
				break
			}
		}
		if r.Cursor == "" {
			break
		}
	}
	if consumed != poolSize {
		t.Fatalf("consumed %d, want %d", consumed, poolSize)
	}
}
