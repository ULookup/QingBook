package tests

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
	searchpb "qingbook/internal/services/search/proto"
	"qingbook/internal/services/space"
	spacepb "qingbook/internal/services/space/proto"
)

func TestSearchPublicPosts(t *testing.T) {
	f := start(t, true)
	a, b := f.register(), f.register()
	a.connect(b)
	base := "青书🚲%_A" + p.Random(5)
	find := func(d device, query string) []any { return items(d.do("SearchPosts", obj{"query": query}), "posts") }
	create := func(visibility string) obj {
		return a.do("CreatePost", operation(obj{"text": base, "visibility": visibility}))
	}
	create("private")
	create("friends")
	first := create("public")
	b.do("CreatePost", operation(obj{"visibility": "public", "text": base, "repost_id": first["post_id"]}))
	second := create("public")
	check(t, len(find(a, base)), 2)
	check(t, len(find(b, base)), 2)
	check(t, len(find(b, strings.ToLower(base))), 0)
	top := b.do("SearchPosts", obj{"query": base, "limit": 1})
	later := b.viaGateway(1).do("SearchPosts", obj{"query": base, "limit": 1, "cursor": top["next"]})
	x, y := one(t, top, "posts"), one(t, later, "posts")
	if x["post_id"] == y["post_id"] || x["created_at"].(string) < y["created_at"].(string) {
		t.Fatal("unstable post search cursor")
	}
	for _, bad := range []obj{{}, {"query": " "}, {"query": strings.Repeat("猫", 129)}, {"query": base, "cursor": "bad"}, {"query": base, "from_time": 2, "to_time": 1}, {"query": base, "limit": -1}} {
		b.expect("INVALID_ARGUMENT", "SearchPosts", bad)
	}
	check(t, len(items(b.do("SearchPosts", obj{"query": base, "to_time": "1"}), "posts")), 0)
	for _, name := range []string{"ReadPostIndex", "ConfirmPostIndex", "ReadMessageIndex", "FindPosts", "FindMessages", "GetCandidates", "RecordFeedback"} {
		b.expect("INVALID_ARGUMENT", name, obj{})
	}
	a.do("UpdatePost", operation(obj{"post_id": first["post_id"], "text": base, "expected_version": 1, "visibility": "friends"}))
	check(t, b.do("GetPost", obj{"post_id": first["post_id"]})["visibility"], "friends")
	check(t, len(find(a, base)), 1)
	check(t, len(find(b, base)), 1)
	a.do("DeletePost", operation(obj{"post_id": second["post_id"], "expected_version": 1}))
	check(t, len(find(b, base)), 0)
}

type postSearchClient struct {
	searchpb.SearchClient
	find func(context.Context, *searchpb.Query) (*searchpb.Hits, error)
}

func (c postSearchClient) FindPosts(ctx context.Context, r *searchpb.Query, _ ...grpc.CallOption) (*searchpb.Hits, error) {
	return c.find(ctx, r)
}

func TestPostIndexPendingAndVisibility(t *testing.T) {
	token := p.Random(32)
	f := start(t, false, func(c *app.Config) { c.IndexToken = token })
	a, b := f.register(), f.register()
	post := a.do("CreatePost", operation(obj{"visibility": "public", "text": "原文"}))
	id := post["post_id"].(string)
	user := p.WithIdentity(t.Context(), p.Identity{UID: b.uid})
	spaceClient := f.app.RPC.Space
	read := &searchpb.IndexRead{Ids: []string{id}}
	for _, untrusted := range []context.Context{user, p.WithIndexReader(user, p.Random(32))} {
		if _, err := spaceClient.ReadPostIndex(untrusted, read); p.Code(err) != "FORBIDDEN" {
			t.Fatalf("source was not restricted: %v", err)
		}
		if _, err := spaceClient.ConfirmPostIndex(untrusted, &searchpb.IndexBatch{}); p.Code(err) != "FORBIDDEN" {
			t.Fatal(err)
		}
	}
	idx := p.WithIndexReader(user, token)
	doc, err := spaceClient.ReadPostIndex(idx, read)
	if err != nil || len(doc.Documents) != 1 || doc.Documents[0].Text != "原文" || !doc.Documents[0].Active {
		t.Fatalf("source error %v %v", doc, err)
	}
	at := doc.Documents[0].CreatedAt
	var hits []*searchpb.Hit
	// A separate handler avoids mutating the running gRPC service.
	s := &space.Service{DB: f.app.DB["space"], Auth: f.app.RPC.Auth, Friend: f.app.RPC.Friend, Search: postSearchClient{find: func(ctx context.Context, r *searchpb.Query) (*searchpb.Hits, error) {
		return &searchpb.Hits{Hits: hits}, nil
	}}}
	expect := func(text string, n int) {
		t.Helper()
		page, err := s.SearchPosts(user, &spacepb.PostSearch{Query: text})
		if err != nil || len(page.Posts) != n {
			t.Fatalf("expected %d for %q, got %v, %v", n, text, page, err)
		}
	}
	confirm := func(version int64) {
		t.Helper()
		_, err := spaceClient.ConfirmPostIndex(idx, &searchpb.IndexBatch{Documents: []*searchpb.Document{{Id: id, Version: version}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	expect("原文", 1)
	hits = []*searchpb.Hit{{Id: id, Version: 1, CreatedAt: at}}
	expect("原文", 1)
	a.do("UpdatePost", operation(obj{"visibility": "public", "text": "新正文", "post_id": id, "expected_version": 1}))
	confirm(1)
	expect("新正文", 1)
	expect("原文", 0)
	confirm(2)
	confirm(2)
	// Stale hits, false positives and post-edit replay cannot supply text.
	expect("新正文", 0)
	hits[0].Version = 2
	expect("新正文", 1)
	expect("原文", 0)
	block := a.do("GetContact", obj{"user_id": b.uid})
	a.do("ChangeContact", operation(obj{"user_id": b.uid, "action": "block", "expected_version": block["version"]}))
	expect("新正文", 0)
	a.do("UpdatePost", operation(obj{"visibility": "private", "text": "新正文", "post_id": id, "expected_version": 2}))
	hidden, err := spaceClient.ReadPostIndex(idx, read)
	if err != nil || len(hidden.Documents) != 1 || hidden.Documents[0].Version != 3 || hidden.Documents[0].Active ||
		hidden.Documents[0].Text != "" || hidden.Documents[0].CreatedAt != 0 {
		t.Fatal("private content escaped")
	}
	a.do("DeletePost", operation(obj{"post_id": id, "expected_version": 3}))
	deleted, err := spaceClient.ReadPostIndex(idx, read)
	if err != nil || len(deleted.Documents) != 1 || deleted.Documents[0].Version != 4 || deleted.Documents[0].Active ||
		deleted.Documents[0].Text != "" {
		t.Fatal("missing tombstone")
	}
	confirm(3)
	var head space.PostProjection
	if err := s.DB.Where(p.Fields{"post_id": id}).Take(&head).Error; err != nil || !head.Pending || head.Version != 4 {
		t.Fatal("late ack erased pending delete")
	}
	confirm(4)
}

func TestSearchPostsSparseScanAndFallback(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b := f.register(), f.register()
	rows := make([]space.Post, 805)
	for i := range rows {
		rows[i] = space.Post{PostID: fmt.Sprintf("post-%04d", i), Author: a.uid, CreatedAt: 100, UpdatedAt: 100, Version: 1, Visibility: "public", BodyText: "other"}
	}
	rows[0].BodyText = "猫 C++ 13:30"
	db := f.app.DB["space"]
	if err := db.CreateInBatches(&rows, 50).Error; err != nil {
		t.Fatal(err)
	}
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: b.uid})
	// The source contains a match on a later page. A healthy empty index
	// must not start a SQL scan or manufacture a continuation.
	for _, rejected := range []error{nil, p.Forbidden, p.Invalid, p.Limited} {
		s := &space.Service{DB: db, Auth: f.app.RPC.Auth, Friend: f.app.RPC.Friend, Search: postSearchClient{find: func(context.Context, *searchpb.Query) (*searchpb.Hits, error) {
			return &searchpb.Hits{}, rejected
		}}}
		page, err := s.SearchPosts(ctx, &spacepb.PostSearch{Query: "猫"})
		if err != rejected || rejected == nil && (page == nil || len(page.Posts) != 0 || page.Next != "") {
			t.Fatalf("unexpected fallback for %v: %v %v", rejected, page, err)
		}
	}
	for _, mode := range []string{"offline", "invalid", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			s := &space.Service{DB: db, Auth: f.app.RPC.Auth, Friend: f.app.RPC.Friend, Search: postSearchClient{find: func(ctx context.Context, q *searchpb.Query) (*searchpb.Hits, error) {
				switch mode {
				case "invalid":
					return &searchpb.Hits{HasMore: true}, nil
				case "timeout":
					<-ctx.Done()
					return nil, ctx.Err()
				default:
					return nil, p.Unavailable
				}
			}}}
			q := &spacepb.PostSearch{Query: "猫", FromTime: 100, ToTime: 100}
			page, err := s.SearchPosts(ctx, q)
			if err != nil || page.Next == "" || len(page.Posts) != 0 {
				t.Fatalf("scan exceeded budget: %v %v", err, page)
			}
			q.Cursor = page.Next
			page, err = s.SearchPosts(ctx, q)
			if err != nil || len(page.Posts) != 1 || page.Posts[0].PostId != rows[0].PostID || page.Next != "" {
				t.Fatal("sparse continuation lost a result")
			}
		})
	}
}

// An acknowledgement may race a query: the pending set can include a newer
// version of a stale hit, a hit also visible in ES, and rows missing from ES.
// All posts deliberately share a timestamp to exercise the ID tie-breaker.
func TestSearchPostsMergesPendingAcrossEqualTimePages(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	author, viewer := f.register(), f.register()
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: viewer.uid})
	db := f.app.DB["space"]
	var posts []space.Post
	var pending []space.PostProjection
	var indexed []*searchpb.Hit
	var want []string
	// The pending set exceeds one full page even before overlapping hits.
	for i := 212; i > 0; i-- {
		id := fmt.Sprintf("p-%03d", i)
		row := space.Post{PostID: id, Author: author.uid, CreatedAt: 100, UpdatedAt: 100, Version: 1, Visibility: "public", BodyText: "目标"}
		if i <= 105 {
			indexed = append(indexed, &searchpb.Hit{Id: id, Version: 1, CreatedAt: 100})
		}
		if i >= 103 || i == 3 {
			if i == 103 || i == 3 {
				row.Version = 2
			}
			if i == 103 || i == 111 {
				row.BodyText = "已更改"
			}
			pending = append(pending, space.PostProjection{PostID: id, CreatedAt: 100, Version: row.Version, Revision: row.Version, Pending: true, PublicSince: 1})
		}
		posts = append(posts, row)
		if row.BodyText == "目标" {
			want = append(want, id)
		}
	}
	if err := db.CreateInBatches(&posts, 40).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&pending).Error; err != nil {
		t.Fatal(err)
	}
	calls := 0
	index := postSearchClient{find: func(ctx context.Context, q *searchpb.Query) (*searchpb.Hits, error) {
		calls++
		out := new(searchpb.Hits)
		for _, hit := range indexed {
			if q.BeforeTime > 0 && hit.Id >= q.BeforeId {
				continue
			}
			if len(out.Hits) == int(q.Limit) {
				out.HasMore = true
				break
			}
			out.Hits = append(out.Hits, hit)
		}
		return out, nil
	}}
	s := &space.Service{DB: db, Auth: f.app.RPC.Auth, Friend: f.app.RPC.Friend, Search: index}
	q := &spacepb.PostSearch{Query: "目标", Limit: 100}
	var got []string
	for range 3 {
		page, err := s.SearchPosts(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		if calls == 0 {
			t.Fatal("large pending set bypassed a healthy index")
		}
		for _, post := range page.Posts {
			got = append(got, post.PostId)
		}
		q.Cursor = page.Next
		if page.Next == "" {
			break
		}
	}
	if calls < 2 || q.Cursor != "" || !slices.Equal(got, want) {
		t.Fatalf("merged page lost order or rows, calls=%d got %v, want %v", calls, got, want)
	}
}
