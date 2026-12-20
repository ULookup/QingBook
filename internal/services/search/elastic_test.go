package search

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"

	"google.golang.org/grpc"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	storepb "qingbook/internal/services/message-store/proto"
	searchpb "qingbook/internal/services/search/proto"
	spacepb "qingbook/internal/services/space/proto"
)

type sources struct {
	spacepb.SpaceClient
	storepb.MessageStoreClient
	posts, messages func(*searchpb.IndexRead) (*searchpb.IndexBatch, error)
	confirm         func(*searchpb.IndexBatch) error
}

func (s *sources) ReadPostIndex(_ context.Context, r *searchpb.IndexRead, _ ...grpc.CallOption) (*searchpb.IndexBatch, error) {
	return s.posts(r)
}
func (s *sources) ReadMessageIndex(_ context.Context, r *searchpb.IndexRead, _ ...grpc.CallOption) (*searchpb.IndexBatch, error) {
	return s.messages(r)
}
func (s *sources) ConfirmPostIndex(_ context.Context, r *searchpb.IndexBatch, _ ...grpc.CallOption) (*commonpb.Empty, error) {
	return &commonpb.Empty{}, s.confirm(r)
}

func liveElastic(t testing.TB) *Service {
	t.Helper()
	endpoint := os.Getenv("QS_TEST_ELASTICSEARCH")
	if endpoint == "" {
		t.Skip("[requires:elasticsearch] set QS_TEST_ELASTICSEARCH to an isolated Elasticsearch test node")
	}
	s, err := New(Config{URL: endpoint, Prefix: p.ID("qs-test")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		defer s.Close()
		for _, index := range []string{s.posts, s.messages} {
			if code, err := s.request(context.Background(), http.MethodDelete, "/"+index, nil, new(object)); err != nil && code != http.StatusNotFound {
				t.Error("failed to clean up", index)
			}
		}
	})
	for range 2 {
		if err := s.Ensure(t.Context()); err != nil {
			t.Fatal("ensure", err)
		}
	}
	return s
}

func TestElasticsearch(t *testing.T) {
	s := liveElastic(t)
	reader, err := New(s.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	ctx := t.Context()
	if _, err := s.FindPosts(ctx, &searchpb.Query{Query: "A"}); err != p.Unavailable {
		t.Fatal("empty index must be unavailable before the initial scan")
	}
	const text = "AaA 中文，Go 👩‍💻!\nTeSt #a a;b+e\u0301"
	first := &searchpb.Document{Id: "a", Text: text, CreatedAt: 10, Version: 1, Active: true}
	second := &searchpb.Document{Id: "b", Text: text, CreatedAt: 10, Version: 4, Active: true}
	hidden := &searchpb.Document{Id: "deleted", Text: text, Version: 3}
	msg := &searchpb.Document{Id: "m", ConversationId: "chat", Text: text, Seq: 1, CreatedAt: 10, Version: 2, Active: true}
	next := &searchpb.Document{Id: "n", ConversationId: "chat", Text: text, Seq: 3, CreatedAt: 20, Version: 3, Active: true}
	other := &searchpb.Document{Id: "m", ConversationId: "else", Text: "other chat", Seq: 1, CreatedAt: 15, Version: 1, Active: true}
	var confirmed int
	src := &sources{
		posts: func(r *searchpb.IndexRead) (*searchpb.IndexBatch, error) {
			if len(r.Ids) > 0 {
				return &searchpb.IndexBatch{Documents: []*searchpb.Document{second}}, nil
			}
			return &searchpb.IndexBatch{Documents: []*searchpb.Document{first, second, hidden}}, nil
		},
		confirm: func(b *searchpb.IndexBatch) error {
			for _, d := range b.Documents {
				if d.Id == "" || d.Version < 1 || d.Text != "" {
					t.Fatal("confirmation contains more or less than an index reference")
				}
				confirmed++
			}
			return nil
		},
		messages: func(r *searchpb.IndexRead) (*searchpb.IndexBatch, error) {
			switch {
			case r.ConversationId == "" && r.Cursor == "":
				return &searchpb.IndexBatch{Next: "next-shard"}, nil
			case r.Cursor == "next-shard":
				return &searchpb.IndexBatch{Documents: []*searchpb.Document{{ConversationId: "chat", Seq: 4}, {ConversationId: "else", Seq: 1}}}, nil
			case r.ConversationId == "else":
				return &searchpb.IndexBatch{Documents: []*searchpb.Document{other}, ThroughSeq: 1}, nil
			case r.AfterSeq == 0:
				return &searchpb.IndexBatch{Documents: []*searchpb.Document{msg}, ThroughSeq: 2}, nil
			case r.AfterSeq == 2:
				return &searchpb.IndexBatch{Documents: []*searchpb.Document{next}, ThroughSeq: 4}, nil
			default:
				return &searchpb.IndexBatch{ThroughSeq: r.ThroughSeq}, nil
			}
		},
	}
	x := s.Indexer(src, src, p.Random(16))
	original := x.batch(false)
	// Simulate a partial restore. The repair must revisit a missing message
	// under an already published checkpoint.
	if err := original.publish(ctx, []write{{ref: s.checkpoint("else"), version: 1}}, true); err != nil {
		t.Fatal("seed checkpoint", err)
	}
	for range 2 {
		if err := x.Reconcile(ctx); err != nil {
			t.Fatal("reconcile", err)
		}
	}
	if confirmed != 6 {
		t.Fatalf("confirmed %d", confirmed)
	}
	check := func(q *searchpb.Query, through int64, more bool, ids ...string) {
		t.Helper()
		find := reader.FindPosts
		if q.ConversationId != "" {
			find = reader.FindMessages
		}
		hits, err := find(ctx, q)
		if err != nil || hits.IndexedThrough != through || hits.HasMore != more || len(hits.Hits) != len(ids) {
			t.Fatalf("query %v got %v %v, wanted %v", q, hits, err, ids)
		}
		for i, h := range hits.Hits {
			if h.Id != ids[i] {
				t.Fatalf("order %v, wanted %v", hits, ids)
			}
		}
	}
	for _, query := range []string{"A", "aA", "AaA", "中", "文，G", "，", "Go 👩", "👩", "👩‍💻!\nT", "\u200d", "\nTeSt", "#a a;", ";b+", "e\u0301",
		"AA", "Go👩", "💻! T", "Test", "#a  a", "é", "*:*", "a;b+z"} {
		var ids []string
		if strings.Contains(text, query) {
			ids = []string{"b", "a"}
		}
		check(&searchpb.Query{Query: query}, 0, false, ids...)
	}
	check(&searchpb.Query{Query: "A", Limit: 1}, 0, true, "b")
	check(&searchpb.Query{Query: "A", BeforeTime: 10, BeforeId: "b"}, 0, false, "a")
	check(&searchpb.Query{Query: "A", FromTime: 11}, 0, false)
	check(&searchpb.Query{Query: "A", ConversationId: "chat", ThroughSeq: 9}, 4, false, "n", "m")
	check(&searchpb.Query{Query: "A", ConversationId: "chat", ThroughSeq: 9, BeforeSeq: 3}, 4, false, "m")
	check(&searchpb.Query{Query: "A", ConversationId: "chat", ThroughSeq: 2}, 4, false, "m")
	check(&searchpb.Query{Query: "A", ConversationId: "chat", ThroughSeq: 9, FromTime: 20, ToTime: 20}, 4, false, "n")
	check(&searchpb.Query{Query: "other", ConversationId: "chat", ThroughSeq: 9}, 4, false)
	check(&searchpb.Query{Query: "other", ConversationId: "else", ThroughSeq: 1}, 1, false, "m")

	// Reactions can advance past a delayed recall. Replaying an older create
	// afterwards cannot resurrect the original message or a deleted post.
	msg.Active, msg.Version = false, 5
	second.Active, second.Version = false, 5
	if err := x.Handle(ctx, []p.Event{{Kind: "conversation.changed", Change: "reaction", CID: "chat", Seq: 6}}); err != nil {
		t.Fatal("advance over reaction", err)
	}
	batch := []p.Event{
		{Kind: "conversation.changed", Change: "recall", CID: "chat", Seq: 5, Reference: "m"},
		{Kind: "post.changed", Key: "b", Version: 5},
	}
	for range 2 {
		if err := x.Handle(ctx, batch); err != nil {
			t.Fatal("recall", err)
		}
	}
	stale := write{ref: s.document("", "b"), version: 4, body: content{ID: "b", Text: text, CreatedAt: 10, Active: true}}
	if err := original.publish(ctx, []write{stale}, false); err != nil {
		t.Fatal("stale", err)
	}
	stale.version = 5
	if err := original.publish(ctx, []write{stale}, false); err != p.Unavailable {
		t.Fatal("equal version with different payload must fail")
	}
	if err := x.Reconcile(ctx); err != nil {
		t.Fatal("repair", err)
	}
	check(&searchpb.Query{Query: "A"}, 0, false, "a")
	check(&searchpb.Query{Query: "A", ConversationId: "chat", ThroughSeq: 9}, 6, false, "n")

	// Losing the concrete index also loses its write alias. Neither a Kafka
	// replay nor a direct write may auto-create an unsafe dynamic mapping.
	for _, index := range []string{s.posts, s.messages} {
		if _, err := s.request(ctx, http.MethodDelete, "/"+index, nil, new(object)); err != nil {
			t.Fatal("remove test index", err)
		}
	}
	if err := original.publish(ctx, []write{stale}, false); err == nil {
		t.Fatal("created an index without the managed mapping")
	}
	for _, name := range []string{s.posts, alias(s.posts, original.generations[s.posts])} {
		if code, _ := s.request(ctx, http.MethodGet, "/"+name, nil, new(object)); code != http.StatusNotFound {
			t.Fatal("unexpected dynamic index", name)
		}
	}
	if err := s.Ensure(ctx); err != nil {
		t.Fatal("recreate", err)
	}
	// Recreating under the same name must not admit a delayed ready
	// marker from an older repair or serve an old generation's query.
	if err := original.publish(ctx, []write{{ref: s.ready(), version: 1}}, true); err != p.Unavailable {
		t.Fatal("stale writer crossed generations", err)
	}
	if err := original.publish(ctx, []write{{ref: s.checkpoint("chat"), version: 6}}, true); err != p.Unavailable {
		t.Fatal("stale checkpoint crossed generations", err)
	}
	check(&searchpb.Query{Query: "A", ConversationId: "chat", ThroughSeq: 9}, 0, false)
	if _, err := reader.FindPosts(ctx, &searchpb.Query{Query: "A"}); err != p.Unavailable {
		t.Fatal("fresh generation bypassed the initial scan")
	}
	if _, err := reader.find(ctx, &searchpb.Query{Query: "A"}, 0, original.generations[s.posts]); err != p.Unavailable {
		t.Fatal("stale query crossed generations")
	}
	src.posts = func(*searchpb.IndexRead) (*searchpb.IndexBatch, error) { return new(searchpb.IndexBatch), nil }
	messages := src.messages
	src.messages = src.posts
	if err := x.Reconcile(ctx); err != nil {
		t.Fatal("initialize empty indices", err)
	}
	check(&searchpb.Query{Query: "A"}, 0, false)
	src.messages = messages
	if err := x.Reconcile(ctx); err != nil {
		t.Fatal("recover message index", err)
	}
	check(&searchpb.Query{Query: "A", ConversationId: "chat", ThroughSeq: 9}, 4, false, "n")
}

func BenchmarkElasticsearch(b *testing.B) {
	s := liveElastic(b)
	original := s.Indexer(nil, nil, "").batch(false)
	ctx := b.Context()
	writes := make([]write, 500)
	for i := range writes {
		id := fmt.Sprintf("p-%04d", i)
		writes[i] = write{ref: s.document("", id), version: 1, body: content{
			Active: true, ID: id, CreatedAt: 10, Text: strings.Repeat("生活空间，中文与 English 混排 👩‍💻。", 6),
		}}
	}
	if err := original.publish(ctx, writes, false); err != nil {
		b.Fatal(err)
	}
	if err := original.publish(ctx, []write{{ref: s.ready(), version: 1}}, true); err != nil {
		b.Fatal(err)
	}
	queries := []string{"生活空间", "English 混排", "👩‍💻", "间", "unmatched"}
	for i := 0; b.Loop(); i++ {
		q := &searchpb.Query{Query: queries[i%len(queries)], Limit: 50}
		out, err := s.FindPosts(ctx, q)
		want := 50
		if q.Query == "unmatched" {
			want = 0
		}
		if err != nil || len(out.Hits) != want {
			b.Fatal("bad benchmark query", err)
		}
	}
}
