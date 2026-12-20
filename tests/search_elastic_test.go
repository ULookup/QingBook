package tests

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"qingbook/internal/app"
	"qingbook/internal/events"
	p "qingbook/internal/platform"
	searchpb "qingbook/internal/services/search/proto"
	"qingbook/internal/services/space"
)

// A random index prefix keeps real-engine runs independent of each other.
func elasticFixture(t *testing.T, auto bool) (*fixture, func()) {
	t.Helper()
	if os.Getenv("QS_TEST_HTTP") != "" {
		t.Skip("[requires:local] controls the indexing schedule")
	}
	endpoint := os.Getenv("QS_TEST_ELASTICSEARCH")
	if endpoint == "" {
		t.Skip("[requires:elasticsearch] use make test-elasticsearch")
	}
	prefix := p.ID("qs-bridge")
	drop := func() {
		t.Helper()
		for _, name := range []string{prefix + "-posts-v1", prefix + "-messages-v1"} {
			req, err := http.NewRequestWithContext(context.Background(), http.MethodDelete, strings.TrimRight(endpoint, "/")+"/"+name, nil)
			if err != nil {
				t.Error(err)
				continue
			}
			response, err := client.Do(req)
			if err != nil {
				t.Error(err)
				continue
			}
			_ = response.Body.Close()
			if response.StatusCode != http.StatusOK && response.StatusCode != http.StatusNotFound {
				t.Error("index cleanup", response.StatusCode)
			}
		}
	}
	// Register first so the worker stops before the test indexes are removed.
	t.Cleanup(drop)
	f := start(t, auto, func(c *app.Config) {
		c.SearchEnabled, c.ESURL, c.ESPrefix, c.IndexToken = true, endpoint, prefix, p.Random(32)
	})
	return f, drop
}

// Exercise the same source RPCs, outbox payloads and indexer as the cluster.
func TestElasticsearchBridge(t *testing.T) {
	f, _ := elasticFixture(t, false)
	ctx := t.Context()
	a, b := f.register(), f.register()
	conversation := a.connect(b)
	cid := conversation["conversation_id"].(string)
	cold := a.send(conversation, "稀疏目标🚲 C++")
	a.send(conversation, "其他文字")
	if ok, err := f.app.Store.ArchiveOnce(ctx, p.Now(), 1, true); !ok || err != nil {
		t.Fatal(ok, err)
	}
	first := a.do("CreatePost", operation(obj{"text": "早期目标", "visibility": "public"}))
	check(t, len(items(b.do("SearchPosts", obj{"query": "目标"}), "posts")), 1)
	if err := f.app.Search.Ensure(ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.app.Indexer.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	check(t, one(t, b.do("SearchHistory", with(conversation, obj{"query": "🚲 C++", "limit": 1})), "messages")["message_id"], cold["message_id"])
	// A query for a sparse term with limit=1 would miss on a fallback scan.
	check(t, len(items(b.do("SearchPosts", obj{"query": "早期"}), "posts")), 1)
	later := a.send(conversation, "尾部目标")
	a.do("UpdatePost", operation(obj{"post_id": first["post_id"], "expected_version": 1, "text": "编辑后目标", "visibility": "public"}))
	check(t, one(t, b.do("SearchPosts", obj{"query": "编辑后"}), "posts")["version"], 2)
	check(t, len(items(b.do("SearchPosts", obj{"query": "早期"}), "posts")), 0)
	page := b.do("SearchHistory", with(conversation, obj{"query": "目标", "limit": 2}))
	check(t, len(items(page, "messages")), 2)
	flush := func() {
		t.Helper()
		var batch []p.Event
		for _, domain := range []string{"space", "message-store"} {
			var rows []p.Outbox
			if err := f.app.DB[domain].Find(&rows).Error; err != nil {
				t.Fatal(err)
			}
			for _, row := range rows {
				var e p.Event
				if err := json.Unmarshal(row.Payload, &e); err != nil {
					t.Fatal(err)
				}
				batch = append(batch, e)
			}
		}
		shared, _ := events.SplitTopics(batch)
		for range 2 {
			if err := f.app.Indexer.Handle(ctx, shared); err != nil {
				t.Fatal(err)
			}
		}
		var pending int64
		if err := f.app.DB["space"].Model(&space.PostProjection{}).Where(p.Fields{"pending": true}).Count(&pending).Error; err != nil || pending != 0 {
			t.Fatal("failed to confirm posts", pending, err)
		}
	}
	flush()
	assertIndex := func(postHits, messageHits int, through int64) {
		t.Helper()
		req, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		posts, err := f.app.Search.FindPosts(req, &searchpb.Query{Query: "目标"})
		if err != nil || len(posts.Hits) != postHits {
			t.Fatal("ES posts", posts, err)
		}
		msgs, err := f.app.Search.FindMessages(req, &searchpb.Query{Query: "目标", ConversationId: cid, ThroughSeq: through})
		if err != nil || len(msgs.Hits) != messageHits || msgs.IndexedThrough != through {
			t.Fatal("ES messages", msgs, err)
		}
	}
	assertIndex(1, 2, 3)
	b.do("DeleteForMe", operation(with(conversation, obj{"message_id": later["message_id"]})))
	a.do("Recall", operation(with(conversation, obj{"message_id": cold["message_id"]})))
	a.do("UpdatePost", operation(obj{"post_id": first["post_id"], "expected_version": 2, "text": "编辑后目标", "visibility": "friends"}))
	// The shared index is deliberately stale during both checks.
	check(t, len(items(b.do("SearchHistory", with(conversation, obj{"query": "目标"})), "messages")), 0)
	check(t, len(items(b.do("SearchPosts", obj{"query": "目标"}), "posts")), 0)
	flush()
	assertIndex(0, 1, 4)
	check(t, one(t, a.do("SearchHistory", with(conversation, obj{"query": "目标"})), "messages")["message_id"], later["message_id"])
}

// A live worker must recreate a lost generation on its own and recover
// already-acknowledged data as well as writes made during the outage.
func TestElasticsearchAutomaticRepair(t *testing.T) {
	f, drop := elasticFixture(t, true)
	a, b := f.register(), f.register()
	scope := a.connect(b)
	cid := scope["conversation_id"].(string)
	write := func(text string) {
		a.do("CreatePost", operation(obj{"visibility": "public", "text": text}))
		a.send(scope, text)
	}
	await := func(n int) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()
		for {
			posts, err := f.app.Search.FindPosts(ctx, &searchpb.Query{Query: "修复"})
			messages, msgErr := f.app.Search.FindMessages(ctx, &searchpb.Query{ConversationId: cid, ThroughSeq: int64(n), Query: "修复"})
			var pending int64
			if e := f.app.DB["space"].Model(&space.PostProjection{}).Where(p.Fields{"pending": true}).Count(&pending).Error; e != nil {
				t.Fatal(e)
			}
			if err == nil && msgErr == nil && len(posts.Hits) == n && len(messages.Hits) == n && messages.IndexedThrough == int64(n) && pending == 0 {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatalf("index did not recover, posts %v (%v), messages %v (%v), pending %d", posts, err, messages, msgErr, pending)
			case <-time.After(250 * time.Millisecond):
			}
		}
	}
	write("修复前")
	await(1)
	drop()
	check(t, len(items(b.do("SearchPosts", obj{"query": "修复前"}), "posts")), 1)
	check(t, len(items(b.do("SearchHistory", with(scope, obj{"query": "修复前"})), "messages")), 1)
	write("修复中")
	await(2)
}
