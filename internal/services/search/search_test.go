package search

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"

	p "qingbook/internal/platform"
	searchpb "qingbook/internal/services/search/proto"
)

const testGeneration = "00000000000000000000000000000001"

func checkpointResponse(version int64) string {
	return fmt.Sprintf(`{"docs":[{"_index":"test-messages-v1","_id":"through/c","_version":%d,"found":true,"fields":{"fingerprint":[%q],"generation":[%q]}}]}`, version, content{Generation: testGeneration}.fingerprint(), testGeneration)
}

type transport func(*http.Request) (*http.Response, error)

func (f transport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func testService(t *testing.T, handler func(*http.Request) string) *Service {
	t.Helper()
	s, err := New(Config{URL: "https://es.test/", Prefix: "test", Username: "user", Password: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	s.generations.Store(map[string]string{s.posts: testGeneration, s.messages: testGeneration})
	s.client.Transport = transport(func(r *http.Request) (*http.Response, error) {
		if user, password, ok := r.BasicAuth(); !ok || user != "user" || password != "secret" {
			t.Fatal("missing credentials")
		}
		raw := handler(r)
		if raw == "" {
			return nil, context.DeadlineExceeded
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(raw)), Header: make(http.Header)}, nil
	})
	return s
}

func TestEventProgressRequiresEveryItemAndConfirmation(t *testing.T) {
	ctx := t.Context()
	confirmed, advanced := false, false
	stage := "partial"
	const docs = `{"errors":false,"items":[
		{"index":{"_index":"test-posts-v1","_id":"p","_version":7,"status":200,"_shards":{"failed":0}}},
		{"index":{"_index":"test-messages-v1","_id":"message/c/m4","_version":4,"status":201,"_shards":{"failed":0}}},
		{"index":{"_index":"test-messages-v1","_id":"message/c/m6","_version":6,"status":201,"_shards":{"failed":0}}}
	]}`
	s := testService(t, func(r *http.Request) string {
		if r.URL.Path == "/_mget" {
			return checkpointResponse(2)
		}
		if r.URL.Path != "/_bulk" || r.URL.Query().Get("require_alias") != "true" {
			t.Fatal("unexpected write", r.URL.Path)
		}
		data, _ := io.ReadAll(r.Body)
		if r.URL.Query().Get("refresh") != "wait_for" {
			if !confirmed || !bytes.Contains(data, []byte(`"version":6`)) || !bytes.Contains(data, []byte(`"through/c"`)) {
				t.Fatal("checkpoint published before the whole page")
			}
			advanced = true
			return `{"errors":false,"items":[{"index":{"_index":"test-messages-v1","_id":"through/c","_version":6,"status":200,"_shards":{"failed":0}}}]}`
		}
		if bytes.Count(data, []byte(`"version_type":"external"`)) != 3 || bytes.Count(data, []byte(`"routing":"c"`)) != 2 ||
			bytes.Contains(data, []byte("private")) || !bytes.Contains(data, []byte(`"active":false`)) {
			t.Fatal("documents must be versioned, routed and scrubbed")
		}
		if stage == "partial" {
			return strings.NewReplacer(`"errors":false`, `"errors":true`, `"status":201`, `"status":429,"error":{"type":"busy","reason":"private"}`).Replace(docs)
		}
		return docs
	})
	src := &sources{
		posts: func(r *searchpb.IndexRead) (*searchpb.IndexBatch, error) {
			if !slices.Equal(r.Ids, []string{"p"}) || r.Cursor != "" {
				t.Fatal("expected deduplicated lookup", r)
			}
			return &searchpb.IndexBatch{Documents: []*searchpb.Document{{Id: "p", Version: 7, Text: "private"}}}, nil
		},
		messages: func(r *searchpb.IndexRead) (*searchpb.IndexBatch, error) {
			if r.ConversationId != "c" || r.ThroughSeq != 6 || r.Limit != 100 {
				t.Fatal("unexpected range", r)
			}
			switch r.AfterSeq {
			case 2:
				return &searchpb.IndexBatch{ThroughSeq: 5, Documents: []*searchpb.Document{{ConversationId: "c", Id: "m4", Seq: 4, Version: 4, CreatedAt: 1, Active: true, Text: "yes"}}}, nil
			case 5:
				return &searchpb.IndexBatch{ThroughSeq: 6, Documents: []*searchpb.Document{{ConversationId: "c", Id: "m6", Seq: 6, Version: 6}}}, nil
			default:
				t.Fatal("gap", r)
				return nil, p.Unavailable
			}
		},
		confirm: func(b *searchpb.IndexBatch) error {
			if stage == "partial" || len(b.Documents) != 1 || b.Documents[0].Id != "p" || b.Documents[0].Version != 7 || b.Documents[0].Text != "" {
				t.Fatal("incorrect confirmation", b)
			}
			if stage == "ack-failure" {
				return errors.New("private")
			}
			confirmed = true
			return nil
		},
	}
	x := s.Indexer(src, src, p.Random(16))
	events := []p.Event{
		{Kind: "conversation.changed", CID: "c", Seq: 6, Change: "message", Reference: "m6"},
		{Kind: "post.changed", Key: "p", Version: 5},
		{Kind: "space.changed", Key: "non-post"},
		{Kind: "post.changed", Key: "p", Version: 3},
		{Kind: "conversation.changed", CID: "c", Seq: 4, Change: "message", Reference: "m4"},
	}
	for _, stage = range []string{"partial", "ack-failure", "success"} {
		err := x.Handle(ctx, events)
		if stage != "success" && (err != p.Unavailable || confirmed || advanced) || stage == "success" && (err != nil || !advanced) {
			t.Fatal("unexpected batch status", stage, err)
		}
	}
}

func TestRangeCannotJumpPastKnownMessages(t *testing.T) {
	for _, page := range []*searchpb.IndexBatch{
		nil, {}, {ThroughSeq: 10}, {ThroughSeq: 8},
		{ThroughSeq: 8, Documents: []*searchpb.Document{{ConversationId: "c", Id: "wrong", Seq: 8, Version: 8}}},
		{ThroughSeq: 8, Documents: []*searchpb.Document{{ConversationId: "c", Id: "m", Seq: 8, Version: 8}, {ConversationId: "c", Id: "n", Seq: 6, Version: 6}}},
	} {
		src := &sources{messages: func(*searchpb.IndexRead) (*searchpb.IndexBatch, error) { return page, nil }}
		b := new(Service).Indexer(src, src, p.Random(16)).batch(false)
		err := b.advance(t.Context(), "c", 5, changes{head: 8, messages: map[int64]string{8: "m"}})
		if err != p.Unavailable || len(b.through) > 0 {
			t.Fatal("accepted unsafe page", page)
		}
	}
}

func TestReplayRequiresSearchableEquivalentOrNewer(t *testing.T) {
	body := content{ID: "p", Active: true, Text: "hello", CreatedAt: 7}
	for _, tc := range []struct {
		version     int
		fingerprint string
		accept      bool
	}{
		{1, body.fingerprint(), false},
		{2, content{}.fingerprint(), false},
		{2, body.fingerprint(), true},
		{3, "missing-fields", false},
		{3, content{}.fingerprint(), true},
	} {
		s := testService(t, func(r *http.Request) string {
			if r.URL.Path == "/_bulk" {
				return `{"errors":true,"items":[{"index":{"_index":"test-posts-v1","_id":"p","status":409,"error":{"type":"version_conflict_engine_exception"}}}]}`
			}
			if r.URL.Path != "/_mget" || r.URL.Query().Get("realtime") != "false" || r.URL.Query().Get("_source") != "false" {
				t.Fatal("conflict must be checked against the refreshed view")
			}
			return fmt.Sprintf(`{"docs":[{"_index":"test-posts-v1","_id":"p","found":true,"_version":%d,"fields":{"fingerprint":[%q]}}]}`, tc.version, tc.fingerprint)
		})
		err := s.Indexer(nil, nil, "").batch(false).publish(t.Context(), []write{{ref: s.document("", "p"), version: 2, body: body}}, false)
		if (err == nil) != tc.accept {
			t.Fatal("incorrect replay handling", tc.version, err)
		}
	}
}

func TestSearchRejectsInvalidOrIncompleteResults(t *testing.T) {
	for _, cfg := range []Config{
		{}, {URL: "http://u:pass@host"}, {URL: "file:///tmp"}, {URL: "http://es", Prefix: "*"}, {URL: "http://es", Username: "u"}, {URL: "http://es/?q=secret"},
	} {
		if _, err := New(cfg); err != p.Invalid {
			t.Fatal("unsafe config accepted")
		}
	}
	const complete = `{"timed_out":false,"_shards":{"total":1,"successful":1,"failed":0},"hits":{"hits":[{"_index":"test-messages-v1","_id":"message/c/m","_version":5,"fields":{"id":["m"],"created_at":[10],"seq":[4]}}]}}`
	var response string
	s := testService(t, func(r *http.Request) string {
		if r.URL.Path == "/_mget" {
			return checkpointResponse(5)
		}
		var q object
		if r.URL.Query().Get("allow_partial_search_results") != "false" || r.URL.Query().Get("routing") != "c" || json.NewDecoder(r.Body).Decode(&q) != nil || q["_source"] != false {
			t.Fatal("unsafe search")
		}
		return response
	})
	for _, q := range []*searchpb.Query{nil, {ConversationId: "c", Query: " "}, {Query: "abc"}, {Query: "abc", ConversationId: "c", ThroughSeq: -1}} {
		if _, err := s.FindMessages(t.Context(), q); err != p.Invalid {
			t.Fatal("invalid query accepted")
		}
	}
	req := &searchpb.Query{ConversationId: "c", Query: "a?", ThroughSeq: 10, BeforeSeq: 5}
	for _, response = range []string{"", `{"error":"private query"}`, strings.Replace(complete, `"timed_out":false`, `"timed_out":true`, 1),
		strings.Replace(complete, `"failed":0`, `"failed":1`, 1), strings.Replace(complete, `"seq":[4]`, `"seq":[5]`, 1),
		strings.Replace(complete, "message/c", "message/d", 1)} {
		if hits, err := s.FindMessages(t.Context(), req); hits != nil || err != p.Unavailable {
			t.Fatal("failed, partial or out-of-range result accepted", hits, err)
		}
	}
	response = complete
	if hits, err := s.FindMessages(t.Context(), req); err != nil || hits.IndexedThrough != 5 || len(hits.Hits) != 1 || hits.Hits[0].Id != "m" {
		t.Fatal("valid response rejected", hits, err)
	}
}

func TestEnsureStopsWritesAfterMappingDrift(t *testing.T) {
	for _, invalid := range []string{"source", "alias", "dynamic", "routing"} {
		s := testService(t, func(r *http.Request) string {
			index := strings.TrimPrefix(r.URL.Path, "/")
			if r.Method != http.MethodGet {
				t.Fatal("unexpected write to an unverified index")
			}
			schema := schema(index, index == "test-messages-v1")
			mapping := schema["mappings"].(object)
			switch invalid {
			case "source":
				mapping["_source"] = object{"enabled": true}
			case "alias":
				delete(schema, "aliases")
			case "dynamic":
				mapping["dynamic"] = "true"
			case "routing":
				delete(mapping, "_routing")
			}
			out, _ := json.Marshal(object{index: schema})
			return string(out)
		})
		if err := s.Ensure(t.Context()); err != p.Unavailable {
			t.Fatal("unsafe index accepted", invalid)
		}
		batch := s.Indexer(nil, nil, "").batch(false)
		if err := batch.publish(t.Context(), []write{{ref: s.ready(), version: 1}}, true); err != p.Unavailable {
			t.Fatal("stale target remained writable", invalid)
		}
	}
}

// Even the second pass over an up-to-date index must inspect all source
// pages. Replaying exact matches should need no bulk writes.
func TestReconcileChecksUnchangedDocumentsAndPagination(t *testing.T) {
	ready := content{Generation: testGeneration}.fingerprint()
	doc := content{Active: true, ID: "p", CreatedAt: 9, Text: "公开"}.fingerprint()
	stale := false
	confirmed, heads, histories := 0, 0, 0
	s := testService(t, func(r *http.Request) string {
		var req struct{ Docs []ref }
		if r.URL.Path != "/_mget" || json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Docs) != 1 {
			t.Fatal("unexpected request during verification", r.URL.Path)
		}
		key := req.Docs[0]
		d := object{"_index": key.Index, "_id": key.ID, "found": true}
		switch key.ID {
		case "p":
			if r.URL.Query().Get("realtime") != "false" {
				t.Fatal("unrefreshed post read")
			}
			d["_version"] = 2
			hash := doc
			if stale {
				hash = content{}.fingerprint()
			}
			d["fields"] = object{"fingerprint": []string{hash}}
		case "state/ready":
			if confirmed == 0 {
				t.Fatal("ready before post confirmation")
			}
			d["_version"] = 1
			d["fields"] = object{"fingerprint": []string{ready}, "generation": []string{testGeneration}}
		case "message/c/m":
			if key.Routing != "c" {
				t.Fatal("missing message routing")
			}
			d["_version"] = 3
			d["fields"] = object{"fingerprint": []string{content{}.fingerprint()}}
		case "through/c":
			return checkpointResponse(3)
		default:
			t.Fatal("unexpected key", key)
		}
		raw, err := json.Marshal(object{"docs": []object{d}})
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	})
	src := &sources{
		posts: func(r *searchpb.IndexRead) (*searchpb.IndexBatch, error) {
			switch r.Cursor {
			case "":
				return &searchpb.IndexBatch{Documents: []*searchpb.Document{{Id: "p", Version: 2, CreatedAt: 9, Text: "公开", Active: true}}, Next: "p"}, nil
			case "p":
				return &searchpb.IndexBatch{}, nil
			}
			return nil, p.Invalid
		},
		confirm: func(b *searchpb.IndexBatch) error {
			if len(b.Documents) != 1 || b.Documents[0].Id != "p" || b.Documents[0].Version != 2 {
				t.Fatal("invalid acknowledgment", b)
			}
			confirmed++
			return nil
		},
		messages: func(r *searchpb.IndexRead) (*searchpb.IndexBatch, error) {
			switch {
			case r.ConversationId == "" && r.Cursor == "":
				heads++
				return &searchpb.IndexBatch{Next: "1:"}, nil
			case r.ConversationId == "" && r.Cursor == "1:":
				heads++
				return &searchpb.IndexBatch{Documents: []*searchpb.Document{{ConversationId: "c", Seq: 3}}}, nil
			case r.ConversationId == "c" && r.AfterSeq == 0 && r.ThroughSeq == 3:
				histories++
				return &searchpb.IndexBatch{Documents: []*searchpb.Document{{Id: "m", ConversationId: "c", Seq: 1, Version: 3}}, ThroughSeq: 3}, nil
			}
			return nil, p.Invalid
		},
	}
	x := s.Indexer(src, src, "token")
	if err := x.Reconcile(t.Context()); err != nil || confirmed != 1 || heads != 2 || histories != 1 {
		t.Fatal("incomplete reconciliation", err, confirmed, heads, histories)
	}
	stale = true
	if err := x.Reconcile(t.Context()); err != p.Unavailable || confirmed != 1 || heads != 2 {
		t.Fatal("same-version content mismatch accepted", err)
	}
	src.posts = func(*searchpb.IndexRead) (*searchpb.IndexBatch, error) {
		return &searchpb.IndexBatch{Next: "stuck"}, nil
	}
	if err := x.Reconcile(t.Context()); err != p.Unavailable {
		t.Fatal("non-advancing source cursor accepted", err)
	}
}

func TestPostSearchRequiresReadyGenerationAndStrictOrdering(t *testing.T) {
	ready, ordered := false, true
	s := testService(t, func(r *http.Request) string {
		if r.URL.Path == "/_mget" {
			if !ready {
				return `{"docs":[{"_index":"test-posts-v1","_id":"state/ready","found":false}]}`
			}
			return fmt.Sprintf(`{"docs":[{"_index":"test-posts-v1","_id":"state/ready","_version":1,"found":true,"fields":{"fingerprint":[%q],"generation":[%q]}}]}`, content{Generation: testGeneration}.fingerprint(), testGeneration)
		}
		body, _ := io.ReadAll(r.Body)
		if r.URL.Path != "/"+alias("test-posts-v1", testGeneration)+"/_search" || !bytes.Contains(body, []byte(`"search_after":[15,"p3"]`)) || !bytes.Contains(body, []byte(`"text.single":"山"`)) {
			t.Fatal("missing cursor, generation or single-character filter")
		}
		first := "p2"
		if !ordered {
			first = "p3"
		}
		return fmt.Sprintf(`{"timed_out":false,"_shards":{"total":1,"successful":1,"failed":0},"hits":{"hits":[
			{"_index":"test-posts-v1","_id":%q,"_version":2,"fields":{"id":[%q],"created_at":[15]}},
			{"_index":"test-posts-v1","_id":"p1","_version":1,"fields":{"id":["p1"],"created_at":[15]}}
		]}}`, first, first)
	})
	q := &searchpb.Query{Query: "山", FromTime: 12, ToTime: 17, Limit: 1, BeforeTime: 15, BeforeId: "p3"}
	if _, err := s.FindPosts(t.Context(), q); err != p.Unavailable {
		t.Fatal("premature query", err)
	}
	ready = true
	if hits, err := s.FindPosts(t.Context(), q); err != nil || !hits.HasMore || len(hits.Hits) != 1 || hits.Hits[0].Id != "p2" {
		t.Fatal(hits, err)
	}
	ordered = false
	if _, err := s.FindPosts(t.Context(), q); err != p.Unavailable {
		t.Fatal("duplicate cursor accepted")
	}
	q.BeforeId = ""
	if _, err := s.FindPosts(t.Context(), q); err != p.Invalid {
		t.Fatal("partial cursor accepted")
	}
}
