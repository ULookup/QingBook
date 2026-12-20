package app

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"qingbook/internal/events"
	p "qingbook/internal/platform"
	"qingbook/internal/services/search"
)

func TestSearchReaderDefaults(t *testing.T) {
	// Exercise an absent switch, regardless of the developer's shell.
	t.Setenv("QS_SEARCH_ENABLED", "")
	if err := os.Unsetenv("QS_SEARCH_ENABLED"); err != nil {
		t.Fatal(err)
	}
	t.Setenv("QS_ES_URL", "")
	t.Setenv("QS_ES_USERNAME", "")
	t.Setenv("QS_ES_PASSWORD", "")
	t.Setenv("QS_MYSQL_DSN", "qs@tcp(db:3306)/qs_{domain}")
	t.Setenv("QS_S3_ENDPOINT", "storage")
	t.Setenv("QS_INDEX_TOKEN", p.Random(32))
	reader := func(role string, want bool) {
		t.Helper()
		c, err := ReadConfig(role)
		if err != nil || c.SearchEnabled != want {
			t.Fatalf("%s search enabled=%v, want %v, err=%v", role, c.SearchEnabled, want, err)
		}
	}
	reader("message", true)
	reader("space", true)
	reader("message-store", false)
	t.Setenv("QS_MYSQL_DSN", "")
	reader("local", false)
	t.Setenv("QS_ES_URL", "http://localhost:9200")
	reader("local", true)
	t.Setenv("QS_SEARCH_ENABLED", "false")
	reader("local", false)
	reader("message", false)
	t.Setenv("QS_MYSQL_DSN", "qs@tcp(db:3306)/qs_space")
	t.Setenv("QS_INDEX_TOKEN", "")
	reader("space", false)
}

func TestDiscoveryRoleConfiguration(t *testing.T) {
	for _, key := range []string{"QS_KAFKA_BROKERS", "QS_MYSQL_DSN", "QS_INDEX_TOKEN", "QS_ES_URL", "QS_ES_USERNAME", "QS_ES_PASSWORD", "QS_MODERATION_TOKEN", "QS_CONFIG_READ_TOKEN", "QS_CONFIG_ADMIN_TOKEN", "QS_AUTH_REDIS_URL"} {
		t.Setenv(key, "")
	}
	t.Setenv("QS_SEARCH_ENABLED", "false")
	for _, role := range []string{"search", "search-indexer", "recommendation"} {
		if _, err := ReadConfig(role); err == nil {
			t.Fatalf("%s started without dependencies", role)
		}
	}
	t.Setenv("QS_ES_URL", "https://es.example")
	t.Setenv("QS_ES_USERNAME", "reader")
	if _, err := ReadConfig("search"); err == nil {
		t.Fatal("accepted incomplete credentials")
	}
	t.Setenv("QS_ES_PASSWORD", p.Random(24))
	t.Setenv("QS_KAFKA_BROKERS", "kafka:9092")
	t.Setenv("QS_MYSQL_DSN", "qs@tcp(db:3306)/qs_recommendation")
	t.Setenv("QS_S3_ENDPOINT", "storage")
	t.Setenv("QS_NATS_URL", "nats://host")
	t.Setenv("QS_SEARCH_ENABLED", "true")
	if _, err := ReadConfig("space"); err == nil {
		t.Fatal("enabled Space without source token")
	}
	for _, token := range []string{"", strings.Repeat("a", 31), strings.Repeat("a", 32) + "\n"} {
		t.Setenv("QS_INDEX_TOKEN", token)
		if _, err := ReadConfig("search-indexer"); err == nil {
			t.Fatal("invalid index token was accepted")
		}
	}
	t.Setenv("QS_INDEX_TOKEN", p.Random(32))
	for _, role := range []string{"search", "search-indexer", "recommendation", "space", "message-store", "gateway", "message", "assistant"} {
		c, err := ReadConfig(role)
		if err != nil {
			t.Fatalf("%s %v", role, err)
		}
		wantsES := role == "search" || role == "search-indexer"
		wantsToken := role == "space" || role == "message-store" || role == "search-indexer"
		reader := role == "message" || role == "space"
		if (c.ESURL != "") != wantsES || (c.ESPassword != "") != wantsES || (c.IndexToken != "") != wantsToken || c.SearchEnabled != reader {
			t.Fatalf("wrong credential scope for %s", role)
		}
		if role == "recommendation" && (len(c.databases()) != 1 || c.databases()[0] != "recommendation") {
			t.Fatal("recommendation must own one database")
		}
		if wantsES && len(c.databases()) != 0 {
			t.Fatal("search must not open a domain database")
		}
	}
	for _, topic := range []string{"qs.events.v1", "qs.message-writes.v1", "__consumer_offsets", "incorrect name", "..", ""} {
		t.Setenv("QS_RECOMMENDATION_TOPIC", topic)
		if _, err := ReadConfig("recommendation"); err == nil {
			t.Fatal("accepted unsafe topic", topic)
		}
	}
	t.Setenv("QS_RECOMMENDATION_TOPIC", events.RecommendationTopic)
	t.Setenv("QS_DOMAIN", "recommendation")
	if _, err := ReadConfig("outbox-relay"); err == nil {
		t.Fatal("unexpected cross-domain recommendation relay")
	}
}

func TestLocalSearchQueueOverflowRequestsRepair(t *testing.T) {
	a := &Runtime{localIndex: make(chan []p.Event, 1), repairIndex: make(chan struct{}, 1)}
	a.enqueueIndex([]p.Event{{Kind: "post.feedback"}, {Kind: "other"}})
	if len(a.localIndex) != 0 {
		t.Fatal("queued unrelated events")
	}
	a.enqueueIndex([]p.Event{{Kind: "post.changed"}, {Kind: "post.engaged"}, {Kind: "conversation.changed"}})
	for range 3 {
		a.enqueueIndex([]p.Event{{Kind: "post.changed"}})
	}
	if len(a.localIndex) != 1 || len(a.repairIndex) != 1 || len(<-a.localIndex) != 2 {
		t.Fatal("queue overflow was not bounded and coalesced")
	}
}

// The local queue must remain bounded while the first schema check fails,
// and shutting down must interrupt a pending retry without starting replay.
func TestIndexerShutdownBeforeBootstrap(t *testing.T) {
	attempts := make(chan struct{}, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("unexpected write before bootstrap: %s", r.Method)
		}
		select {
		case attempts <- struct{}{}:
		default:
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	s, err := search.New(search.Config{URL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithCancel(t.Context())
	a := &Runtime{Search: s, Indexer: s.Indexer(nil, nil, "")}
	ready := a.runIndexWorkers(ctx)
	defer func() { cancel(); a.workers.Wait() }()
	for range 2 {
		select {
		case <-attempts:
		case <-ready:
			t.Fatal("unavailable index marked ready")
		case <-time.After(5 * time.Second):
			t.Fatal("bootstrap was never retried")
		}
	}
	for range cap(a.localIndex) + 1 {
		a.enqueueIndex([]p.Event{{Kind: "post.changed", Key: "p", Version: 1}})
	}
	if len(a.localIndex) != cap(a.localIndex) || len(a.repairIndex) != 1 {
		t.Fatal("lost bounded backlog")
	}
	cancel()
	a.workers.Wait()
	select {
	case <-ready:
		t.Fatal("cancelled bootstrap marked ready")
	default:
	}
}

func TestIndexerCoalescesFailuresAndIgnoresShutdown(t *testing.T) {
	s, err := search.New(search.Config{URL: "http://unused.invalid"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	a := &Runtime{Indexer: s.Indexer(nil, nil, ""), repairIndex: make(chan struct{}, 1)}
	invalid := []p.Event{{Kind: "post.changed", Key: "p", Version: 0}}
	for range 3 {
		if err := a.indexChanges(t.Context(), invalid); err != p.Invalid {
			t.Fatal("bad version acknowledged", err)
		}
	}
	if len(a.repairIndex) != 1 {
		t.Fatal("missing repair signal")
	}
	<-a.repairIndex
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := a.indexChanges(ctx, invalid); err == nil || len(a.repairIndex) != 0 {
		t.Fatal("shutdown requested a redundant repair")
	}
}
