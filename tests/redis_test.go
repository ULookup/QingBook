package tests

import (
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"gorm.io/gorm"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant"
	"qingbook/internal/services/receipt"
)

func TestNoSQLAuthenticationState(t *testing.T) {
	// This fixture inspects the actual schema created for every local role.
	f := start(t, false, func(*app.Config) {})
	for role, db := range f.app.DB {
		m := db.Migrator()
		tables, err := m.GetTables()
		if err != nil {
			t.Fatal(role, err)
		}
		for _, table := range tables {
			switch table {
			case "accounts", "sessions", "auth_sessions", "devices", "credentials":
				t.Errorf("unexpected authentication table %s.%s", role, table)
			}
			columns, err := m.ColumnTypes(table)
			if err != nil {
				t.Fatal(role, table, err)
			}
			for _, col := range columns {
				switch col.Name() {
				case "session_id", "password", "password_hash", "access_token", "refresh_token", "access_hash", "refresh_hash":
					t.Errorf("unexpected authentication column %s.%s.%s", role, table, col.Name())
				}
			}
		}
	}
	phone := f.register()
	desktop := phone.desktop()
	phone.do("CancelCompletion", obj{"draft_version": 8})
	desktop.do("CancelCompletion", obj{"draft_version": 1})
	var rows []assistant.CompletionHead
	if err := f.app.DB["assistant"].Find(&rows).Error; err != nil || len(rows) != 2 {
		t.Fatalf("expected a private draft watermark per login, got %d: %v", len(rows), err)
	}
	for _, row := range rows {
		if len(row.DraftScope) != 64 || !row.Cancelled || row.DraftVersion != 1 && row.DraftVersion != 8 {
			t.Fatal("invalid draft watermark")
		}
	}
}

func TestAuthRedisBoundary(t *testing.T) {
	primary := miniredis.RunT(t)
	optional := miniredis.RunT(t)
	f := start(t, false, func(c *app.Config) {
		c.AuthRedis = "redis://" + primary.Addr()
		c.Redis, c.CacheKey = "redis://"+optional.Addr(), strings.Repeat("c1", 32)
	})
	if _, ok := f.app.DB["auth"]; ok {
		t.Fatal("Auth still opened a SQL database")
	}
	a := f.register()
	if len(primary.Keys()) == 0 || len(optional.Keys()) != 0 {
		t.Fatal("registration must write only to the persistent instance")
	}
	ready := func(want int) {
		t.Helper()
		res, err := client.Get(f.app.AdminURL + "/readyz")
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		check(t, res.StatusCode, want)
	}
	optional.Close()
	ready(http.StatusOK)
	a.desktop()
	primary.Close()
	ready(http.StatusServiceUnavailable)
	a.expect("UNAVAILABLE", "ListSessions", nil)
	a.expect("UNAVAILABLE", "RefreshSession", obj{"refresh_token": a.refresh})
	if err := primary.Restart(); err != nil {
		t.Fatal(err)
	}
	ready(http.StatusOK)
	check(t, len(items(a.do("ListSessions", nil), "sessions")), 2)
}

// Populate the caches through the public API, then change each relevant
// visibility boundary without expiring any keys.
func TestCachedVisibilityAndReaders(t *testing.T) {
	cache := miniredis.RunT(t)
	f := start(t, false, func(c *app.Config) {
		c.Redis, c.CacheKey = "redis://"+cache.Addr(), strings.Repeat("d2", 32)
	})
	a, b, c := f.register(), f.register(), f.register()
	g := a.create()
	sa, sb, sc := g.scope(a), g.join(b), g.join(c)
	oneMsg := a.send(sa, "private payload 119")
	last := a.send(sa, "private payload 120")
	for range 2 {
		check(t, b.overview(g.id)["unread"], "2")
		check(t, b.overview(g.id)["last"].(obj)["text"], "private payload 120")
		check(t, len(items(b.do("PullTimeline", sb), "messages")), 2)
		check(t, a.readers(sa, oneMsg)["count"], 0)
	}
	b.viewed(sb, oneMsg)
	check(t, b.overview(g.id)["unread"], "1")
	check(t, a.readers(sa, oneMsg)["count"], 1)
	c.viewed(sc, oneMsg)
	query := with(sa, obj{"message_id": oneMsg["message_id"], "limit": 1})
	page := a.do("GetReaders", query)
	check(t, page["count"], 2)
	next := with(query, obj{"cursor": page["next"]})
	check(t, a.do("GetReaders", query)["next"], page["next"])
	var snapshots int64
	if err := f.app.DB["receipt"].Model(&receipt.ReaderSnapshot{}).Count(&snapshots).Error; err != nil {
		t.Fatal(err)
	}
	check(t, snapshots, 1)
	check(t, a.do("GetReaders", next)["count"], 2)
	c.expect("READERS_CHANGED", "GetReaders", with(sc, obj{"message_id": oneMsg["message_id"], "cursor": page["next"]}))
	for _, name := range []string{"overview", "timeline", "group", "readers", "reader-page"} {
		found := false
		for _, key := range cache.Keys() {
			if strings.HasPrefix(key, "qs:"+name+":") {
				found = true
				value, err := cache.Get(key)
				if err != nil || strings.Contains(value, "private payload") || strings.Contains(value, b.uid) {
					t.Fatalf("%s contains plaintext or cannot be read", name)
				}
			}
		}
		if !found {
			t.Fatalf("%s was never cached", name)
		}
	}
	cache.FlushAll()
	check(t, a.do("GetReaders", next)["count"], 2)
	b.do("DeleteForMe", operation(with(sb, obj{"message_id": last["message_id"]})))
	check(t, b.overview(g.id)["unread"], "0")
	check(t, b.overview(g.id)["last"].(obj)["message_id"], oneMsg["message_id"])
	check(t, one(t, b.do("PullTimeline", sb), "messages")["message_id"], oneMsg["message_id"])
	check(t, c.overview(g.id)["unread"], "1")
	check(t, len(items(c.do("PullTimeline", sc), "messages")), 2)
	a.do("Recall", operation(with(sa, obj{"message_id": last["message_id"]})))
	check(t, c.overview(g.id)["unread"], "0")
	check(t, items(c.do("GetHistory", sc), "messages")[1].(obj)["text"], "")
	g.act(a, "remove", b)
	b.expect("NOT_MEMBER", "GetHistory", sb)
	a.expect("READERS_CHANGED", "GetReaders", next)
	check(t, a.readers(sa, oneMsg)["count"], 1)
	newScope := g.join(b)
	b.expect("EPOCH_STALE", "PullTimeline", sb)
	b.viewed(newScope, oneMsg)
	check(t, a.readers(sa, oneMsg)["count"], 2)

	// A corrupt or absent disposable cache must only cost a cache miss.
	for _, key := range cache.Keys() {
		if err := cache.Set(key, "bogus"); err != nil {
			t.Fatal(err)
		}
	}
	check(t, c.overview(g.id)["unread"], "0")
	check(t, a.readers(sa, oneMsg)["count"], 2)
	cache.Close()
	check(t, len(items(c.do("PullTimeline", sc), "messages")), 2)
	check(t, a.readers(sa, oneMsg)["count"], 2)
}

func TestBatchViewedIsolationAndRollback(t *testing.T) {
	f := start(t, false, func(c *app.Config) { c.ReceiptWindow = 30 * time.Millisecond })
	a, b, c, departed := f.register(), f.register(), f.register(), f.register()
	pc := b.desktop()
	g := a.create()
	sa, sb, sc, stale := g.scope(a), g.join(b), g.join(c), g.join(departed)
	g.act(a, "remove", departed)
	first, hidden, last := a.send(sa, "one"), a.send(sa, "hidden"), a.send(sa, "three")
	c.do("DeleteForMe", operation(with(sc, obj{"message_id": hidden["message_id"]})))
	g.act(a, "mute", c)
	report := func(d device, scope obj, msg obj) func() answer {
		return func() answer {
			return d.request("ReportViewed", with(scope, obj{"message_ids": []any{msg["message_id"], msg["message_id"]}}))
		}
	}
	results := race(report(b, sb, first), report(pc, sb, last), report(c, sc, hidden), report(c, sc, first), report(departed, stale, last))
	for i, want := range []string{"OK", "OK", "NOT_FOUND", "OK", "NOT_MEMBER"} {
		check(t, results[i].err, nil)
		check(t, results[i].code, want)
	}
	check(t, one(t, results[0].data, "ranges")["start"], first["seq"])
	check(t, one(t, results[1].data, "ranges")["start"], last["seq"])
	check(t, b.overview(g.id)["unread"], "1")
	check(t, c.overview(g.id)["unread"], "1")
	check(t, a.readers(sa, first)["count"], 2)
	check(t, a.readers(sa, hidden)["count"], 0)
	var fail atomic.Bool
	db := f.app.DB["receipt"]
	if err := db.Callback().Create().Before("gorm:create").Register("test:fail_outbox", func(tx *gorm.DB) {
		if fail.Load() && tx.Statement.Table == (p.Outbox{}).TableName() {
			tx.AddError(errors.New("test outbox failure"))
		}
	}); err != nil {
		t.Fatal(err)
	}
	pair := []func() answer{report(b, sb, hidden), report(c, sc, last)}
	fail.Store(true)
	for _, r := range race(pair...) {
		check(t, r.code, "UNAVAILABLE")
	}
	check(t, a.readers(sa, hidden)["count"], 0)
	check(t, a.readers(sa, last)["count"], 1)
	fail.Store(false)
	for _, r := range race(pair...) {
		requireOK(t, r)
	}
	check(t, b.overview(g.id)["unread"], "0")
	check(t, c.overview(g.id)["unread"], "0")
	var rows []receipt.ReadRange
	if err := db.Where(p.Fields{"cid": g.id, "uid": b.uid}).Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	check(t, len(rows), 1)
	check(t, rows[0].StartSeq, first["seq"])
	check(t, rows[0].EndSeq, last["seq"])
}

func TestMembershipChangeDuringTimelineRead(t *testing.T) {
	cache := miniredis.RunT(t)
	f := start(t, false, func(c *app.Config) {
		c.Redis, c.CacheKey = "redis://"+cache.Addr(), strings.Repeat("a1", 32)
	})
	a, b := f.register(), f.register()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	a.send(sa, "before departure")
	b.do("PullTimeline", sb)

	// Hold the reader after its initial policy check but before it has
	// fixed the upper bound. Prime the shared hot page as another user.
	entered, release := make(chan struct{}), make(chan struct{})
	var first atomic.Bool
	db := f.app.DB["message-store"]
	if err := db.Callback().Query().Before("gorm:query").Register("test:pause_read", func(tx *gorm.DB) {
		if tx.Statement.Table == "timeline_heads" && first.CompareAndSwap(false, true) {
			close(entered)
			select {
			case <-release:
			case <-tx.Statement.Context.Done():
			}
		}
	}); err != nil {
		t.Fatal(err)
	}
	result := make(chan answer, 1)
	go func() { result <- b.request("PullTimeline", sb) }()
	func() {
		defer close(release)
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			t.Fatal("read did not reach the storage boundary")
		}
		g.act(a, "remove", b)
		a.send(sa, "after departure")
		check(t, len(items(a.do("PullTimeline", sa), "messages")), 2)
	}()
	r := <-result
	check(t, r.err, nil)
	check(t, r.code, "NOT_MEMBER")
}
