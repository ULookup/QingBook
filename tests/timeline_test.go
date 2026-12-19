package tests

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
)

func TestRetryGapAndTwoDevices(t *testing.T) {
	f := start(t, false)
	a, b := f.register(), f.register()
	pc := b.desktop()
	s := a.connect(b)
	cid := s["conversation_id"].(string)
	args := with(s, obj{"client_msg_id": "phone-1", "text": "first"})
	var calls []func() answer
	for i := range 12 {
		calls = append(calls, func() answer { return a.viaGateway(i).request("SendMessage", args) })
	}
	var first obj
	for _, out := range race(calls...) {
		got := requireOK(t, out)
		if first == nil {
			first = got
		}
		check(t, got["message_id"], first["message_id"])
		check(t, got["seq"], "1")
	}
	check(t, a.do("GetSendResult", with(s, obj{"client_msg_id": "phone-1"}))["message_id"], first["message_id"])
	b.expect("NOT_FOUND", "GetSendResult", with(s, obj{"client_msg_id": "phone-1"}))
	a.expect("IDEMPOTENCY_CONFLICT", "SendMessage", with(args, obj{"text": "changed"}))
	check(t, b.overview(cid)["unread"], "1")
	check(t, a.overview(cid)["unread"], "0")
	// No online worker or push is needed for the manual reconciliation path.
	for i := 2; i <= 40; i++ {
		a.send(s, strconv.Itoa(i))
	}
	b.do("ClearBadge", operation(with(s, obj{"through_seq": "40"})))
	check(t, a.readers(s, first)["count"], 0)
	x := a.send(s, "41")
	y := a.send(s, "42")
	z := a.send(s, "43")
	b.viewed(s, z)
	check(t, b.overview(cid)["unread"], "2")
	check(t, a.readers(s, y)["count"], 0)
	b.viewed(s, x, y, z)
	pc.viewed(s, x)
	check(t, pc.overview(cid)["unread"], "0")
	check(t, a.readers(s, x)["count"], 1)
	r := one(t, b.do("GetReadState", s), "ranges")
	check(t, r["start"], "41")
	check(t, r["end"], "43")
	last := a.send(s, "44")
	page := pc.do("PullTimeline", with(s, obj{"after_seq": "40", "through_seq": "43"}))
	check(t, page["scanned_through"], "43")
	check(t, len(items(page, "messages")), 3)
	check(t, pc.overview(cid)["head"].(obj)["seq"], last["seq"])
	check(t, pc.overview(cid)["unread"], "1")
	b.do("DeleteForMe", operation(with(s, obj{"message_id": y["message_id"]})))
	page = pc.do("PullTimeline", with(s, obj{"after_seq": "40", "through_seq": "43", "limit": 2}))
	check(t, page["scanned_through"], "42")
	check(t, page["has_more"], true)
	check(t, one(t, page, "messages")["seq"], "41")
	check(t, len(items(page, "events")), 1)
	check(t, a.readers(s, y)["count"], 1)
	check(t, pc.overview(cid)["unread"], "1")
	check(t, b.do("ClearBadge", operation(with(s, obj{"through_seq": "1"})))["through_seq"], "40")
	a.expect("INVALID_ARGUMENT", "PullTimeline", with(s, obj{"through_seq": "200"}))
}

func TestReactionsAndHiddenHistory(t *testing.T) {
	f := start(t, false)
	a, b := f.register(), f.register()
	pc := b.desktop()
	s := a.connect(b)
	m := a.send(s, "原文-查找")
	target := with(s, obj{"message_id": m["message_id"]})
	like := operation(with(target, obj{"emoji": "👍"}))
	smile := operation(with(target, obj{"emoji": "😂", "expected_version": 1}))
	check(t, b.do("SetReaction", like)["version"], "1")
	check(t, b.do("SetReaction", smile)["version"], "2")
	check(t, b.do("SetReaction", like)["version"], "1")
	b.expect("VERSION_CONFLICT", "SetReaction", operation(like))
	b.expect("IDEMPOTENCY_CONFLICT", "SetReaction", with(like, obj{"emoji": "😅"}))
	it := one(t, pc.do("GetHistory", s), "messages")
	check(t, it["reaction_version"], "2")
	check(t, it["my_reaction"], "😂")
	check(t, it["reactions"].(obj)["😂"], 1)
	check(t, pc.overview(s["conversation_id"].(string))["unread"], "1")
	check(t, b.do("SetReaction", operation(with(target, obj{"expected_version": "2"})))["version"], "3")
	b.do("SetReaction", smile)
	it = one(t, pc.do("GetHistory", s), "messages")
	check(t, it["reaction_version"], "3")
	check(t, it["my_reaction"], "")
	quote := with(s, obj{"client_msg_id": "reply-1", "text": "回复", "reply_to": m["message_id"]})
	reply := b.do("SendMessage", quote)
	check(t, items(pc.do("GetHistory", s), "messages")[1].(obj)["reply_preview"], "原文-查找")
	deletion := operation(target)
	deleted := b.do("DeleteForMe", deletion)
	check(t, pc.do("DeleteForMe", deletion)["revision"], deleted["revision"])
	check(t, len(items(pc.do("SearchHistory", with(s, obj{"query": "查找"})), "messages")), 0)
	check(t, one(t, pc.do("GetHistory", s), "messages")["reply_unavailable"], true)
	b.expect("NOT_FOUND", "SendMessage", with(quote, obj{"client_msg_id": "reply-2"}))
	check(t, len(items(a.do("GetHistory", s), "messages")), 2)
	b.expect("NOT_FOUND", "GetReaders", target)
	recall := operation(target)
	old := a.do("Recall", recall)
	check(t, a.do("Recall", recall)["seq"], old["seq"])
	a.expect("NOT_FOUND", "SetReaction", operation(like))
	check(t, b.do("SendMessage", quote)["message_id"], reply["message_id"])
	check(t, len(items(pc.do("PullTimeline", s), "messages")), 1)
	all := items(a.do("GetHistory", s), "messages")
	check(t, all[0].(obj)["recalled"], true)
	check(t, all[0].(obj)["text"], "")
	check(t, all[1].(obj)["reply_unavailable"], true)
	check(t, len(items(a.do("SearchHistory", with(s, obj{"query": "查找"})), "messages")), 0)
	if f.app != nil {
		changes := one(t, b.do("PullChanges", nil), "changes")
		check(t, changes["message_id"], m["message_id"])
	}
}

func TestArchiveRecovery(t *testing.T) {
	f := start(t, false, func(c *app.Config) { c.Prune = true })
	a, b := f.register(), f.register()
	s := a.connect(b)
	original := with(s, obj{"client_msg_id": "cold", "text": "密封正文"})
	msg := a.do("SendMessage", original)
	target := with(s, obj{"message_id": msg["message_id"]})
	a.send(s, "hot")
	ok, e := f.app.Store.ArchiveOnce(context.Background(), p.Now(), 1, true)
	if !ok || e != nil {
		t.Fatal(ok, e)
	}
	check(t, b.do("GetHistory", s)["through_seq"], "2")
	check(t, one(t, b.do("GetHistory", with(s, obj{"before_seq": "2"})), "messages")["text"], "密封正文")
	b.expect("SNAPSHOT_REQUIRED", "PullTimeline", s)
	check(t, one(t, b.do("PullTimeline", with(s, obj{"after_seq": 1})), "messages")["text"], "hot")
	check(t, a.do("SendMessage", original)["seq"], "1")
	files, e := filepath.Glob(filepath.Join(f.app.Config.DataDir, "objects", "*"))
	if e != nil || len(files) != 1 {
		t.Fatal(files, e)
	}
	if e = os.Rename(files[0], files[0]+".offline"); e != nil {
		t.Fatal(e)
	}
	b.expect("ARCHIVE_UNAVAILABLE", "GetHistory", s)
	check(t, one(t, b.do("GetHistory", with(s, obj{"limit": 1})), "messages")["text"], "hot")
	if e = os.Rename(files[0]+".offline", files[0]); e != nil {
		t.Fatal(e)
	}
	b.do("SetReaction", operation(with(target, obj{"emoji": "❤️"})))
	b.do("DeleteForMe", operation(target))
	a.do("Recall", operation(target))
	check(t, len(items(b.desktop().do("GetHistory", s), "messages")), 1)
	cold := items(a.do("GetHistory", s), "messages")[0].(obj)
	check(t, cold["recalled"], true)
	check(t, cold["text"], "")
	check(t, len(cold["reactions"].(obj)), 0)
}

func TestRecallWindow(t *testing.T) {
	f := start(t, false, func(c *app.Config) { c.RecallTTL = time.Millisecond })
	a, b := f.register(), f.register()
	s := a.connect(b)
	msg := a.send(s, "test")
	time.Sleep(4 * time.Millisecond)
	a.expect("RECALL_EXPIRED", "Recall", operation(with(s, obj{"message_id": msg["message_id"]})))
}

func TestOutboxBackpressureAllowsReplayAndRecall(t *testing.T) {
	f := start(t, false, func(c *app.Config) {})
	a, b := f.register(), f.register()
	s := a.connect(b)
	original := with(s, obj{"client_msg_id": "already", "text": "first"})
	first := a.do("SendMessage", original)
	if err := f.app.Store.RefreshBudget(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	a.expect("UNAVAILABLE", "SendMessage", with(s, obj{"client_msg_id": "later", "text": "second"}))
	check(t, a.do("SendMessage", original)["message_id"], first["message_id"])
	check(t, one(t, b.do("GetHistory", s), "messages")["text"], "first")
	a.do("Recall", operation(with(s, obj{"message_id": first["message_id"]})))
	if err := f.app.Store.RefreshBudget(context.Background(), 10); err != nil {
		t.Fatal(err)
	}
	check(t, a.send(s, "next")["seq"], 3)
}

func TestMissingArchiveDoesNotBlockHotPreviews(t *testing.T) {
	f := start(t, false, func(c *app.Config) {})
	a, b := f.register(), f.register()
	s := a.connect(b)
	m := a.send(s, "cold")
	ok, err := f.app.Store.ArchiveOnce(context.Background(), p.Now(), 10, false)
	if err != nil || !ok {
		t.Fatal(err)
	}
	path := filepath.Join(f.app.Config.DataDir, "objects")
	if err = os.Rename(path, path+".unavailable"); err != nil {
		t.Fatal(err)
	}
	check(t, b.overview(s["conversation_id"].(string))["preview_retryable"], true)
	b.do("SendMessage", with(s, obj{"client_msg_id": "reply", "text": "hot", "reply_to": m["message_id"]}))
	item := one(t, a.do("GetHistory", with(s, obj{"limit": 1})), "messages")
	check(t, item["text"], "hot")
	check(t, item["reply_retryable"], true)
	check(t, item["reply_unavailable"], false)
	b.do("DeleteForMe", operation(with(s, obj{"message_id": m["message_id"]})))
	check(t, one(t, b.do("GetHistory", with(s, obj{"limit": 1})), "messages")["reply_unavailable"], true)
}
