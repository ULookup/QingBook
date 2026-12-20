package tests

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant"
	messagestore "qingbook/internal/services/message-store"
)

func TestAIRequestsOnlyDirectedAndPrivate(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b, c := m.register(), m.register(), m.register()
	g, sa, sb := allowCompletion(t, a, b)
	sc := g.join(c)
	pc := b.desktop()
	body := b.send(sb, "本人最初的发言")
	a.send(sa, "@同名 这并不是真实提及")
	b.do("ChangeContact", operation(obj{"user_id": c.uid, "action": "block"}))
	c.send(with(sc, obj{"mention_ids": []string{b.uid}}), "屏蔽者的请求")
	a.send(with(sa, obj{"mention_ids": []string{b.uid}}), "@同名 谢谢")
	request := a.send(with(sa, obj{"mention_ids": []string{b.uid}, "reply_to": body["message_id"]}), "@同名 你能在周五前带两个球吗？")
	before := pc.overview(g.id)["unread"]
	m.respond(`{"items":[{"id":1,"deadline":"周五前"},{"id":9,"deadline":"明天"}]}`)
	first := one(t, b.do("ListGroupRequests", sb), "items")
	call := m.received()
	noAIInput(t, call, "本人最初的发言", "并不是真实提及", "屏蔽者", "@同名", b.uid)
	if strings.Count(call.body, "两个球") != 1 {
		t.Fatal("duplicate or missing request")
	}
	check(t, first["message_id"], request["message_id"])
	check(t, first["state"], "pending")
	check(t, first["deadline"], "周五前")
	check(t, first["replied"], false)
	check(t, pc.overview(g.id)["unread"], before)
	check(t, len(items(c.do("ListGroupRequests", sc), "items")), 0)
	change := operation(with(sb, obj{"message_id": request["message_id"], "state": "later", "expected_version": first["version"]}))
	b.do("SetGroupRequestState", change)
	pc.do("SetGroupRequestState", change)
	pc.expect("VERSION_CONFLICT", "SetGroupRequestState", operation(with(change, obj{"state": "done"})))
	pc.expect("IDEMPOTENCY_CONFLICT", "SetGroupRequestState", with(change, obj{"state": "done"}))
	b.send(with(sb, obj{"reply_to": request["message_id"]}), "已直接回复")
	later := one(t, pc.do("ListGroupRequests", sb), "items")
	check(t, later["state"], "later")
	check(t, later["replied"], true)
	check(t, len(m.calls), 0)
	// Discovery only covers 24 h. Existing item state remains actionable for a week.
	if err := m.app.DB["message-store"].Model(&messagestore.Message{}).Where(p.Fields{"mid": request["message_id"]}).Update("created_at", p.Now()-25*60*minute).Error; err != nil {
		t.Fatal(err)
	}
	var stored assistant.RequestState
	where := p.Fields{"uid": b.uid, "mid": request["message_id"]}
	db := m.app.DB["assistant"]
	if err := db.Where(where).Take(&stored).Error; err != nil || stored.ExpiresAt < p.Now()+6*24*60*minute {
		t.Fatal("missing seven-day retention")
	}
	if err := db.Model(&stored).Update("expires_at", stored.ExpiresAt-25*60*minute).Error; err != nil {
		t.Fatal(err)
	}
	check(t, one(t, b.do("ListGroupRequests", sb), "items")["state"], "later")
	pc.do("SetGroupRequestState", operation(with(change, obj{"state": "pending", "expected_version": later["version"]})))
	b.do("SetGroupRequestState", operation(with(change, obj{"state": "done", "expected_version": 3})))
	b.do("SetGroupRequestState", change)
	check(t, one(t, pc.do("ListGroupRequests", sb), "items")["state"], "done")
	if err := db.Model(&stored).Update("expires_at", 1).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.app.Assistant.Cleanup(t.Context()); err != nil {
		t.Fatal(err)
	}
	check(t, len(items(b.do("ListGroupRequests", sb), "items")), 0)
	check(t, len(m.calls), 0)
}

func TestAIRequestsRecheckVisibility(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	g, sa, sb := allowCompletion(t, a, b)
	parent := b.send(sb, "请直接回复")
	x := a.send(with(sa, obj{"reply_to": parent["message_id"]}), "能来吗？")
	y := a.send(with(sa, obj{"mention_ids": []string{b.uid}}), "周日能来吗？")
	z := a.send(with(sa, obj{"mention_ids": []string{b.uid}}), "周一能来吗？")
	m.respond(`{"items":[{"id":1},{"id":2},{"id":3}]}`)
	list := b.do("ListGroupRequests", with(sb, obj{"limit": 1}))
	m.received()
	check(t, len(items(list, "items")), 1)
	check(t, len(items(b.do("ListGroupRequests", with(sb, obj{"cursor": list["next"]})), "items")), 2)
	a.do("Recall", operation(with(sa, obj{"message_id": z["message_id"]})))
	b.do("DeleteForMe", operation(with(sb, obj{"message_id": y["message_id"]})))
	check(t, one(t, b.do("ListGroupRequests", sb), "items")["message_id"], x["message_id"])
	b.expect("AI_CONTEXT_STALE", "SetGroupRequestState", operation(with(sb, obj{"message_id": y["message_id"], "state": "done", "expected_version": 1})))
	g.act(b, "leave", b)
	b.expect("NOT_MEMBER", "ListGroupRequests", sb)
	newScope := g.join(b)
	check(t, len(items(b.do("ListGroupRequests", newScope), "items")), 0)
	check(t, len(m.calls), 0)
}

func TestAITranslationIsolationAndConcurrentReplay(t *testing.T) {
	m := model(t)
	m.configure(obj{"requests_per_minute": 1})
	a, b := m.register(), m.register()
	g, sa, sb := allowCompletion(t, a, b)
	pc := b.desktop()
	parent := a.send(sa, "被引用的原文")
	msg := a.send(with(sa, obj{"reply_to": parent["message_id"], "mention_ids": []string{b.uid}}), "@队友 请在周五 18:00 UTC 前支付 50 美元 https://example.invalid/join")
	a.send(sa, "邻近发言不外发")
	target := with(sb, obj{"message_id": msg["message_id"]})
	q := operation(with(target, obj{"target_language": "en"}))
	hold := make(chan struct{})
	m.replies <- modelReply{body: textReply(`{"text":"[[P1]] Please pay 50 USD before 18:00 UTC on Friday [[P2]]"}`), block: hold}
	done := make(chan answer, 1)
	go func() { done <- b.request("TranslateMessage", q) }()
	call := m.received()
	noAIInput(t, call, "邻近发言", "被引用", "队友", "example.invalid", a.uid, b.uid, g.id, msg["message_id"].(string))
	pc.expect("AI_BUSY", "TranslateMessage", q)
	pc.expect("IDEMPOTENCY_CONFLICT", "TranslateMessage", with(q, obj{"message_id": parent["message_id"]}))
	check(t, len(items(pc.do("ListAIHistory", sb), "records")), 0)
	close(hold)
	got := requireOK(t, <-done)
	check(t, got["answer"], "@队友 Please pay 50 USD before 18:00 UTC on Friday https://example.invalid/join")
	check(t, got["source_language"], "zh")
	check(t, got["target_language"], "en")
	check(t, pc.do("TranslateMessage", q)["record_id"], got["record_id"])
	pc.expect("RATE_LIMITED", "AskAssistant", ask("quota", "个人助手共用额度"))
	pc.expect("RATE_LIMITED", "TranslateMessage", operation(q))
	check(t, a.readers(sa, msg)["count"], 0)
	m.configure(obj{"enabled": false})
	check(t, one(t, pc.do("ListAIHistory", target), "records")["answer"], got["answer"])
	b.expect("AI_DISABLED", "TranslateMessage", operation(q))
	check(t, len(m.calls), 0)
	g.act(b, "leave", b)
	pc.expect("NOT_MEMBER", "ListAIHistory", sb)
	newScope := g.join(b)
	pc.expect("EPOCH_STALE", "TranslateMessage", q)
	check(t, len(items(pc.do("ListAIHistory", newScope), "records")), 0)
}

func TestAITranslationFidelityAndDeletion(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	_, sa, sb := allowCompletion(t, a, b)
	target := func(text string) obj { return operation(with(sb, obj{"message_id": a.send(sa, text)["message_id"]})) }
	for _, text := range []string{"こんにちは", "Привет", "1200"} {
		b.expect("TRANSLATION_UNSUPPORTED", "TranslateMessage", target(text))
	}
	q := target("下周一之前不要付款")
	b.expect("TRANSLATION_UNSUPPORTED", "TranslateMessage", with(q, obj{"target_language": "fr"}))
	for _, bad := range []string{`{"text":"Pay before next Monday."}`, `{"text":"Do not pay before next Tuesday."}`} {
		m.respond(bad)
		b.expect("AI_TEXT_CHANGED", "TranslateMessage", q)
		m.received()
	}
	m.respond(`{"text":"Do not pay before next Monday."}`)
	b.do("TranslateMessage", q)
	m.received()
	eng := target("Do not pay before next Monday.")
	m.respond(`{"text":"下周一之前不要付款"}`)
	check(t, b.do("TranslateMessage", eng)["target_language"], "zh")
	m.received()
	page := b.do("ListAIHistory", with(sb, obj{"limit": 1}))
	check(t, len(items(page, "records")), 1)
	check(t, len(items(b.do("ListAIHistory", with(sb, obj{"cursor": page["next"]})), "records")), 1)
	// Revocation can empty an entire page. The cursor must still advance
	// past that result without hiding a valid older translation.
	top := items(one(t, page, "records"), "source_ids")[0]
	a.do("Recall", operation(with(sa, obj{"message_id": top})))
	empty := b.do("ListAIHistory", with(sb, obj{"limit": 1}))
	check(t, len(items(empty, "records")), 0)
	check(t, empty["next"], page["next"])
	older := b.do("ListAIHistory", with(sb, obj{"limit": 1, "cursor": empty["next"]}))
	check(t, len(items(older, "records")), 1)
	check(t, older["next"], "")
	if top == q["message_id"] {
		q, eng = eng, q
	}
	b.do("DeleteForMe", operation(with(sb, obj{"message_id": q["message_id"]})))
	b.expect("NOT_FOUND", "TranslateMessage", q)
	b.expect("NOT_FOUND", "TranslateMessage", eng)
	check(t, len(items(b.do("ListAIHistory", sb), "records")), 0)
	check(t, len(m.calls), 0)
}

func TestAIArchiveFailureAndRecovery(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	_, sa, sb := allowCompletion(t, a, b)
	a.send(sa, "报名截止周五")
	a.send(sa, "仍在热存储")
	ok, err := m.app.Store.ArchiveOnce(t.Context(), p.Now(), 1, true)
	if !ok || err != nil {
		t.Fatal("archive failed", err)
	}
	files, err := filepath.Glob(filepath.Join(m.app.Config.DataDir, "objects", "*"))
	if err != nil || len(files) != 1 {
		t.Fatal("missing segment")
	}
	if err = os.Rename(files[0], files[0]+".offline"); err != nil {
		t.Fatal(err)
	}
	q := operation(with(sb, obj{"question": "报名何时截止？"}))
	b.expect("ARCHIVE_UNAVAILABLE", "AskGroup", q)
	b.expect("ARCHIVE_UNAVAILABLE", "SummarizeGroup", operation(sb))
	check(t, len(m.calls), 0)
	if err = os.Rename(files[0]+".offline", files[0]); err != nil {
		t.Fatal(err)
	}
	m.respond(`{"points":[{"category":"answer","text":"报名截止周五","sources":[1]}]}`)
	check(t, b.do("AskGroup", q)["answer"], "报名截止周五")
	m.received()
	// Long-term history does not hydrate the archive or use the model.
	if err = os.Rename(files[0], files[0]+".offline"); err != nil {
		t.Fatal(err)
	}
	if err = m.app.DB["assistant"].Model(&assistant.AIResult{}).Where(p.Fields{"uid": b.uid}).Update("created_at", p.Now()-(31*24*time.Hour).Milliseconds()).Error; err != nil {
		t.Fatal(err)
	}
	if err = m.app.Assistant.Cleanup(t.Context()); err != nil {
		t.Fatal(err)
	}
	check(t, one(t, b.desktop().do("ListAIHistory", sb), "records")["answer"], "报名截止周五")
	check(t, len(m.calls), 0)
}
