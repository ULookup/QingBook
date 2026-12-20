package tests

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant"
	"qingbook/internal/services/space"
)

func expressionInput(t *testing.T, call modelCall) obj {
	t.Helper()
	msgs := items(call.payload, "messages")
	check(t, len(msgs), 2)
	check(t, call.payload["tools"], nil)
	var data obj
	if err := json.Unmarshal([]byte(msgs[1].(obj)["content"].(string)), &data); err != nil {
		t.Fatal(err)
	}
	return data
}

func TestExpressionRewrite(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	direct := a.connect(b)
	a.send(direct, "不要访问相邻私聊")
	draft := with(direct, obj{"draft_version": 1, "selection_start": 3, "text": "@小青 我周五不能到，最多出 50 元，见 https://example.test/event。", "style": "polite"})
	m.respond(`{"text":"[[P1]] 不好意思，周五我无法到场，最多出 50 元，详见 [[P2]]。"}`)
	preview := b.do("RewriteDraft", draft)
	check(t, preview["selection_start"], 3)
	check(t, preview["selection_end"], 3+utf8.RuneCountInString(draft["text"].(string)))
	check(t, preview["original"], draft["text"])
	check(t, preview["text"], "@小青 不好意思，周五我无法到场，最多出 50 元，详见 https://example.test/event。")
	input := expressionInput(t, m.received())
	check(t, len(input), 2)
	check(t, input["text"], "[[P1]] 我周五不能到，最多出 50 元，见 [[P2]]。")
	check(t, len(items(b.do("GetHistory", direct), "messages")), 1)
	check(t, len(items(b.do("ListMemories", nil), "memories")), 0)
	check(t, len(items(b.do("ListAssistantThreads", nil), "threads")), 0)
	m.respond(`{"text":"[[P1]] 我周五不能到，最多出 500 元，见 [[P2]]。"}`)
	b.expect("AI_TEXT_CHANGED", "RewriteDraft", with(draft, obj{"draft_version": 2}))
	m.received()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	group := with(sb, obj{"draft_version": 3, "text": "明天见", "style": "concise"})
	b.expect("FORBIDDEN", "RewriteDraft", group)
	a.do("SetGroupAI", operation(with(sa, obj{"enabled": true})))
	for i, change := range []string{"cancel", "revoke"} {
		hold := make(chan struct{})
		m.replies <- modelReply{body: textReply(`{"text":"明天见！"}`), block: hold}
		result := make(chan answer, 1)
		version := 4 + i
		go func() { result <- b.request("RewriteDraft", with(group, obj{"draft_version": version})) }()
		m.received()
		switch change {
		case "cancel":
			b.do("CancelCompletion", obj{"draft_version": version})
		case "revoke":
			a.do("SetGroupAI", operation(with(sa, obj{"enabled": false, "expected_version": 1})))
			a.do("SetGroupAI", operation(with(sa, obj{"enabled": true, "expected_version": 2})))
		}
		close(hold)
		check(t, (<-result).code, "AI_CONTEXT_STALE")
	}
	m.respond(`{"text":"明天见。"}`)
	check(t, b.do("RewriteDraft", with(group, obj{"draft_version": 6}))["group_version"], 3)
	check(t, expressionInput(t, m.received())["text"], "明天见")
}

func privacyConsent(draft, preview obj) obj {
	return with(draft, obj{"consent": true, "preview_id": preview["preview_id"], "redacted_text": preview["redacted_text"]})
}

func TestExpressionPrivacy(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b := m.register(), m.register()
	parent := b.do("CreatePost", operation(obj{"visibility": "public", "text": "不得外发的转帖原文"}))
	post := a.do("CreatePost", operation(obj{"visibility": "private", "text": "本人旧文", "repost_id": parent["post_id"]}))
	text := "电话 13800138000，住幸福路12号3栋601室，每周三晚独自在家。"
	draft := obj{"draft_version": 1, "text": text, "visibility": "public", "post_id": post["post_id"], "expected_version": 1}
	a.expect("INVALID_ARGUMENT", "CheckPostPrivacy", with(draft, obj{"visibility": "friends"}))
	a.expect("FORBIDDEN", "CheckPostPrivacy", with(draft, obj{"post_id": parent["post_id"]}))
	preview := a.do("CheckPostPrivacy", draft)
	check(t, preview["basic_only"], true)
	check(t, len(items(preview, "findings")), 2)
	check(t, len(m.calls), 0)
	confirm := privacyConsent(draft, preview)
	wrong := a.do("CheckPostPrivacy", with(confirm, obj{"redacted_text": text}))
	check(t, wrong["basic_only"], true)
	check(t, len(m.calls), 0)
	a.desktop().expect("AI_CONTEXT_STALE", "CheckPostPrivacy", confirm)
	m.respond(`{"risks":[{"quote":"每周三晚独自在家","risk":"可能暴露固定独处时段","replacement":"有时在家"}]}`)
	review := a.do("CheckPostPrivacy", confirm)
	check(t, review["basic_only"], false)
	check(t, len(items(review, "findings")), 3)
	modelInput := expressionInput(t, m.received())
	check(t, len(modelInput), 1)
	check(t, modelInput["text"], preview["redacted_text"])
	for _, forbidden := range []string{"13800138000", "幸福路", "601", "不得外发", "本人旧文", a.uid, b.uid} {
		if strings.Contains(modelInput["text"].(string), forbidden) {
			t.Errorf("raw value in privacy check: %s", forbidden)
		}
	}
	a.expect("AI_CONTEXT_STALE", "CheckPostPrivacy", confirm)
	if !strings.Contains(review["notice"].(string), "未检查图片") {
		t.Fatal("scope not disclosed")
	}
	postAfter := a.do("GetPost", obj{"post_id": post["post_id"]})
	check(t, postAfter["visibility"], "private")
	check(t, postAfter["text"], "本人旧文")
	draft = with(draft, obj{"draft_version": 2})
	confirm = privacyConsent(draft, a.do("CheckPostPrivacy", draft))
	check(t, a.do("CheckPostPrivacy", with(confirm, obj{"consent": false}))["reason"], "DECLINED")
	a.expect("AI_CONTEXT_STALE", "CheckPostPrivacy", confirm)
	uncertain := a.do("CheckPostPrivacy", with(draft, obj{"draft_version": 3, "text": "请联系我，一三八零零一三八零零零"}))
	check(t, uncertain["preview_id"], "")
	check(t, uncertain["redacted_text"], "")
	check(t, uncertain["reason"], "REDACTION_UNCERTAIN")
	check(t, len(m.calls), 0)
	draft = with(draft, obj{"draft_version": 4})
	pending := privacyConsent(draft, a.do("CheckPostPrivacy", draft))
	hold := make(chan struct{})
	m.replies <- modelReply{body: textReply(`{"risks":[]}`), block: hold}
	result := make(chan answer, 1)
	go func() { result <- a.request("CheckPostPrivacy", pending) }()
	m.received()
	draft = with(draft, obj{"draft_version": 5, "text": text + "继续编辑"})
	next := privacyConsent(draft, a.do("CheckPostPrivacy", draft))
	close(hold)
	check(t, (<-result).code, "AI_CONTEXT_STALE")
	m.replies <- modelReply{status: 503}
	fallback := a.do("CheckPostPrivacy", next)
	m.received()
	check(t, fallback["basic_only"], true)
	check(t, fallback["reason"], "MODEL_UNAVAILABLE")
	check(t, len(items(fallback, "findings")), 2)
}

func spaceAI(d device, enabled bool, version int) obj {
	return d.do("SetSpaceAI", operation(obj{"enabled": enabled, "expected_version": version}))
}

func TestExpressionCommentHistory(t *testing.T) {
	m := model(t)
	m.configure(nil)
	author, writer, viewer, other := m.register(), m.register(), m.register(), m.register()
	pc := viewer.desktop()
	check(t, author.do("GetSpaceAI", nil)["enabled"], false)
	viewer.expect("INVALID_ARGUMENT", "GetSpaceAISources", nil)
	viewer.expect("INVALID_ARGUMENT", "CheckGreeting", nil)
	post := author.do("CreatePost", operation(obj{"visibility": "public", "text": "不送出帖子正文"}))
	ref := obj{"post_id": post["post_id"]}
	comment := func(d device, text string, parent any) any {
		req := with(ref, obj{"text": text})
		if parent != nil {
			req["parent_comment_id"] = parent
		}
		return d.do("CreateComment", operation(req))["comment_id"]
	}
	root := comment(author, "支持新路线", nil)
	query := with(ref, obj{"root_comment_id": root})
	request := operation(query)
	viewer.expect("FORBIDDEN", "SummarizeComments", request)
	check(t, spaceAI(author, true, 0)["version"], 1)
	author.expect("VERSION_CONFLICT", "SetSpaceAI", operation(obj{"enabled": false}))
	spaceAI(writer, true, 0)
	comment(author, "另一串不可见", nil)
	deleted := comment(writer, "已删正文", root)
	comment(author, "依赖已删除父评论", deleted)
	writer.do("DeleteComment", operation(with(ref, obj{"comment_id": deleted})))
	comment(other, "未经授权的内容", root)
	opposition := comment(writer, "反对改线", root)
	question := comment(author, "何时实施？", root)
	const response = `{"points":[{"category":"support","text":"支持新路线","sources":["C3"]},{"category":"oppose","text":"反对改线","sources":["C2"]},{"category":"question","text":"何时实施？","sources":["C1"]},{"category":"view","text":"伪证据","sources":["C99"]}]}`
	m.respond(response)
	result := viewer.do("SummarizeComments", request)
	call := m.received()
	for _, forbidden := range []string{"不送出帖子正文", "另一串不可见", "已删正文", "未经授权", "依赖已删除", author.uid, writer.uid, root.(string), opposition.(string)} {
		if strings.Contains(call.body, forbidden) {
			t.Fatalf("out-of-scope data %s", forbidden)
		}
	}
	check(t, len(items(expressionInput(t, call), "comments")), 3)
	check(t, result["source_count"], 3)
	check(t, result["partial"], true)
	check(t, len(items(result, "points")), 3)
	check(t, items(items(result, "points")[1].(obj), "source_ids")[0], opposition)
	check(t, items(items(result, "points")[2].(obj), "source_ids")[0], question)
	check(t, pc.do("SummarizeComments", request)["record_id"], result["record_id"])
	check(t, len(items(author.do("ListAIHistory", query), "records")), 0)
	viewer.expect("IDEMPOTENCY_CONFLICT", "SummarizeComments", with(request, obj{"root_comment_id": opposition}))
	author.do("DeleteAIRecord", obj{"record_id": result["record_id"]})
	m.configure(obj{"enabled": false})
	check(t, one(t, pc.do("ListAIHistory", query), "records")["record_id"], result["record_id"])
	check(t, len(m.calls), 0)
	pc.do("DeleteAIRecord", obj{"record_id": result["record_id"]})
	check(t, len(items(viewer.do("ListAIHistory", query), "records")), 0)
	viewer.expect("AI_CONTEXT_STALE", "SummarizeComments", request)
	m.configure(nil)
	m.respond(response)
	viewer.do("SummarizeComments", operation(query))
	m.received()
	spaceAI(writer, false, 1)
	spaceAI(writer, true, 2)
	check(t, len(items(pc.do("ListAIHistory", query), "records")), 0)
	m.respond(response)
	viewer.do("SummarizeComments", operation(query))
	m.received()
	writer.do("DeleteComment", operation(with(ref, obj{"comment_id": opposition})))
	check(t, len(items(pc.do("ListAIHistory", query), "records")), 0)
	m.respond(`{"points":[{"category":"question","text":"何时实施？","sources":["C1"]}]}`)
	viewer.do("SummarizeComments", operation(query))
	m.received()
	author.do("UpdatePost", operation(with(ref, obj{"visibility": "friends", "text": "收窄可见性", "expected_version": 1})))
	check(t, len(items(pc.do("ListAIHistory", query), "records")), 0)
	check(t, len(m.calls), 0)
}

func TestExpressionCommentLimitAndRevocation(t *testing.T) {
	m := model(t)
	m.configure(nil)
	a, b, c := m.register(), m.register(), m.register()
	spaceAI(a, true, 0)
	spaceAI(b, true, 0)
	original := a.do("CreatePost", operation(obj{"visibility": "public", "text": "原帖"}))
	mid := b.do("CreatePost", operation(obj{"visibility": "public", "text": "中间层", "repost_id": original["post_id"]}))
	post := a.do("CreatePost", operation(obj{"visibility": "public", "text": "转帖", "repost_id": mid["post_id"]}))
	root := a.do("CreateComment", operation(obj{"post_id": post["post_id"], "text": "更早内容"}))
	query := obj{"post_id": post["post_id"], "root_comment_id": root["comment_id"]}
	var rows []space.Comment
	for i := range 103 {
		rows = append(rows, space.Comment{CommentID: p.ID("cmt"), PostID: post["post_id"].(string), RootID: root["comment_id"].(string), ParentID: root["comment_id"].(string), Author: a.uid, ReplyUID: a.uid, CreatedAt: p.Now() + int64(i) + 1, BodyText: "少数反对"})
	}
	if err := m.app.DB["space"].Create(&rows).Error; err != nil {
		t.Fatal(err)
	}
	const response = `{"points":[{"category":"oppose","text":"有反对意见","sources":["C1"]}]}`
	m.respond(response)
	v := c.do("SummarizeComments", operation(query))
	check(t, v["source_count"], 100)
	check(t, v["partial"], true)
	check(t, items(v, "source_ids")[0], rows[102].CommentID)
	if strings.Contains(m.received().body, "更早内容") {
		t.Fatal("older comment included")
	}
	a.do("CreateComment", operation(obj{"post_id": post["post_id"], "parent_comment_id": root["comment_id"], "text": "后来新增的讨论"}))
	originalRecord := one(t, c.do("ListAIHistory", query), "records")
	check(t, originalRecord["record_id"], v["record_id"])
	check(t, items(originalRecord, "source_ids")[0], rows[102].CommentID)
	hold := make(chan struct{})
	m.replies <- modelReply{body: textReply(response), block: hold}
	done := make(chan answer, 1)
	refresh := operation(query)
	go func() { done <- c.request("SummarizeComments", refresh) }()
	m.received()
	c.desktop().expect("AI_BUSY", "SummarizeComments", refresh)
	check(t, len(m.calls), 0)
	b.do("DeletePost", operation(obj{"post_id": mid["post_id"], "expected_version": 1}))
	close(hold)
	check(t, (<-done).code, "AI_CONTEXT_STALE")
	check(t, len(items(c.do("ListAIHistory", query), "records")), 0)
	var n int64
	if err := m.app.DB["assistant"].Model(&assistant.AIResult{}).Count(&n).Error; err != nil {
		t.Fatal(err)
	}
	check(t, n, 1)
}

func greetingSubmit(preview obj) obj {
	return operation(obj{"user_id": preview["user_id"], "post_id": preview["post_id"], "preview_id": preview["preview_id"], "draft_version": preview["draft_version"], "text": preview["text"]})
}

func TestExpressionSpaceGreeting(t *testing.T) {
	m := model(t)
	m.configure(nil)
	author, viewer := m.register(), m.register()
	pc := viewer.desktop()
	post := author.do("CreatePost", operation(obj{"visibility": "public", "text": "分享摄影路线，其余不能发送"}))
	ask := obj{"post_id": post["post_id"], "expected_version": 1, "selection_start": 2, "selection_end": 6, "intent": "想了解摄影路线", "draft_version": 1}
	viewer.expect("CONTACT_RESTRICTED", "DraftSpaceGreeting", ask)
	spaceAI(author, true, 0)
	m.respond(`{"text":"还记得我吗？我们一起去过。"}`)
	viewer.expect("AI_TEXT_CHANGED", "DraftSpaceGreeting", with(ask, obj{"draft_version": 2}))
	m.received()
	m.respond(`{"text":"你好，方便分享摄影路线吗？"}`)
	v := viewer.do("DraftSpaceGreeting", with(ask, obj{"draft_version": 3}))
	input := expressionInput(t, m.received())
	check(t, len(input), 2)
	check(t, input["excerpt"], "摄影路线")
	check(t, input["intent"], ask["intent"])
	peer := obj{"user_id": author.uid}
	check(t, viewer.do("GetContact", peer)["greeting_id"], "")
	check(t, viewer.do("GetContact", peer)["application_id"], "")
	out := greetingSubmit(v)
	viewer.expect("AI_CONTEXT_STALE", "SendSpaceGreeting", with(out, obj{"text": "未预览的改写"}))
	author.expect("AI_CONTEXT_STALE", "SendSpaceGreeting", out)
	m.configure(obj{"enabled": false})
	v2 := pc.do("DraftSpaceGreeting", with(ask, obj{"edited_text": v["text"]}))
	replies := race(func() answer { return viewer.request("SendSpaceGreeting", out) }, func() answer { return pc.request("SendSpaceGreeting", greetingSubmit(v2)) })
	first := requireOK(t, replies[0])
	check(t, requireOK(t, replies[1])["greeting_id"], first["greeting_id"])
	check(t, viewer.do("SendSpaceGreeting", out)["greeting_id"], first["greeting_id"])
	check(t, pc.do("SendSpaceGreeting", out)["greeting_id"], first["greeting_id"])
	again := viewer.do("DraftSpaceGreeting", with(ask, obj{"draft_version": 4}))
	check(t, again["existing"].(obj)["greeting_id"], first["greeting_id"])
	check(t, again["text"], "")
	check(t, len(m.calls), 0)
	contact := viewer.do("GetContact", peer)
	check(t, contact["source"], "space")
	check(t, contact["direct_allowed"], false)
	check(t, one(t, viewer.do("GetHistory", obj{"conversation_id": contact["conversation_id"]}), "messages")["text"], v["text"])
	accepted := author.do("DecideGreeting", operation(obj{"id": first["greeting_id"], "user_id": viewer.uid, "decision": "accept"}))
	check(t, accepted["friends"], false)
	check(t, accepted["direct_allowed"], true)
	viewer.expect("CONTACT_RESTRICTED", "DraftSpaceGreeting", with(ask, obj{"draft_version": 5}))
}

func TestExpressionSpaceGreetingRestrictions(t *testing.T) {
	f := start(t, false, func(c *app.Config) { c.SenderLimit = 1 })
	author, second, viewer := f.register(), f.register(), f.register()
	spaceAI(author, true, 0)
	spaceAI(second, true, 0)
	post := author.do("CreatePost", operation(obj{"visibility": "public", "text": "摄影"}))
	another := second.do("CreatePost", operation(obj{"visibility": "public", "text": "旅行"}))
	ask := obj{"post_id": post["post_id"], "expected_version": 1, "selection_end": 2, "intent": "请教", "edited_text": "方便交流吗？", "draft_version": 1}
	preview := viewer.do("DraftSpaceGreeting", ask)
	spaceAI(author, false, 1)
	spaceAI(author, true, 2)
	viewer.expect("AI_CONTEXT_STALE", "SendSpaceGreeting", greetingSubmit(preview))
	preview = viewer.do("DraftSpaceGreeting", with(ask, obj{"draft_version": 2}))
	author.do("SetGreetingPolicy", obj{"enabled": false})
	viewer.expect("CONTACT_RESTRICTED", "SendSpaceGreeting", greetingSubmit(preview))
	author.do("SetGreetingPolicy", obj{"enabled": true})
	preview = viewer.do("DraftSpaceGreeting", with(ask, obj{"draft_version": 3}))
	sent := viewer.do("SendSpaceGreeting", greetingSubmit(preview))
	author.do("DecideGreeting", operation(obj{"id": sent["greeting_id"], "user_id": viewer.uid, "decision": "reject"}))
	viewer.expect("CONTACT_RESTRICTED", "DraftSpaceGreeting", with(ask, obj{"draft_version": 4}))
	viewer.expect("CONTACT_RESTRICTED", "DraftSpaceGreeting", with(ask, obj{"draft_version": 5, "post_id": another["post_id"]}))
	third := f.register()
	application := third.do("ApplyFriend", operation(obj{"user_id": author.uid, "text": "首段文字"}))
	v := third.do("DraftSpaceGreeting", ask)
	check(t, v["existing"].(obj)["application_id"], application["application_id"])
	check(t, v["text"], "")
	check(t, v["preview_id"], "")
	third.do("DecideFriend", operation(obj{"user_id": author.uid, "id": application["application_id"], "decision": "cancel"}))
	check(t, third.do("DraftSpaceGreeting", with(ask, obj{"draft_version": 2}))["text"], "")
	preview = second.do("DraftSpaceGreeting", ask)
	author.do("ChangeContact", operation(obj{"user_id": second.uid, "action": "block"}))
	second.expect("CONTACT_RESTRICTED", "SendSpaceGreeting", greetingSubmit(preview))
}

func TestExpressionPrivacyConsentRace(t *testing.T) {
	m := model(t)
	m.configure(obj{"timeout_ms": 350})
	a := m.register()
	draft := obj{"draft_version": 1, "visibility": "public", "text": "电话 13800138000"}
	confirmed := privacyConsent(draft, a.do("CheckPostPrivacy", draft))
	hold := make(chan struct{})
	defer close(hold)
	m.replies <- modelReply{body: textReply(`{"risks":[]}`), block: hold}
	finished := make(chan answer, 1)
	go func() { finished <- a.request("CheckPostPrivacy", confirmed) }()
	m.received()
	a.expect("AI_CONTEXT_STALE", "CheckPostPrivacy", confirmed)
	select {
	case v := <-finished:
		fallback := requireOK(t, v)
		check(t, fallback["basic_only"], true)
		check(t, fallback["reason"], "DEADLINE_EXCEEDED")
	case <-time.After(3 * time.Second):
		t.Fatal("privacy check timeout did not recover")
	}
	check(t, len(m.calls), 0)
}

func TestExpressionCommentsBudgetAndReadFailures(t *testing.T) {
	m := model(t)
	m.configure(obj{"context_bytes": 4096})
	a, viewer := m.register(), m.register()
	spaceAI(a, true, 0)
	post := a.do("CreatePost", operation(obj{"visibility": "public", "text": "讨论帖"}))
	root := a.do("CreateComment", operation(obj{"post_id": post["post_id"], "text": strings.Repeat("旧", 1800)}))
	query := obj{"post_id": post["post_id"], "root_comment_id": root["comment_id"]}
	empty := viewer.do("SummarizeComments", operation(query))
	check(t, empty["partial"], true)
	check(t, empty["source_count"], 0)
	check(t, empty["record_id"], "")
	check(t, len(m.calls), 0)
	reply := a.do("CreateComment", operation(obj{"post_id": post["post_id"], "parent_comment_id": root["comment_id"], "text": "新建议"}))
	m.respond(`{"points":[{"category":"view","text":"新建议","sources":["C1"]}]}`)
	v := viewer.do("SummarizeComments", operation(query))
	check(t, v["source_count"], 1)
	check(t, v["partial"], true)
	check(t, items(v, "source_ids")[0], reply["comment_id"])
	call := m.received()
	if len(call.body) > 4096 || strings.Contains(call.body, "旧") {
		t.Fatal("unbounded comment input")
	}
	recoverReads := failReads(t, m.app.DB["space"], space.Comment{})
	viewer.expect("UNAVAILABLE", "ListAIHistory", query)
	viewer.expect("UNAVAILABLE", "SummarizeComments", operation(query))
	recoverReads()
	check(t, one(t, viewer.do("ListAIHistory", query), "records")["record_id"], v["record_id"])
	check(t, len(m.calls), 0)
	m.respond(`{"points":[{"category":"view","text":"没有依据","sources":["C2"]}]}`)
	invalid := viewer.do("SummarizeComments", operation(query))
	m.received()
	check(t, len(items(invalid, "points")), 0)
	check(t, invalid["record_id"], "")
	check(t, len(items(viewer.do("ListAIHistory", query), "records")), 1)
}
