package tests

import (
	"testing"

	p "qingbook/internal/platform"
)

func publishQBRecruitment(t *testing.T, a device, scope obj, activity any) obj {
	t.Helper()
	draft := operation(with(scope, obj{"activity_id": activity, "public_fields": obj{"topic": "sport", "area": "west", "time_period": "morning", "openings": 10}, "deadline": p.Now() + 30*minute}))
	first := a.do("PrepareRecruitment", draft)
	check(t, first["status"], "draft")
	check(t, first["post_id"], "")
	check(t, a.do("PrepareRecruitment", draft)["draft_id"], first["draft_id"])
	payload := operation(with(scope, obj{"draft_id": first["draft_id"], "version": first["version"], "acknowledge_history": true}))
	a.expect("INVALID_ARGUMENT", "PublishRecruitment", operation(with(payload, obj{"acknowledge_history": false})))
	result := a.do("PublishRecruitment", payload)
	check(t, result["status"], "open")
	check(t, a.do("PublishRecruitment", payload)["post_id"], result["post_id"])
	return result
}

func TestQB16PublicRecruitmentAndCompetingEntries(t *testing.T) {
	f := start(t, false)
	a, b, c := f.register(), f.register(), f.register()
	g := a.create()
	sa := g.scope(a)
	now := p.Now() + 60*minute
	activity := a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(now, "精确场地和报名说明")})))
	id := activity["schedule_id"].(string)
	published := publishQBRecruitment(t, a, sa, id)
	post := obj{"post_id": published["post_id"]}
	public := b.do("GetPost", post)
	check(t, public["recruitment"], true)
	preview := b.do("GetRecruitment", post)
	check(t, preview["my_state"], "eligible")
	for _, v := range []obj{public, preview, b.do("SearchPosts", obj{"query": "公开招募"})} {
		requirePrivateEntry(t, v, g.id, id, "体育场", "精确场地", "周末球赛", b.uid)
	}
	b.expect("INVALID_ARGUMENT", "CheckRecruitment", post)
	b.expect("INVALID_ARGUMENT", "PreviewRecruitment", post)
	link := a.do("CreateJoinLink", createQBLink(sa))
	form := applyQBEntry(preview)
	linkForm := applyQBEntry(b.do("ResolveJoinLink", obj{"secret": link["secret"]}))
	results := race(func() answer { return b.request("ApplyFromEntry", form) }, func() answer { return b.request("ApplyFromEntry", linkForm) })
	req := requireOK(t, results[0])
	check(t, requireOK(t, results[1])["join_request_id"], req["join_request_id"])
	check(t, one(t, a.do("ListEntryRequests", sa), "items")["join_request_id"], req["join_request_id"])
	requirePrivateEntry(t, req, g.id, id)
	check(t, len(items(b.do("ListGroups", nil), "groups")), 0)
	a.do("ChangeMember", qbApprove(g, b, req))
	sb := g.scope(b)
	check(t, len(items(b.do("ListSchedules", interval(now)), "schedules")), 0)
	check(t, b.do("GetActivity", with(sb, obj{"activity_id": id}))["joined"], false)
	b.do("JoinActivity", operation(with(sb, obj{"activity_id": id, "expected_version": activity["version"]})))
	check(t, len(items(b.do("ListSchedules", interval(now)), "schedules")), 1)
	b.expect("FORBIDDEN", "PrepareRecruitment", operation(with(sb, obj{"activity_id": id, "public_fields": preview["public_fields"], "deadline": p.Now() + minute})))
	a.expect("INVALID_ARGUMENT", "PrepareRecruitment", operation(with(sa, obj{"activity_id": id, "public_fields": with(preview["public_fields"].(obj), obj{"area": "体育场东门"}), "deadline": p.Now() + minute})))
	cform := applyQBEntry(c.do("GetRecruitment", post))
	reqC := c.do("ApplyFromEntry", cform)
	check(t, len(items(c.do("ListGroups", nil), "groups")), 0)
	a.do("CloseRecruitment", operation(with(sa, obj{"recruitment_id": published["recruitment_id"], "version": published["version"]})))
	check(t, c.do("GetRecruitment", post)["my_state"], "closed")
	a.expect("VERSION_CONFLICT", "ChangeMember", qbApprove(g, c, reqC))
	check(t, c.do("GetEntryRequest", obj{"join_request_id": reqC["join_request_id"]})["my_state"], "invalid")
	check(t, b.do("GetActivity", with(sb, obj{"activity_id": id}))["joined"], true)
}

func TestQB16RecruitmentRevalidatesSource(t *testing.T) {
	f := start(t, false)
	a, b, c := f.register(), f.register(), f.register()
	g := a.create()
	sa := g.scope(a)
	now := p.Now() + 60*minute
	original := appointment(now, "早起座谈")
	activity := a.do("CreateActivity", operation(with(sa, obj{"appointment": original})))
	id := activity["schedule_id"]
	release := func() (obj, obj) {
		published := publishQBRecruitment(t, a, sa, id)
		post := obj{"post_id": published["post_id"]}
		return post, applyQBEntry(b.do("GetRecruitment", post))
	}
	post, form := release()
	req := c.do("ApplyFromEntry", applyQBEntry(c.do("GetRecruitment", post)))
	a.do("UpdatePost", operation(with(post, obj{"text": "取消招募", "visibility": "private", "expected_version": 1})))
	b.expect("NOT_FOUND", "GetRecruitment", post)
	b.expect("NOT_FOUND", "ApplyFromEntry", form)
	a.expect("VERSION_CONFLICT", "ChangeMember", qbApprove(g, c, req))
	check(t, c.do("GetEntryRequest", obj{"join_request_id": req["join_request_id"]})["my_state"], "invalid")
	post, form = release()
	change := with(sa, obj{"activity_id": id, "expected_version": activity["version"], "appointment": with(original, obj{"description": "补充说明"})})
	edited := a.do("UpdateActivity", operation(change))
	check(t, b.do("GetRecruitment", post)["my_state"], "eligible")
	edited = a.do("UpdateActivity", operation(with(change, obj{"expected_version": edited["version"], "appointment": with(original, obj{"location": "更换场地"})})))
	check(t, b.do("GetRecruitment", post)["my_state"], "closed")
	b.expect("NOT_FOUND", "ApplyFromEntry", form)
	post, form = release()
	a.do("CancelActivity", operation(with(sa, obj{"activity_id": id, "expected_version": edited["version"]})))
	b.expect("NOT_FOUND", "ApplyFromEntry", form)
	check(t, b.do("GetRecruitment", post)["my_state"], "closed")
}

func TestQB16OwnerTransferDoesNotRestoreEntries(t *testing.T) {
	f := start(t, false)
	a, b, c := f.register(), f.register(), f.register()
	g := a.create()
	sa := g.scope(a)
	g.join(b)
	id := a.do("CreateActivity", operation(with(sa, obj{"appointment": appointment(p.Now()+60*minute, "下午讨论")})))["schedule_id"]
	published := publishQBRecruitment(t, a, sa, id)
	post := obj{"post_id": published["post_id"]}
	link := a.do("CreateJoinLink", createQBLink(sa))
	req := c.do("ApplyFromEntry", applyQBEntry(c.do("GetRecruitment", post)))
	g.act(a, "transfer", b)
	g.act(b, "transfer", a)
	check(t, c.do("GetRecruitment", post)["my_state"], "closed")
	check(t, c.do("GetEntryRequest", obj{"join_request_id": req["join_request_id"]})["my_state"], "invalid")
	a.expect("VERSION_CONFLICT", "ChangeMember", qbApprove(g, c, req))
	c.expect("NOT_FOUND", "ResolveJoinLink", obj{"secret": link["secret"]})
}
