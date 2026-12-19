package tests

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"

	"gorm.io/gorm"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
	"qingbook/internal/services/conversation"
	"qingbook/internal/services/group"
	"qingbook/internal/services/receipt"
)

func TestConcurrentWritersAndPaging(t *testing.T) {
	f := start(t, false)
	a, b := f.register(), f.register()
	other := a.desktop()
	s := a.connect(b)
	const count = 80
	out := make(chan answer, count)
	var wg sync.WaitGroup
	for i := range count {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dev := []device{a, other, b}[i%3]
			args := with(s, obj{"client_msg_id": fmt.Sprintf("parallel-%d", i), "text": fmt.Sprintf("test-%d", i)})
			out <- dev.viaGateway(i).request("SendMessage", args)
		}()
	}
	wg.Wait()
	close(out)
	seen := map[string]bool{}
	for r := range out {
		seq := requireOK(t, r)["seq"].(string)
		if seen[seq] {
			t.Fatal("duplicate sequence", seq)
		}
		seen[seq] = true
	}
	check(t, len(seen), count)
	fixed := a.do("GetHistory", with(s, obj{"limit": 7}))
	check(t, fixed["through_seq"], count)
	a.send(s, "after snapshot")
	after := 0
	for {
		page := b.do("PullTimeline", with(s, obj{"after_seq": after, "through_seq": fixed["through_seq"], "limit": 7}))
		for _, row := range items(page, "messages") {
			after++
			check(t, row.(obj)["seq"], after)
		}
		check(t, page["scanned_through"], after)
		if !page["has_more"].(bool) {
			break
		}
	}
	check(t, after, count)
	for {
		messages := items(fixed, "messages")
		for i := len(messages) - 1; i >= 0; i-- {
			check(t, messages[i].(obj)["seq"], after)
			after--
		}
		if !fixed["has_more"].(bool) {
			break
		}
		fixed = other.do("GetHistory", with(s, obj{"before_seq": fixed["next_before"], "through_seq": count, "limit": 7}))
	}
	check(t, after, 0)
}

func TestRestartAndReplay(t *testing.T) {
	f := start(t, false, func(c *app.Config) {})
	a, b := f.register(), f.register()
	s := a.connect(b)
	cmd := with(s, obj{"client_msg_id": "lost", "text": "restart"})
	m := a.do("SendMessage", cmd)
	b.viewed(s, m)
	hidden := a.send(s, "deleted")
	b.do("DeleteForMe", operation(with(s, obj{"message_id": hidden["message_id"]})))
	settings := b.do("SetConversation", operation(with(s, obj{"pinned": true, "muted": true})))
	check(t, settings["pinned"], true)
	c := f.app.Config
	f.app.Close()
	f.app = nil
	a2, e := app.Start(context.Background(), c)
	if e != nil {
		t.Fatal(e)
	}
	f.app = a2
	f.url = a2.PublicURL
	check(t, a.do("SendMessage", cmd)["message_id"], m["message_id"])
	check(t, one(t, b.do("GetHistory", s), "messages")["message_id"], m["message_id"])
	check(t, a.readers(s, m)["count"], 1)
	overview := b.overview(s["conversation_id"].(string))
	check(t, overview["pinned"], true)
	check(t, overview["muted"], true)
	check(t, overview["unread"], 0)
	check(t, overview["last"].(obj)["text"], "restart")
}

func TestFullGroupWithSparseViews(t *testing.T) {
	f := start(t, false, func(c *app.Config) { c.MaxMembers = 2000 })
	a, b := f.register(), f.register()
	g := a.create()
	sa := g.scope(a)
	m := a.send(sa, "2000")
	// Seed the membership and range tables to test the real 2,000-member
	// ListMembers/GetReaders path without 1,999 expensive account registrations.
	ctx := context.Background()
	db := f.app.DB["group"]
	err := db.Write(ctx, func(tx *gorm.DB) error {
		var members []group.Member
		for i := 1; i < 2000; i++ {
			members = append(members, group.Member{CID: g.id, UID: fmt.Sprintf("u-%04d", i), Epoch: int64(i + 1), JoinedSeq: 1, MemberRole: "member"})
		}
		if err := tx.CreateInBatches(&members, 256).Error; err != nil {
			return err
		}
		return tx.Model(&group.Group{}).Where(p.Fields{"cid": g.id}).Updates(p.Fields{"member_count": 2000, "version": 2000}).Error
	})
	if err != nil {
		t.Fatal(err)
	}
	err = f.app.DB["receipt"].Write(ctx, func(tx *gorm.DB) error {
		var ranges []receipt.ReadRange
		for i := 1; i < 2000; i++ {
			// Odd readers are from a previous membership and must not count.
			epoch := i + 1 - i%2
			ranges = append(ranges, receipt.ReadRange{CID: g.id, UID: fmt.Sprintf("u-%04d", i), Epoch: int64(epoch), StartSeq: 1, EndSeq: 1})
		}
		return tx.CreateInBatches(&ranges, 256).Error
	})
	if err != nil {
		t.Fatal(err)
	}
	check(t, len(items(g.state(a), "members")), 2000)
	a.expect("GROUP_FULL", "ChangeMember", g.change(a, "invite", b))
	target := with(sa, obj{"message_id": m["message_id"], "limit": 100})
	var ids []string
	for {
		page := a.do("GetReaders", target)
		check(t, page["count"], 999)
		for _, v := range items(page, "readers") {
			ids = append(ids, v.(string))
		}
		if page["next"] == "" {
			break
		}
		target["cursor"] = page["next"]
	}
	check(t, len(ids), 999)
	if !sort.StringsAreSorted(ids) {
		t.Fatal("unstable reader ordering")
	}
	for i, id := range ids {
		check(t, id, fmt.Sprintf("u-%04d", 2*(i+1)))
	}
}

func TestCommitRollbackAndFailClosed(t *testing.T) {
	f := start(t, false, func(c *app.Config) {})
	a, b := f.register(), f.register()
	s := a.connect(b)
	db := f.app.DB["message-store"]
	var offline atomic.Bool
	offline.Store(true)
	err := db.Callback().Create().Before("gorm:create").Register("test:outbox_offline", func(tx *gorm.DB) {
		if offline.Load() && tx.Statement.Table == (p.Outbox{}).TableName() {
			tx.AddError(errors.New("offline"))
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	cmd := with(s, obj{"client_msg_id": "rollback", "text": "should not be visible"})
	a.expect("UNAVAILABLE", "SendMessage", cmd)
	a.expect("NOT_FOUND", "GetSendResult", with(s, obj{"client_msg_id": "rollback"}))
	check(t, len(items(b.do("GetHistory", s), "messages")), 0)
	offline.Store(false)
	check(t, a.do("SendMessage", cmd)["seq"], 1)
	restore := failReads(t, f.app.DB["conversation"], conversation.HiddenMessage{})
	b.expect("UNAVAILABLE", "GetHistory", s)
	b.expect("UNAVAILABLE", "SyncOverview", nil)
	restore()
	check(t, one(t, b.do("GetHistory", s), "messages")["seq"], 1)
	b.do("SyncOverview", nil)
}
