package tests

import (
	"context"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
	"qingbook/internal/services/message"
	messagestore "qingbook/internal/services/message-store"
	messagepb "qingbook/internal/services/message/proto"
	searchpb "qingbook/internal/services/search/proto"
)

// Keep the index deliberately stale while using real gRPC, SQL, archive and
// viewer state for every access check and every byte returned to the caller.
type historyIndex struct {
	searchpb.SearchClient
	covered int64
	rows    []*messagepb.Item
	find    func(context.Context, *searchpb.Query) (*searchpb.Hits, error)
}

func (idx *historyIndex) FindMessages(ctx context.Context, q *searchpb.Query, _ ...grpc.CallOption) (*searchpb.Hits, error) {
	if idx.find != nil {
		return idx.find(ctx, q)
	}
	out := &searchpb.Hits{IndexedThrough: idx.covered}
	for i := len(idx.rows) - 1; i >= 0; i-- {
		row := idx.rows[i]
		if row.Seq > min(q.ThroughSeq, idx.covered) || q.BeforeSeq > 0 && row.Seq >= q.BeforeSeq ||
			row.ServerTime < q.FromTime || q.ToTime > 0 && row.ServerTime > q.ToTime || !strings.Contains(row.Text, q.Query) {
			continue
		}
		if len(out.Hits) == int(q.Limit) {
			out.HasMore = true
			break
		}
		out.Hits = append(out.Hits, &searchpb.Hit{Id: row.MessageId, Version: row.StateSeq, Seq: row.Seq, CreatedAt: row.ServerTime})
	}
	return out, nil
}

func historyFixture(t *testing.T, viewer device, scope obj) (context.Context, *message.Service, *historyIndex, *messagepb.Page) {
	t.Helper()
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: viewer.uid, Session: viewer.sid})
	r := &messagepb.Page{ConversationId: scope["conversation_id"].(string)}
	if epoch, ok := scope["membership_epoch"].(string); ok {
		var err error
		if r.MembershipEpoch, err = strconv.ParseInt(epoch, 10, 64); err != nil {
			t.Fatal(err)
		}
	}
	rpc := viewer.app.RPC
	all, err := rpc.Message.GetHistory(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	idx := &historyIndex{rows: all.Messages, covered: all.ThroughSeq}
	service := &message.Service{Store: rpc.Store, Group: rpc.Group, Friend: rpc.Friend, Conversation: rpc.Conversation, Search: idx}
	r.Query = "查找"
	return ctx, service, idx, r
}

func TestSearchHistoryPrefixTailAndStableCursor(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b := f.register(), f.register()
	scope := a.connect(b)
	for _, text := range []string{"查找一", "二查找", "other", "查找四", "other", "other", "七查找", "other", "查找九"} {
		a.send(scope, text)
	}
	ctx, svc, idx, r := historyFixture(t, b, scope)
	if ok, err := f.app.Store.ArchiveOnce(ctx, p.Now(), 5, true); !ok || err != nil {
		t.Fatal("archive", ok, err)
	}
	r.Limit = 3
	read := func(next int64, want ...int64) {
		t.Helper()
		before := proto.CloneOf(r)
		page, err := svc.SearchHistory(ctx, r)
		if err != nil || !proto.Equal(r, before) || page.ThroughSeq != 9 || page.NextBefore != next ||
			page.HasMore != (next != 0) || len(page.Messages) != len(want) {
			t.Fatalf("before %v: got %v %v, want %v, next %d", before, page, err, want, next)
		}
		for i, seq := range want {
			check(t, page.Messages[i].Seq, seq)
		}
		r.BeforeSeq, r.ThroughSeq = page.NextBefore, page.ThroughSeq
	}
	idx.covered = 5
	read(7, 7, 9) // one full tail page
	a.send(scope, "查找十")
	read(2, 2, 4) // one tail row and two archived hits
	idx.covered = 10
	read(0, 1)
	r.BeforeSeq = 0
	read(4, 4, 7, 9) // skip nonmatching positions, keep the original snapshot
	read(0, 1, 2)
	r.BeforeSeq = 0
	idx.covered = 6
	read(7, 7, 9) // tail exactly fills the page, prefix is still pending
	idx.covered = 0
	read(4, 4) // coverage lost, ordinary page stays compatible with the cursor
	idx.covered = 10
	read(0, 1, 2)
}

func TestSearchHistorySparseLongConversation(t *testing.T) {
	token := p.Random(32)
	f := start(t, false, func(c *app.Config) { c.IndexToken = token })
	a, b := f.register(), f.register()
	scope := a.connect(b)
	a.send(scope, "查找")
	ctx, svc, idx, r := historyFixture(t, b, scope)
	sh := f.app.Store.Route(r.ConversationId)
	const total = 20000
	body := func(text string) []byte {
		data, err := proto.Marshal(&messagepb.Item{Text: text})
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	other, match := body("other"), body(r.Query)
	rows := make([]messagestore.Message, 0, total-1)
	for seq := int64(2); seq <= total; seq++ {
		id := "m-" + strconv.FormatInt(seq, 10)
		row := messagestore.Message{CID: r.ConversationId, MID: id, Seq: seq, StateSeq: seq,
			Sender: a.uid, ClientID: id, CreatedAt: idx.rows[0].ServerTime + seq, MsgType: "text", Body: other}
		if seq == 5000 || seq == 15000 || seq == total {
			row.Body = match
		}
		rows = append(rows, row)
	}
	if err := sh.On(sh.DB.WithContext(ctx), messagestore.Message{}).CreateInBatches(&rows, 200).Error; err != nil {
		t.Fatal(err)
	}
	if err := sh.On(sh.DB.WithContext(ctx), messagestore.TimelineHead{}).Where(p.Fields{"cid": r.ConversationId}).Update("seq", total).Error; err != nil {
		t.Fatal(err)
	}
	// Rebuild from the store with no event log for the imported history.
	// Keep just the four sparse candidates in the simulated search index.
	idx.rows = nil
	reader := p.WithIndexReader(ctx, token)
	for after := int64(0); after < total; {
		batch, err := f.app.RPC.Store.ReadMessageIndex(reader, &searchpb.IndexRead{
			ConversationId: r.ConversationId, AfterSeq: after, ThroughSeq: total, Limit: 100,
		})
		if err != nil || len(batch.Documents) != 100 || batch.ThroughSeq != after+100 {
			t.Fatalf("rebuild stalled after %d: %v", after, err)
		}
		for i, doc := range batch.Documents {
			if doc.Seq != after+int64(i)+1 || !doc.Active {
				t.Fatalf("unexpected document %v", doc)
			}
			if doc.Text == r.Query {
				idx.rows = append(idx.rows, &messagepb.Item{MessageId: doc.Id, Seq: doc.Seq, StateSeq: doc.Version, ServerTime: doc.CreatedAt, Text: doc.Text})
			}
		}
		after = batch.ThroughSeq
	}
	check(t, len(idx.rows), 4)
	var transferred atomic.Int64
	err := sh.DB.Callback().Query().After("gorm:query").Register("test:history_source_rows", func(tx *gorm.DB) {
		if tx.Statement.Table == sh.Name("messages") {
			transferred.Add(tx.RowsAffected)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	idx.covered = total - 2
	page, err := svc.SearchHistory(ctx, r)
	if err != nil || page.HasMore || len(page.Messages) != 4 || page.ThroughSeq != total {
		t.Fatalf("sparse hits: %v %v", page, err)
	}
	for i, seq := range []int64{1, 5000, 15000, total} {
		check(t, page.Messages[i].Seq, seq)
	}
	check(t, transferred.Swap(0), 5) // three indexed IDs plus the two-row tail
	idx.covered, r.Query = total, "no such message"
	if page, err = svc.SearchHistory(ctx, r); err != nil || page.HasMore || len(page.Messages) != 0 {
		t.Fatalf("no hits: %v %v", page, err)
	}
	check(t, transferred.Load(), 0)
}

func TestSearchHistoryVisibilityAndConcurrentRemoval(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b := f.register(), f.register()
	group := a.create()
	sa, sb := group.scope(a), group.join(b)
	original := a.send(sa, "引用正文")
	reply := a.do("SendMessage", with(sa, obj{
		"client_msg_id": "reply", "text": "查找回复", "reply_to": original["message_id"], "mention_ids": []string{b.uid},
	}))
	a.send(sa, "other")
	hidden := a.send(sa, "查找个人隐藏")
	ctx, svc, idx, r := historyFixture(t, b, sb)
	r.Limit = 2
	b.do("SetReaction", operation(with(sb, obj{"message_id": reply["message_id"], "emoji": "👍"})))
	b.do("DeleteForMe", operation(with(sb, obj{"message_id": hidden["message_id"]})))
	for _, deleted := range []bool{false, true} {
		if deleted {
			b.do("DeleteForMe", operation(with(sb, obj{"message_id": original["message_id"]})))
		}
		page, err := svc.SearchHistory(ctx, r)
		if err != nil || page.HasMore || page.MembershipEpoch != r.MembershipEpoch || len(page.Messages) != 1 {
			t.Fatalf("viewer page: %v %v", page, err)
		}
		it := page.Messages[0]
		if it.MessageId != reply["message_id"] || !it.MentionedMe || it.MyReaction != "👍" || it.ClientMsgId != "" ||
			it.ReplyUnavailable != deleted || deleted && it.ReplyPreview != "" || !deleted && it.ReplyPreview != "引用正文" {
			t.Fatalf("viewer data: %v", it)
		}
	}
	a.do("Recall", operation(with(sa, obj{"message_id": reply["message_id"]})))
	r.Limit = 10
	if page, err := svc.SearchHistory(ctx, r); err != nil || len(page.Messages) != 0 {
		t.Fatalf("stale index after recall: %v %v", page, err)
	}
	calls := 0
	idx.find = func(context.Context, *searchpb.Query) (*searchpb.Hits, error) {
		calls++
		group.act(a, "remove", b)
		return &searchpb.Hits{IndexedThrough: 6}, nil
	}
	for range 2 {
		if page, err := svc.SearchHistory(ctx, r); page != nil || p.Code(err) != "NOT_MEMBER" {
			t.Fatalf("concurrent removal: %v %v", page, err)
		}
	}
	group.join(b)
	if page, err := svc.SearchHistory(ctx, r); page != nil || p.Code(err) != "EPOCH_STALE" {
		t.Fatalf("reused former group grant: %v %v", page, err)
	}
	check(t, calls, 1)
}

func TestSearchHistoryRecalledHitKeepsIndexCursor(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b := f.register(), f.register()
	scope := a.connect(b)
	first := a.send(scope, "查找一")
	a.send(scope, "other")
	last := a.send(scope, "查找三")
	a.send(scope, "other")
	ctx, svc, idx, r := historyFixture(t, b, scope)
	r.Limit, r.ThroughSeq = 1, idx.covered
	a.do("Recall", operation(with(scope, obj{"message_id": last["message_id"]})))

	// The latest hit at 3 is now invisible. A source scan would instead
	// spend this page on the unrelated row at 4.
	page, err := svc.SearchHistory(ctx, r)
	if err != nil || len(page.Messages) != 0 || !page.HasMore || page.NextBefore != 3 {
		t.Fatalf("recall changed index pagination: %v %v", page, err)
	}
	r.BeforeSeq = page.NextBefore
	page, err = svc.SearchHistory(ctx, r)
	if err != nil || page.HasMore || len(page.Messages) != 1 || page.Messages[0].MessageId != first["message_id"] {
		t.Fatalf("missing earlier hit: %v %v", page, err)
	}
}

func TestSearchHistoryRejectsUnusableIndex(t *testing.T) {
	token := p.Random(32)
	f := start(t, false, func(c *app.Config) { c.IndexToken = token })
	a, b := f.register(), f.register()
	scope := a.connect(b)
	a.send(scope, "查找A")
	a.send(scope, "查找a")
	a.send(scope, "查找A")
	ctx, svc, idx, r := historyFixture(t, b, scope)
	r.Query, r.Limit = "查找A", 2
	r.FromTime, r.ToTime = idx.rows[0].ServerTime, idx.rows[2].ServerTime
	expected, err := f.app.RPC.Message.SearchHistory(ctx, r)
	if err != nil || len(expected.Messages) != 1 || expected.NextBefore != 2 {
		t.Fatal("ordinary scan", expected, err)
	}
	if page, err := svc.SearchHistory(ctx, r); err != nil || page.HasMore || len(page.Messages) != 2 {
		t.Fatal("indexed exact match", page, err)
	}
	for _, rejected := range []error{p.Forbidden, p.Invalid, p.Limited} {
		idx.find = func(context.Context, *searchpb.Query) (*searchpb.Hits, error) {
			return nil, rejected
		}
		if got, err := svc.SearchHistory(ctx, r); err != rejected || got != nil {
			t.Fatalf("unexpected fallback for %v: %v %v", rejected, got, err)
		}
	}
	other := idx.rows[1]
	hit := &searchpb.Hit{Id: other.MessageId, Version: other.StateSeq, Seq: other.Seq, CreatedAt: other.ServerTime}
	for i, invalid := range []*searchpb.Hits{
		nil, {}, {IndexedThrough: -1}, {IndexedThrough: 3, HasMore: true},
		{IndexedThrough: 3, Hits: []*searchpb.Hit{nil}},
		{IndexedThrough: 1, Hits: []*searchpb.Hit{hit}},
		{IndexedThrough: 3, Hits: []*searchpb.Hit{hit, hit}},
		{IndexedThrough: 3, Hits: []*searchpb.Hit{hit}}, // case mismatch in authoritative body
		{IndexedThrough: 3, Hits: []*searchpb.Hit{{Id: "m-unknown", Version: 2, Seq: 2, CreatedAt: other.ServerTime}}},
		{IndexedThrough: 3, Hits: []*searchpb.Hit{{Id: other.MessageId, Version: 2, Seq: 2, CreatedAt: r.ToTime + 1}}},
	} {
		idx.find = func(_ context.Context, q *searchpb.Query) (*searchpb.Hits, error) {
			if q.ThroughSeq != 3 || q.ConversationId != r.ConversationId || q.Query != r.Query || q.FromTime != r.FromTime || q.ToTime != r.ToTime {
				t.Fatalf("query changed %v", q)
			}
			return invalid, nil
		}
		if got, err := svc.SearchHistory(ctx, r); err != nil || !proto.Equal(got, expected) {
			t.Fatalf("case %d: %v %v", i, got, err)
		}
	}
	idx.find = func(child context.Context, q *searchpb.Query) (*searchpb.Hits, error) {
		a.send(scope, "查找A")
		<-child.Done()
		return nil, child.Err()
	}
	if got, err := svc.SearchHistory(ctx, r); err != nil || !proto.Equal(got, expected) {
		t.Fatalf("lost boundary on timeout: %v %v", got, err)
	}
	request := &searchpb.IndexRead{ConversationId: r.ConversationId, ThroughSeq: 3}
	if page, err := f.app.RPC.Store.ReadMessageIndex(ctx, request); page != nil || p.Code(err) != "FORBIDDEN" {
		t.Fatalf("viewer authorized as indexer: %v %v", page, err)
	}
	if page, err := f.app.RPC.Store.ReadMessageIndex(p.WithIndexReader(ctx, token), request); err != nil || page.ThroughSeq != 3 || len(page.Documents) != 3 {
		t.Fatalf("service credential did not round trip: %v %v", page, err)
	}
	b.expect("INVALID_ARGUMENT", "ReadMessageIndex", scope)
	b.expect("INVALID_ARGUMENT", "FindMessages", scope)
}
