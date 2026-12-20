package conversation

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	grouppb "qingbook/internal/services/group/proto"
	store "qingbook/internal/services/message-store"
	storepb "qingbook/internal/services/message-store/proto"
	messagepb "qingbook/internal/services/message/proto"
	"qingbook/internal/services/receipt"
	receiptpb "qingbook/internal/services/receipt/proto"
)

type pageAccess struct {
	grouppb.GroupClient
}

func (pageAccess) CheckGroupAccess(_ context.Context, r *commonpb.AccessQuery, _ ...grpc.CallOption) (*commonpb.Grant, error) {
	if r.MembershipEpoch != 1 {
		return nil, p.Stale
	}
	return &commonpb.Grant{ConversationId: r.ConversationId, MembershipEpoch: 1}, nil
}

func (pageAccess) BatchCheckGroupRead(_ context.Context, r *grouppb.ReadScopes, _ ...grpc.CallOption) (*commonpb.Grants, error) {
	for _, scope := range r.Scopes {
		if scope.MembershipEpoch != 1 {
			return nil, p.Stale
		}
	}
	return &commonpb.Grants{}, nil
}

type pageReceipts struct {
	receiptpb.ReceiptClient
	service         *receipt.Service
	truncate        bool
	beforeNext      func() error
	versions, pages int
}

func (r *pageReceipts) BatchGetReadState(ctx context.Context, req *receiptpb.ReadScopes, _ ...grpc.CallOption) (*receiptpb.ReadStates, error) {
	if req.VersionsOnly {
		r.versions++
	} else {
		r.pages++
	}
	if req.AfterStartSeq != 0 && r.beforeNext != nil {
		if err := r.beforeNext(); err != nil {
			return nil, err
		}
		r.beforeNext = nil
	}
	v, err := r.service.BatchGetReadState(ctx, req)
	if err == nil && req.AfterStartSeq != 0 && r.truncate {
		v.States[0].Ranges = nil
	}
	return v, err
}

func TestOverviewPagedReceipts(t *testing.T) {
	s, groups, _, messages, redis := overviewFixture(t)
	const uid, cid = "reader", "g-001"
	const n = 32_768
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: uid})
	db, err := p.Open(ctx, "receipt", "", t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Migrate(ctx, receipt.Models); err != nil {
		t.Fatal(err)
	}
	reader := &pageReceipts{service: &receipt.Service{DB: db, Group: pageAccess{}}}
	s.Receipt = reader
	body, err := proto.Marshal(&messagepb.Item{Text: "last"})
	if err != nil {
		t.Fatal(err)
	}
	// Only the messages near the cut and the ends are needed to detect a
	// double count, missing tail, or incorrect partial preview.
	for _, id := range []string{"g-000", cid, "g-002"} {
		groups.grants.Grants = append(groups.grants.Grants, &commonpb.Grant{ConversationId: id, MembershipEpoch: 1})
		if err := db.Create(&receipt.ReadHead{CID: id, UID: uid, Epoch: 1, Version: 1}).Error; err != nil {
			t.Fatal(err)
		}
		points, seqs := 1, []int64{1, 2}
		if id == cid {
			points = n + 2
			seqs = []int64{1, 2, 3, 4, 5, 65533, 65534, 65535, 65536, 65537, 65538, 65539, 65540, 65541}
		}
		rows := make([]receipt.ReadRange, points)
		for i := range rows {
			k := int64(2*i + 2)
			rows[i] = receipt.ReadRange{CID: id, UID: uid, Epoch: 1, StartSeq: k, EndSeq: k}
		}
		if err := db.CreateInBatches(&rows, 256).Error; err != nil {
			t.Fatal(err)
		}
		for _, seq := range seqs {
			mid := fmt.Sprintf("%s-%d", id, seq)
			if err := messages.db.DB.Create(&store.Message{CID: id, Seq: seq, MID: mid, Sender: "writer", ClientID: mid, Body: body, MsgType: "text", CreatedAt: p.Now()}).Error; err != nil {
				t.Fatal(err)
			}
		}
		if err := messages.db.DB.Create(&store.TimelineHead{CID: id, Seq: seqs[len(seqs)-1]}).Error; err != nil {
			t.Fatal(err)
		}
	}
	// Both the receipt and the hidden history exceed a single page.
	hidden := []HiddenMessage{{UID: uid, CID: cid, MID: "g-001-5", Seq: 5, Revision: 1}}
	for i := range n + 2 {
		k := int64(2*i + 2)
		hidden = append(hidden, HiddenMessage{UID: uid, CID: cid, MID: fmt.Sprintf("%s-%d", cid, k), Seq: k, Revision: k})
	}
	if err := s.DB.CreateInBatches(&hidden, 128).Error; err != nil {
		t.Fatal(err)
	}
	q := &receiptpb.ReadQuery{ConversationId: cid, MembershipEpoch: 1}
	first, err := reader.service.GetReadState(ctx, q)
	if err != nil || len(first.GetRanges()) != n || first.NextStartSeq != 2*n || first.Version != 1 || proto.Size(first) > 1<<20 {
		t.Fatal("unbounded receipt page", err)
	}
	for i, r := range first.Ranges {
		if r.Start != int64(2*i+2) || r.Start != r.End {
			t.Fatalf("gap or overlap at %d", i)
		}
	}
	q.AfterStartSeq = first.NextStartSeq
	if v, err := reader.service.GetReadState(ctx, q); err != p.Invalid || v != nil {
		t.Fatal("missing cursor version", err)
	}
	q.Version = first.Version
	second, err := reader.service.GetReadState(ctx, q)
	if err != nil || len(second.GetRanges()) != 2 || second.NextStartSeq != 0 || second.Ranges[0].Start != 65538 || second.Ranges[1].Start != 65540 {
		t.Fatal("receipt tail", err)
	}
	q.MembershipEpoch = 2
	if v, err := reader.service.GetReadState(ctx, q); err != p.Stale || v != nil {
		t.Fatal("continuation skipped authorization", err)
	}
	q.MembershipEpoch = 1
	reader.truncate = true
	if v, err := s.SyncOverview(ctx, &commonpb.Cursor{}); err != p.Unavailable || v != nil || len(redis.Keys()) != 0 {
		t.Fatal("published a truncated count", err)
	}
	reader.truncate = false
	reader.beforeNext = func() error {
		// A concurrent report reads 3, bridging the first two points.
		return db.Write(ctx, func(tx *gorm.DB) error {
			key := p.Fields{"cid": cid, "uid": uid, "epoch": 1}
			if err := tx.Where(key).Where(p.Eq("start_seq", 4)).Delete(&receipt.ReadRange{}).Error; err != nil {
				return err
			}
			if err := tx.Model(&receipt.ReadRange{}).Where(key).Where(p.Eq("start_seq", 2)).Update("end_seq", 4).Error; err != nil {
				return err
			}
			return tx.Model(&receipt.ReadHead{}).Where(key).Update("version", 2).Error
		})
	}
	verify := func() {
		t.Helper()
		page, err := s.SyncOverview(ctx, &commonpb.Cursor{})
		if err != nil || len(page.GetConversations()) != 4 {
			t.Fatal("missing conversation", err)
		}
		for _, v := range page.Conversations {
			switch v.Grant.ConversationId {
			case cid:
				if v.Unread != 6 || v.Last.GetSeq() != 65541 || v.Last.GetText() != "last" {
					t.Fatal("mixed receipt versions or wrong preview", v)
				}
			case "g-000", "g-002":
				if v.Unread != 1 || v.Last.GetSeq() != 2 {
					t.Fatal("lost conversation across page boundary", v)
				}
			}
		}
	}
	verify()
	if v, err := reader.service.GetReadState(ctx, q); err != p.Conflict || v != nil {
		t.Fatal("accepted superseded cursor", err)
	}
	pages, versions, batches := reader.pages, reader.versions, messages.batches
	verify()
	if reader.pages != pages || reader.versions != versions+1 || messages.batches != batches {
		t.Fatal("did not cache the complete result under its final version")
	}
	// AI requests must bypass the cached preview and combine IDs across
	// both receipt pages and deletion windows, newest first.
	groups.GroupClient = pageAccess{}
	unread, err := s.GetGroupUnread(ctx, &commonpb.Scope{ConversationId: cid, MembershipEpoch: 1})
	want := []string{"g-001-65541", "g-001-65539", "g-001-65537", "g-001-65535", "g-001-65533", "g-001-1"}
	if err != nil || unread.GetUnread() != 6 || !slices.Equal(unread.GetMessageIds(), want) {
		t.Fatalf("incorrect paged unread sources: %v, %v", unread, err)
	}
	s.Cache = nil
	verify()
}

type betweenWindows struct {
	*overviewStore
	after func() error
}

func (s *betweenWindows) BatchSummarize(ctx context.Context, b *storepb.SummaryQueries, opts ...grpc.CallOption) (*storepb.Summaries, error) {
	n := 0
	for _, q := range b.Queries {
		n += len(q.HiddenSeq)
	}
	if n > hiddenWindow {
		return nil, fmt.Errorf("sent %d hidden markers in one RPC", n)
	}
	v, err := s.overviewStore.BatchSummarize(ctx, b, opts...)
	if err == nil && s.after != nil {
		err = s.after()
		s.after = nil
	}
	return v, err
}

func TestOverviewPagedHidden(t *testing.T) {
	s, groups, reads, messages, redis := overviewFixture(t)
	windows := &betweenWindows{overviewStore: messages}
	s.Store = windows
	const uid, cid = "reader", "g-hidden"
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: uid})
	groups.grants.Grants = []*commonpb.Grant{{ConversationId: cid, MembershipEpoch: 1}}
	hidden := make([]HiddenMessage, hiddenWindow+1)
	for i := range hidden {
		n := int64(i + 2)
		hidden[i] = HiddenMessage{UID: uid, CID: cid, MID: fmt.Sprintf("m-%d", n), Seq: n, Revision: n}
	}
	if err := s.DB.CreateInBatches(&hidden, 128).Error; err != nil {
		t.Fatal(err)
	}
	// First test a page cut exactly between two chats, then a cut inside
	// one, with a third chat left for the next SQL page.
	if err := s.DB.Create(&[]HiddenMessage{
		{UID: uid, CID: "g-a", MID: "before", Seq: 1, Revision: 1},
		{UID: uid, CID: "g-z", MID: "after", Seq: 1, Revision: 1},
	}).Error; err != nil {
		t.Fatal(err)
	}
	desc := func(id string, v int64) *description {
		return &description{scope: &commonpb.Scope{ConversationId: id}, query: &storepb.SummaryQuery{ConversationId: id}, hiddenVersion: v}
	}
	pending := []*description{desc("g-a", 1), desc(cid, hiddenWindow+1)}
	if from, err := s.loadHidden(ctx, pending); err != nil || from != 1 || len(pending[0].query.HiddenSeq) != 0 || len(pending[1].query.HiddenSeq) != hiddenWindow || pending[1].olderHidden != 0 {
		t.Fatal("cut between conversations", from, err)
	}
	pending[1].hiddenVersion++
	pending = append(pending, desc("g-z", 1))
	if from, err := s.loadHidden(ctx, pending); err != nil || from != 1 || len(pending[0].query.HiddenSeq) != 0 || len(pending[1].query.HiddenSeq) != hiddenWindow-1 || pending[1].olderHidden != 3 || len(pending[2].query.HiddenSeq) != 1 {
		t.Fatal("cut inside a conversation", from, err)
	}
	const last = int64(hiddenWindow + 3)
	body, err := proto.Marshal(&messagepb.Item{Text: "visible"})
	if err != nil {
		t.Fatal(err)
	}
	// Rows at both sides of the cut are sufficient to detect an overlap or
	// an incorrect fallback to a hidden preview.
	for _, seq := range []int64{1, 2, 3, last - 1, last} {
		mid := fmt.Sprintf("m-%d", seq)
		if err := messages.db.DB.Create(&store.Message{CID: cid, MID: mid, Seq: seq, Sender: "writer", ClientID: mid, Body: body, CreatedAt: seq}).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := messages.db.DB.Create(&store.TimelineHead{CID: cid, Seq: last}).Error; err != nil {
		t.Fatal(err)
	}
	read := func(unread, preview int64) {
		t.Helper()
		page, err := s.SyncOverview(ctx, &commonpb.Cursor{})
		if err != nil || len(page.GetConversations()) != 2 || page.Conversations[0].Grant.GetConversationId() != cid {
			t.Fatalf("read: %v %v", err, page)
		}
		row := page.Conversations[0]
		if row.Unread != unread || row.Last.GetSeq() != preview {
			t.Fatalf("want %d unread and preview %d, got %v", unread, preview, row)
		}
	}
	read(2, last)
	read(2, last)
	if messages.batches != 2 {
		t.Fatalf("expected two cold windows then a warm cache hit, got %d batches", messages.batches)
	}
	if err := s.DB.Create(&HiddenMessage{UID: uid, CID: cid, MID: fmt.Sprintf("m-%d", last), Seq: last, Revision: last}).Error; err != nil {
		t.Fatal(err)
	}
	read(1, 1)
	read(1, 1)
	if messages.batches != 4 {
		t.Fatalf("new hidden revision did not invalidate exactly once, got %d batches", messages.batches)
	}
	// An append after the first window does not alter the older snapshot.
	writer := p.WithIdentity(t.Context(), p.Identity{UID: "writer"})
	var appended *messagepb.Commit
	redis.FlushAll()
	windows.after = func() error {
		var err error
		appended, err = messages.db.Append(writer, &messagepb.Send{ConversationId: cid, ClientMsgId: "late", Type: "text", Text: "new"})
		return err
	}
	read(1, 1)
	read(2, last+1)
	reject := func(want error) {
		t.Helper()
		redis.FlushAll()
		if v, err := s.SyncOverview(ctx, &commonpb.Cursor{}); err != want || v != nil || len(redis.Keys()) != 0 {
			t.Fatal("published a stale page", err, v)
		}
	}
	// A mutation can invalidate the preview or even a window already counted.
	windows.after = func() error {
		_, err := messages.db.ApplyMutation(writer, &storepb.MutationRequest{Mutation: &messagepb.Mutation{ConversationId: cid, MessageId: appended.MessageId, OperationId: "recall"}, Recall: true})
		return err
	}
	reject(p.Unavailable)
	read(1, last+1)
	windows.after = func() error { reads.fail = p.NotMember; return nil }
	reject(p.NotMember)
	reads.fail = nil
	windows.after = func() error {
		return s.DB.Create(&HiddenMessage{UID: uid, CID: cid, MID: "m-1", Seq: 1, Revision: last + 1}).Error
	}
	reject(p.Unavailable)
	read(0, last+1)
}
