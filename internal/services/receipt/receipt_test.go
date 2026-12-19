package receipt

import (
	"slices"
	"testing"

	messagepb "qingbook/internal/services/message/proto"
	receiptpb "qingbook/internal/services/receipt/proto"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
)

func TestMergeReadRangesWithinMembership(t *testing.T) {
	ctx := t.Context()
	db, err := p.Open(ctx, "receipt", "", t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Migrate(ctx, Models); err != nil {
		t.Fatal(err)
	}

	head := ReadHead{CID: "chat", UID: "reader", Epoch: 2}
	apply := func(h ReadHead, start, end int64, want bool) {
		t.Helper()
		var prev ReadHead
		if err := db.Where(p.Fields{"cid": h.CID, "uid": h.UID, "epoch": h.Epoch}).Limit(1).Find(&prev).Error; err != nil {
			t.Fatal(err)
		}
		call := &viewCall{ctx: p.WithIdentity(ctx, p.Identity{UID: h.UID}), req: &messagepb.Targets{ConversationId: h.CID, MembershipEpoch: h.Epoch}, result: &receiptpb.Viewed{Ranges: []*commonpb.Span{{Start: start, End: end}}}}
		err := (&Service{DB: db}).persist(ctx, []*viewCall{call})
		changed := call.result.Version > prev.Version
		if err != nil || changed != want {
			t.Fatalf("merge %v [%d,%d]: changed %t, want %t, error %v", h, start, end, changed, want, err)
		}
	}
	previous := head
	previous.Epoch--
	apply(previous, 1, 20, true)
	apply(head, 6, 7, true)
	apply(head, 2, 3, true)
	apply(head, 4, 5, true)
	apply(head, 3, 6, false)
	apply(head, 10, 12, true)
	apply(head, 1, 2, true)
	apply(head, 7, 8, true)

	// A gap at 9 must survive even if it was read in the previous membership.
	var rows []ReadRange
	if err := db.Order(p.Asc("epoch")).Order(p.Asc("start_seq")).Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	want := []ReadRange{
		{CID: "chat", UID: "reader", Epoch: 1, StartSeq: 1, EndSeq: 20},
		{CID: "chat", UID: "reader", Epoch: 2, StartSeq: 1, EndSeq: 8},
		{CID: "chat", UID: "reader", Epoch: 2, StartSeq: 10, EndSeq: 12},
	}
	if !slices.Equal(rows, want) {
		t.Fatalf("read ranges %v, want %v", rows, want)
	}
	apply(head, 8, 10, true)
	apply(head, 1, 12, false)
}
