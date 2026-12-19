package messagestore

import (
	"fmt"
	"maps"
	"testing"

	"google.golang.org/protobuf/proto"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	messagestorepb "qingbook/internal/services/message-store/proto"
	messagepb "qingbook/internal/services/message/proto"
)

func TestReactionTotalsAndViewerVersion(t *testing.T) {
	s := testStore(t)
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "viewer"})
	rows := []Reaction{
		{MID: "m1", UID: "viewer", Emoji: "👍", Version: 2},
		{MID: "m1", UID: "alice", Emoji: "👍", Version: 11},
		{MID: "m1", UID: "bob", Emoji: "👍", Version: 4},
		{MID: "m1", UID: "carol", Emoji: "😂", Version: 1},
		{MID: "m2", UID: "viewer", Version: 3},
		{MID: "m2", UID: "alice", Version: 5},
		{MID: "m2", UID: "bob", Emoji: "😂", Version: 6},
		{MID: "m3", UID: "viewer", Emoji: "👍", Version: 1},
	}
	if err := s.DB.Create(&rows).Error; err != nil {
		t.Fatal(err)
	}
	items := map[string]*messagepb.Item{"m1": {}, "m2": {}, "m3": {Recalled: true}}
	if err := fillReactions(ctx, s.DB.WithContext(ctx), items); err != nil {
		t.Fatal(err)
	}
	if m := items["m1"]; m.MyReaction != "👍" || m.ReactionVersion != 2 || !maps.Equal(m.Reactions, map[string]int32{"👍": 3, "😂": 1}) {
		t.Fatalf("shared reaction: %v", m)
	}
	if m := items["m2"]; m.MyReaction != "" || m.ReactionVersion != 3 || !maps.Equal(m.Reactions, map[string]int32{"😂": 1}) {
		t.Fatalf("cleared reaction: %v", m)
	}
	if m := items["m3"]; len(m.Reactions) != 0 || m.ReactionVersion != 0 || m.MyReaction != "" {
		t.Fatalf("recalled message: %v", m)
	}
}

func TestUnreadAcrossSparseReadIntervals(t *testing.T) {
	s := testStore(t)
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "viewer"})
	body, err := proto.Marshal(&messagepb.Item{Text: "visible"})
	if err != nil {
		t.Fatal(err)
	}
	var rows []Message
	for seq := int64(1); seq <= 405; seq++ {
		id := fmt.Sprintf("m%d", seq)
		row := Message{CID: "chat", Seq: seq, MID: id, Sender: "other", ClientID: id, Body: body}
		switch seq {
		case 3:
			row.Sender = "viewer"
		case 5:
			row.Recalled = true
		case 7:
			row.CID = "other"
		}
		rows = append(rows, row)
	}
	if err := s.DB.CreateInBatches(&rows, 64).Error; err != nil {
		t.Fatal(err)
	}
	// The old 200-gap threshold must not change the count. Both sides
	// must preserve the same visibility and upper bound.
	for _, through := range []int64{401, 403} {
		query := &messagestorepb.SummaryQuery{
			ConversationId: "chat", AfterSeq: 1, ThroughSeq: through,
			HiddenSeq: []int64{9, through},
		}
		for seq := int64(2); seq < through; seq += 2 {
			query.Viewed = append(query.Viewed, &commonpb.Span{Start: seq, End: seq})
		}
		got, err := s.summarizeOne(ctx, query)
		if err != nil {
			t.Fatal(err)
		}
		if want := through/2 - 5; got.Unread != want || got.Last.GetSeq() != through-1 {
			t.Fatalf("through %d: got %v, want %d unread and preview at %d", through, got, want, through-1)
		}
	}
}
