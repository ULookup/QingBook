package messagestore

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	p "qingbook/internal/platform"
	"qingbook/internal/platform/media"
	storepb "qingbook/internal/services/message-store/proto"
	messagepb "qingbook/internal/services/message/proto"
	searchpb "qingbook/internal/services/search/proto"
)

func indexReader(t *testing.T, s *Service) context.Context {
	t.Helper()
	s.IndexToken = p.Random(32)
	md, _ := metadata.FromOutgoingContext(p.WithIndexReader(t.Context(), s.IndexToken))
	return p.FromIncoming(metadata.NewIncomingContext(t.Context(), md))
}

func TestMessageIndexScopeAndShardCursor(t *testing.T) {
	s := shardedStore(t, shardPrimaries(t, 2), 2)
	reader := indexReader(t, s)
	user := p.WithIdentity(t.Context(), p.Identity{UID: "sender"})
	cids := sampleConversations(t, s.Shards)
	for _, req := range []*searchpb.IndexRead{
		{}, {ConversationId: cids[0]}, {ConversationId: cids[0], Ids: []string{"m-1"}},
	} {
		if page, err := s.ReadMessageIndex(user, req); page != nil || err != p.Forbidden {
			t.Fatalf("ordinary session reached index reader: %v %v", page, err)
		}
	}
	for _, req := range []*searchpb.IndexRead{
		nil, {Ids: []string{"m-1"}}, {AfterSeq: 1}, {Limit: -1}, {Cursor: "oops"},
		{Cursor: "-1:"}, {Cursor: "4:"}, {Cursor: "0: "}, {ConversationId: "/"},
		{ConversationId: cids[0], Cursor: "1:"}, {ConversationId: cids[0], AfterSeq: 1},
		{ConversationId: cids[0], Ids: []string{" "}}, {ConversationId: cids[0], Ids: make([]string, 101)},
		{ConversationId: cids[0], Ids: []string{"m-1"}, ThroughSeq: 1},
	} {
		if page, err := s.ReadMessageIndex(reader, req); page != nil || err != p.Invalid {
			t.Fatalf("invalid combination %v yielded %v %v", req, page, err)
		}
	}

	// Cover an empty table, several tables on different primaries and a
	// continuation within a table, including a CID containing the delimiter.
	ids := append(cids[1:], "g-1:2", "g-2:3", "g-3:4", "g-4:5")
	pending := make(map[string]bool)
	for _, cid := range ids {
		if s.Route(cid) == s.Route(cids[0]) {
			continue
		}
		_, err := s.Append(user, &messagepb.Send{ConversationId: cid, ClientMsgId: "test", Text: "private"})
		if err != nil {
			t.Fatal(err)
		}
		pending[cid] = true
	}
	var cursor string
	for i := 0; ; i++ {
		if i > len(ids)+4 {
			t.Fatal("head cursor did not terminate")
		}
		page, err := s.ReadMessageIndex(reader, &searchpb.IndexRead{Limit: 1, Cursor: cursor})
		if err != nil || len(page.Documents) > 1 {
			t.Fatalf("scan: %v %v", page, err)
		}
		for _, doc := range page.Documents {
			if !pending[doc.ConversationId] || !proto.Equal(doc, &searchpb.Document{ConversationId: doc.ConversationId, Seq: 1}) {
				t.Fatalf("unexpected head %v", doc)
			}
			delete(pending, doc.ConversationId)
		}
		cursor = page.Next
		if cursor == "" {
			break
		}
	}
	if len(pending) > 0 {
		t.Fatalf("missed conversations %v", pending)
	}
}

func TestMessageIndexAfterArchiveAndRecall(t *testing.T) {
	s := shardedStore(t, shardPrimaries(t, 2), 2)
	reader := indexReader(t, s)
	user := p.WithIdentity(t.Context(), p.Identity{UID: "sender"})
	cid := sampleConversations(t, s.Shards)[3]
	first := exerciseTimeline(t, s, user, cid)
	if ok, err := s.ArchiveOnce(user, p.Now(), 10, true); !ok || err != nil {
		t.Fatal("archive", ok, err)
	}
	read := func(req *searchpb.IndexRead) *searchpb.IndexBatch {
		t.Helper()
		req.ConversationId = cid
		page, err := s.ReadMessageIndex(reader, req)
		if err != nil {
			t.Fatal(err)
		}
		return page
	}
	a := read(&searchpb.IndexRead{Limit: 1, ThroughSeq: 99})
	if a.ThroughSeq != 1 || len(a.Documents) != 1 || !proto.Equal(a.Documents[0], &searchpb.Document{
		Id: first.MessageId, ConversationId: cid, Seq: 1, CreatedAt: first.ServerTime, Version: 3, Active: true, Text: "first",
	}) {
		t.Fatalf("first archived page: %v", a)
	}
	b := read(&searchpb.IndexRead{Limit: 1, AfterSeq: a.ThroughSeq, ThroughSeq: 99})
	if b.ThroughSeq != 3 || len(b.Documents) != 1 || b.Documents[0].Text != "second" || b.Documents[0].Seq != 2 {
		t.Fatalf("reaction gap or head cap: %v", b)
	}
	if page := read(&searchpb.IndexRead{AfterSeq: 2, ThroughSeq: 3}); page.ThroughSeq != 3 || len(page.Documents) != 0 {
		t.Fatalf("reaction-only page: %v", page)
	}
	if page := read(&searchpb.IndexRead{ThroughSeq: 1}); !proto.Equal(a, page) {
		t.Fatalf("fixed through seq ignored: %v", page)
	}
	recall := &storepb.MutationRequest{Recall: true, Mutation: &messagepb.Mutation{ConversationId: cid, MessageId: first.MessageId, OperationId: "recall"}}
	for range 2 {
		if _, err := s.ApplyMutation(user, recall); err != nil {
			t.Fatal(err)
		}
	}
	var rows []p.Outbox
	if err := s.Route(cid).DB.Find(&rows).Error; err != nil || len(rows) != 5 {
		t.Fatalf("outbox count %d, error %v", len(rows), err)
	}
	changes := map[int64]string{1: "message", 2: "message", 3: "reaction", 4: "recall"}
	for _, row := range rows {
		var e p.Event
		if err := json.Unmarshal(row.Payload, &e); err != nil || bytes.Contains(row.Payload, []byte("first")) || bytes.Contains(row.Payload, []byte("second")) {
			t.Fatal("unexpected event payload", err)
		}
		if e.Kind == "send.failed" {
			continue
		}
		mid := first.MessageId
		if e.Seq == 2 {
			mid = b.Documents[0].Id
		}
		if e.Kind != "conversation.changed" || e.Change != changes[e.Seq] || e.Reference != mid || e.CID != cid {
			t.Fatalf("bad reference %v", e)
		}
		delete(changes, e.Seq)
	}
	if len(changes) != 0 {
		t.Fatalf("missing events %v", changes)
	}

	s.Objects = media.Local(t.TempDir()) // archived object unavailable
	tombstone := &searchpb.Document{Id: first.MessageId, ConversationId: cid, Seq: 1, CreatedAt: first.ServerTime, Version: 4}
	for _, request := range []*searchpb.IndexRead{{Ids: []string{first.MessageId}}, {Limit: 1}} {
		page := read(request)
		if len(page.Documents) != 1 || !proto.Equal(page.Documents[0], tombstone) {
			t.Fatalf("stale content after recall: %v", page)
		}
	}
	if page, err := s.ReadMessageIndex(reader, &searchpb.IndexRead{ConversationId: cid}); err != p.ArchiveUnavailable || page != nil {
		t.Fatalf("checkpointed incomplete archive: %v %v", page, err)
	}
}
