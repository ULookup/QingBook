package messagestore

import (
	"bytes"
	"image"
	"image/png"
	"testing"
	"time"

	p "qingbook/internal/platform"
	"qingbook/internal/platform/media"
	commonpb "qingbook/internal/rpc/proto"
	pb "qingbook/internal/services/message/proto"
)

func TestLegacyMediaLayoutUpgrade(t *testing.T) {
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "u1"})
	primaries := shardPrimaries(t, 2)
	s := shardedStore(t, primaries, 2)
	cid := "g-abc"
	first := exerciseTimeline(t, s, ctx, cid)
	for _, sh := range s.Shards.All() {
		for _, table := range []string{"chat_uploads", "chat_parts", "thread_replies"} {
			if err := sh.DB.Migrator().DropTable(sh.Name(table)); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, db := range primaries {
		if err := db.Model(&ShardLayout{}).Where(p.Fields{"id": 1}).Update("route", legacyRoute).Error; err != nil {
			t.Fatal(err)
		}
	}
	if _, err := OpenShards(ctx, primaries, 2, false); err == nil {
		t.Fatal("unmigrated store accepted")
	}
	if _, err := OpenShards(ctx, primaries, 2, true); err != nil {
		t.Fatal(err)
	}
	router, err := OpenShards(ctx, primaries, 2, false)
	if err != nil {
		t.Fatal(err)
	}
	s.Shards = router
	got, err := s.LookupCommit(ctx, &pb.Lookup{ConversationId: cid, ClientMsgId: "original"})
	if err != nil || got.MessageId != first.MessageId {
		t.Fatal("lost receipt", got, err)
	}
	sh := s.Route(cid)
	if err := sh.DB.Migrator().DropTable(sh.Name("chat_parts")); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenShards(ctx, primaries, 2, true); err == nil {
		t.Fatal("reconstructed a missing live parts table")
	}
}

func TestOfflineReshardMedia(t *testing.T) {
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "u1"})
	from, to := shardPrimaries(t, 2), shardPrimaries(t, 1)
	src := shardedStore(t, from, 2)
	var b bytes.Buffer
	if err := png.Encode(&b, image.NewRGBA(image.Rect(0, 0, 72, 39))); err != nil {
		t.Fatal(err)
	}
	roots := map[string]string{}
	ids := sampleConversations(t, src.Shards)
	for _, cid := range ids {
		img, err := src.StoreUploadChatImage(ctx, &pb.ImageUpload{ConversationId: cid, ClientMsgId: "photo", MembershipEpoch: 3, Image: &commonpb.Avatar{ContentType: "image/png", Data: b.Bytes()}})
		if err != nil {
			t.Fatal(err)
		}
		root, err := src.Append(ctx, &pb.Send{Type: "image", Text: "[图片]", ConversationId: cid, ClientMsgId: "photo", UploadId: img.UploadId, MembershipEpoch: 3})
		if err != nil {
			t.Fatal(err)
		}
		roots[cid] = root.MessageId
		if _, err := src.Append(ctx, &pb.Send{Type: "text", Text: "quote", ConversationId: cid, ClientMsgId: "followup", ThreadRootId: root.MessageId, ReplyTo: root.MessageId, MembershipEpoch: 3}); err != nil {
			t.Fatal(err)
		}
		file, err := src.StoreBeginChatFile(ctx, &pb.FileStart{ConversationId: cid, ClientMsgId: "pending", Name: "pending.pdf", Size: 10, Digest: p.Hash([]byte("0123456789")), MembershipEpoch: 3})
		if err != nil || file.State != "uploading" {
			t.Fatal("pending", err)
		}
	}
	if ok, err := src.ArchiveOnce(ctx, p.Now(), 10, true); err != nil || !ok {
		t.Fatal("archive", err)
	}
	publishFixture(t, from)
	n := int64(len(ids))
	report, err := Reshard(ctx, from, 2, to, 1)
	if err != nil || report.Uploads != 2*n || report.Parts != 2*n || report.Replies != n {
		t.Fatal("migration", report, err)
	}
	router, err := OpenShards(ctx, to, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	dst := &Service{Shards: router, Objects: src.Objects}
	for cid, mid := range roots {
		img, err := dst.StoreGetChatImage(ctx, &pb.ChatImageQuery{ConversationId: cid, MessageId: mid, Variant: "full"})
		if err != nil || len(img.Data) == 0 {
			t.Fatal("missing image", err)
		}
		th, err := dst.StoreListThread(ctx, &pb.ThreadQuery{ConversationId: cid, AnchorMessageId: mid})
		if err != nil || th.Root.Width != 72 || len(th.Replies) != 1 || th.Replies[0].Text != "quote" || th.Replies[0].ThreadRootId != mid {
			t.Fatal("thread", th, err)
		}
	}
}

func TestPartCleanupTombstones(t *testing.T) {
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "u1"})
	s := shardedStore(t, shardPrimaries(t, 1), 1)
	cid := "g-lesson"
	sh := s.Route(cid)
	raw := []byte("identical private data")
	q := &pb.FileStart{ConversationId: cid, Name: "test.pdf", Size: int64(len(raw)), Digest: p.Hash(raw), ClientMsgId: "old", MembershipEpoch: 3}
	upload := func(client string) *pb.FileUpload {
		q.ClientMsgId = client
		x, err := s.StoreBeginChatFile(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		chunk := &pb.FileChunk{ConversationId: cid, MembershipEpoch: 3, UploadId: x.UploadId, Data: raw, Digest: q.Digest}
		if _, err := s.StorePutChatFilePart(ctx, chunk); err != nil {
			t.Fatal(err)
		}
		return &pb.FileUpload{ConversationId: cid, MembershipEpoch: 3, UploadId: x.UploadId}
	}
	old, keep, cancelled := upload("old"), upload("keep"), upload("cancelled")
	if _, err := s.StoreCancelChatFile(ctx, cancelled); err != nil {
		t.Fatal(err)
	}
	expiredAt := p.Now() - time.Minute.Milliseconds()
	if err := sh.On(sh.DB.WithContext(ctx), ChatUpload{}).Where(p.Fields{"upload_id": []string{old.UploadId, cancelled.UploadId}}).Update("expires_at", expiredAt).Error; err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := s.CleanupUploads(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for u, state := range map[*pb.FileUpload]string{old: "expired", keep: "uploading", cancelled: "cancelled"} {
		x, err := s.StoreGetChatFileStatus(ctx, u)
		if err != nil || x.State != state {
			t.Fatal("state", x, err)
		}
		data, err := media.GetPart(ctx, s.Objects, u.UploadId, 0, p.Hash(media.WrapPart(u.UploadId, 0, raw)))
		if u == keep {
			if err != nil || !bytes.Equal(raw, data) {
				t.Fatal("deleted unrelated data", err)
			}
		} else if err == nil {
			t.Fatal("stale private object retained")
		}
	}
	x, err := s.StoreBeginChatFile(ctx, q)
	if err != nil || x.UploadId != cancelled.UploadId || x.State != "cancelled" {
		t.Fatal("lost tombstone", x, err)
	}
	q.Name = "other.pdf"
	if _, err := s.StoreBeginChatFile(ctx, q); err != p.Duplicate {
		t.Fatal("idempotency mismatch", err)
	}
}
