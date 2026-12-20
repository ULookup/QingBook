package tests

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"image"
	"image/jpeg"
	"image/png"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
)

func chatPNG(t *testing.T, w, h int) obj {
	t.Helper()
	var b bytes.Buffer
	if err := png.Encode(&b, image.NewRGBA(image.Rect(0, 0, w, h))); err != nil {
		t.Fatal(err)
	}
	return obj{"data": b.Bytes(), "content_type": "image/png"}
}

func TestQB07ImageScopeReplayAndRecall(t *testing.T) {
	f := start(t, false)
	a, b := f.register(), f.register()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	pc := a.desktop()
	in := with(sa, obj{"image": chatPNG(t, 640, 320), "client_msg_id": "pic-1"})
	a.expect("INVALID_ARGUMENT", "UploadChatImage", with(in, obj{"image": chatPNG(t, 2050, 8)}))
	a.expect("INVALID_ARGUMENT", "UploadChatImage", with(in, obj{"image": obj{"data": []byte("not an image"), "content_type": "image/jpeg"}}))
	first := a.do("UploadChatImage", in)
	check(t, first["state"], "ready")
	check(t, pc.do("UploadChatImage", in)["upload_id"], first["upload_id"])
	check(t, len(items(b.do("GetHistory", sb), "messages")), 0)
	a.expect("IDEMPOTENCY_CONFLICT", "UploadChatImage", with(in, obj{"image": chatPNG(t, 19, 21)}))
	msg := obj{"type": "image", "upload_id": first["upload_id"], "client_msg_id": "pic-1"}
	b.expect("NOT_FOUND", "SendMessage", with(sb, msg))
	a.expect("INVALID_ARGUMENT", "SendMessage", with(sa, with(msg, obj{"text": "changed"})))
	a.expect("INVALID_ARGUMENT", "SendMessage", with(sa, with(msg, obj{"type": "text", "text": "hi"})))
	a.expect("IDEMPOTENCY_CONFLICT", "SendMessage", with(sa, with(msg, obj{"client_msg_id": "pic-2"})))
	results := race(func() answer { return a.request("SendMessage", with(sa, msg)) }, func() answer { return pc.request("SendMessage", with(sa, msg)) })
	mid := requireOK(t, results[0])["message_id"]
	check(t, requireOK(t, results[1])["message_id"], mid)
	check(t, a.do("GetSendResult", obj{"conversation_id": g.id, "client_msg_id": "pic-1"})["message_id"], mid)
	it := one(t, b.do("GetHistory", sb), "messages")
	check(t, it["message_id"], mid)
	check(t, it["type"], "image")
	check(t, it["width"], 640)
	check(t, it["height"], 320)
	check(t, it["upload_id"], nil)
	check(t, b.overview(g.id)["unread"], 1)
	if f.app != nil {
		ok, err := f.app.Store.ArchiveOnce(t.Context(), p.Now(), 10, false)
		if err != nil || !ok {
			t.Fatal("archive", err)
		}
		check(t, one(t, b.do("GetHistory", sb), "messages")["width"], 640)
	}
	for variant, width := range map[string]int{"full": 640, "thumb": 256} {
		r := b.do("GetChatImage", with(sb, obj{"message_id": mid, "variant": variant}))
		check(t, r["content_type"], "image/jpeg")
		bytesJPEG, err := base64.StdEncoding.DecodeString(r["data"].(string))
		if err != nil {
			t.Fatal(err)
		}
		cfg, err := jpeg.DecodeConfig(bytes.NewReader(bytesJPEG))
		if err != nil || cfg.Width != width || cfg.Height != width/2 {
			t.Fatal("size", cfg, err)
		}
	}
	target := obj{"message_id": mid, "variant": "full"}
	saved := with(sb, target)
	g.act(b, "leave", b)
	b.expect("NOT_MEMBER", "GetChatImage", saved)
	sb = g.join(b)
	b.expect("EPOCH_STALE", "GetChatImage", saved)
	b.do("GetChatImage", with(sb, target))
	b.do("DeleteForMe", operation(with(sb, obj{"message_id": mid})))
	b.desktop().expect("NOT_FOUND", "GetChatImage", with(sb, target))
	a.do("GetChatImage", with(sa, target))
	a.do("Recall", operation(with(sa, obj{"message_id": mid})))
	a.expect("NOT_FOUND", "GetChatImage", with(sa, target))
	check(t, one(t, a.do("GetHistory", sa), "messages")["width"], 0)
	check(t, a.do("SendMessage", with(sa, msg))["message_id"], mid)
}

func TestQB07SendAuthorization(t *testing.T) {
	f := start(t, false)
	a, b := f.register(), f.register()
	greeting := a.do("SendGreeting", operation(obj{"user_id": b.uid, "text": "你好"}))
	img := obj{"image": chatPNG(t, 12, 20), "client_msg_id": "pic-1"}
	a.expect("GREETING_PENDING", "UploadChatImage", with(img, obj{"conversation_id": greeting["conversation_id"]}))
	g := a.create()
	sb := g.join(b)
	id := b.do("UploadChatImage", with(sb, img))["upload_id"]
	g.act(a, "mute", b)
	b.expect("MUTED", "SendMessage", with(sb, obj{"type": "image", "client_msg_id": "pic-1", "upload_id": id}))
	g.act(a, "unmute", b)
	b.do("SendMessage", with(sb, obj{"type": "image", "client_msg_id": "pic-1", "upload_id": id}))
	direct := a.connect(b)
	up := a.do("UploadChatImage", with(img, direct))
	m := a.do("SendMessage", with(direct, obj{"type": "image", "upload_id": up["upload_id"], "client_msg_id": "pic-1"}))
	b.do("GetChatImage", with(direct, obj{"message_id": m["message_id"], "variant": "thumb"}))
}

func lecturePDF(extra string, pad int) []byte {
	var b bytes.Buffer
	b.WriteString("%PDF-1.4\n%")
	b.WriteString(strings.Repeat("a", pad))
	b.WriteString("\n")
	var offsets []int
	for i, o := range []string{"<< /Type /Catalog /Pages 2 0 R " + extra + " >>", "<< /Type /Pages /Count 1 /Kids [3 0 R] >>", "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 100 100] >>"} {
		offsets = append(offsets, b.Len())
		fmt.Fprintf(&b, "%d 0 obj\n%s\nendobj\n", i+1, o)
	}
	n := b.Len()
	b.WriteString("xref\n0 4\n0000000000 65535 f \n")
	for _, offset := range offsets {
		fmt.Fprintf(&b, "%010d 00000 n \n", offset)
	}
	fmt.Fprintf(&b, "trailer\n<< /Root 1 0 R /Size 4 >>\nstartxref\n%d\n%%%%EOF\n", n)
	return b.Bytes()
}

func startLecture(scope obj, key string, doc []byte) obj {
	return with(scope, obj{"client_msg_id": key, "name": "lecture.pdf", "size": len(doc), "digest": p.Hash(doc)})
}

func fileChunk(upload obj, i int, chunk []byte) obj {
	return with(upload, obj{"index": i, "data": chunk, "digest": p.Hash(chunk)})
}

// Exercise the real clamd client with a local INSTREAM protocol peer. It
// rejects unexpected bytes, broken framing, and multiple scans after success.
func mockClamd(t *testing.T, expected []byte, hold <-chan struct{}, replies ...string) (func(*app.Config), *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	configure := func(c *app.Config) {
		dir, err := os.MkdirTemp("", "qbscan-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := os.RemoveAll(dir); err != nil {
				t.Error(err)
			}
		})
		c.ClamdSocket = filepath.Join(dir, "clamd.sock")
		ln, err := net.Listen("unix", c.ClamdSocket)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		t.Cleanup(func() {
			if err := ln.Close(); err != nil {
				t.Error(err)
			}
			<-done
		})
		receive := func(conn net.Conn) {
			defer func() { _ = conn.Close() }()
			if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Error(err)
				return
			}
			i := int(calls.Add(1)) - 1
			if i >= len(replies) {
				t.Errorf("unexpected scan %d", i)
				return
			}
			var header [10]byte
			if _, err := io.ReadFull(conn, header[:]); err != nil || string(header[:]) != "zINSTREAM\x00" {
				t.Error("invalid INSTREAM command")
				return
			}
			var doc bytes.Buffer
			for {
				var n uint32
				if err := binary.Read(conn, binary.BigEndian, &n); err != nil || n > 64<<10 {
					t.Error("invalid INSTREAM length")
					return
				}
				if n == 0 {
					break
				}
				if _, err := io.CopyN(&doc, conn, int64(n)); err != nil {
					t.Error(err)
					return
				}
			}
			if !bytes.Equal(doc.Bytes(), expected) {
				t.Error("unexpected scanner payload")
				return
			}
			if hold != nil {
				select {
				case <-hold:
				case <-time.After(3 * time.Second):
					t.Error("scanner remained blocked")
					return
				}
			}
			if _, err := io.WriteString(conn, replies[i]+"\x00"); err != nil {
				t.Error(err)
			}
		}
		go func() {
			defer close(done)
			for {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				receive(conn)
			}
		}()
	}
	return configure, &calls
}

func TestQB13FilePartsIsolationAndRecovery(t *testing.T) {
	doc := lecturePDF("", 512<<10)
	configure, calls := mockClamd(t, doc, nil, "stream: ERROR", "stream: OK")
	f := start(t, false, configure)
	a, b := f.register(), f.register()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	other := a.create()
	sc := other.scope(a)
	begin := startLecture(sa, "pdf-1", doc)
	a.expect("INVALID_ARGUMENT", "BeginChatFile", with(begin, obj{"name": "../unsafe.pdf"}))
	a.expect("INVALID_ARGUMENT", "BeginChatFile", with(begin, obj{"size": 9 << 20}))
	u := a.do("BeginChatFile", begin)
	id := obj{"upload_id": u["upload_id"]}
	upload := with(sa, id)
	check(t, len(items(u, "missing_parts")), 2)
	check(t, a.do("BeginChatFile", begin)["upload_id"], u["upload_id"])
	a.expect("NOT_FOUND", "GetChatFileStatus", with(sc, id))
	b.expect("NOT_FOUND", "GetChatFileStatus", with(sb, id))
	n := int(u["chunk_size"].(float64))
	chunk := fileChunk(upload, 1, doc[n:])
	for range 2 {
		check(t, a.do("PutChatFilePart", chunk)["missing_parts"], []any{0})
	}
	a.expect("IDEMPOTENCY_CONFLICT", "PutChatFilePart", fileChunk(upload, 1, bytes.Repeat([]byte("x"), len(doc)-n)))
	a.expect("VERSION_CONFLICT", "FinishChatFile", upload)
	a.do("PutChatFilePart", fileChunk(upload, 0, doc[:n]))
	send := with(upload, obj{"type": "pdf", "client_msg_id": "pdf-1"})
	check(t, a.do("FinishChatFile", upload)["state"], "scanning")
	check(t, a.do("GetChatFileStatus", upload)["state"], "scanning")
	a.expect("VERSION_CONFLICT", "SendMessage", send)
	check(t, len(items(b.do("ListGroupFiles", sb), "files")), 0)
	for range 2 {
		check(t, a.do("FinishChatFile", upload)["state"], "ready")
	}
	check(t, calls.Load(), 2)
	mid := a.do("SendMessage", send)["message_id"]
	check(t, a.do("SendMessage", send)["message_id"], mid)
	check(t, a.do("GetChatFileStatus", upload)["state"], "bound")
	f1 := one(t, b.do("ListGroupFiles", sb), "files")
	check(t, f1["message_id"], mid)
	check(t, f1["digest"], p.Hash(doc))
	check(t, f1["name"], "lecture.pdf")
	check(t, one(t, b.do("GetHistory", sb), "messages")["file_name"], "lecture.pdf")
	var output []byte
	for i := range 2 {
		res := b.do("ReadChatFilePart", with(sb, obj{"message_id": mid, "index": i}))
		data, err := base64.StdEncoding.DecodeString(res["data"].(string))
		if err != nil {
			t.Fatal(err)
		}
		check(t, p.Hash(data), res["digest"])
		check(t, res["has_more"], i == 0)
		output = append(output, data...)
	}
	if !bytes.Equal(output, doc) {
		t.Fatal("reconstructed file differs")
	}
	g.act(b, "leave", b)
	b.expect("NOT_MEMBER", "ReadChatFilePart", with(sb, obj{"message_id": mid, "index": 1}))
	sb = g.join(b)
	b.do("DeleteForMe", operation(with(sb, obj{"message_id": mid})))
	check(t, len(items(b.do("ListGroupFiles", sb), "files")), 0)
	b.expect("NOT_FOUND", "ReadChatFilePart", with(sb, obj{"message_id": mid}))
	check(t, len(items(a.do("ListGroupFiles", sa), "files")), 1)
	a.do("Recall", operation(with(sa, obj{"message_id": mid})))
	check(t, len(items(a.do("ListGroupFiles", sa), "files")), 0)
	a.expect("NOT_FOUND", "ReadChatFilePart", with(sa, obj{"message_id": mid}))
}

func TestQB13RejectUnsafeFilesAndRecoverSpace(t *testing.T) {
	doc := lecturePDF("", 0)
	configure, calls := mockClamd(t, doc, nil, "stream: Test FOUND")
	f := start(t, false, configure)
	a := f.register()
	scope := a.create().scope(a)
	for _, doc := range [][]byte{[]byte("not a PDF"), lecturePDF("/Encrypt 2 0 R", 0), lecturePDF("/JavaScript", 0), lecturePDF("/J#53", 0), lecturePDF("/EmbeddedFiles", 0), bytes.Replace(doc, []byte("1 0 obj"), []byte("8 0 obj"), 1), doc} {
		key := p.ID("pdf")
		upload := with(scope, obj{"upload_id": a.do("BeginChatFile", startLecture(scope, key, doc))["upload_id"]})
		a.do("PutChatFilePart", fileChunk(upload, 0, doc))
		check(t, a.do("FinishChatFile", upload)["state"], "rejected")
		a.expect("VERSION_CONFLICT", "SendMessage", with(upload, obj{"client_msg_id": key, "type": "pdf"}))
	}
	check(t, calls.Load(), 1)
	upload := with(scope, obj{"upload_id": a.do("BeginChatFile", startLecture(scope, "cancel", doc))["upload_id"]})
	a.do("PutChatFilePart", fileChunk(upload, 0, doc))
	for range 2 {
		check(t, a.do("CancelChatFile", upload)["state"], "cancelled")
	}
	if err := f.app.Store.CleanupUploads(t.Context()); err != nil {
		t.Fatal(err)
	}
	check(t, a.do("FinishChatFile", upload)["state"], "cancelled")
}

func TestQB13CancelDuringScan(t *testing.T) {
	doc := lecturePDF("", 0)
	hold := make(chan struct{})
	configure, calls := mockClamd(t, doc, hold, "stream: OK")
	f := start(t, false, configure)
	a := f.register()
	scope := a.create().scope(a)
	cmd := startLecture(scope, "late", doc)
	u := with(scope, obj{"upload_id": a.do("BeginChatFile", cmd)["upload_id"]})
	a.do("PutChatFilePart", fileChunk(u, 0, doc))
	done := make(chan answer, 1)
	go func() { done <- a.request("FinishChatFile", u) }()
	deadline := time.Now().Add(3 * time.Second)
	for calls.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	check(t, calls.Load(), 1)
	check(t, a.do("FinishChatFile", u)["state"], "scanning")
	check(t, a.do("CancelChatFile", u)["state"], "cancelled")
	close(hold)
	check(t, requireOK(t, <-done)["state"], "cancelled")
	check(t, a.do("BeginChatFile", cmd)["state"], "cancelled")
	a.expect("VERSION_CONFLICT", "SendMessage", with(u, obj{"type": "pdf", "client_msg_id": "late"}))
	check(t, calls.Load(), 1)
}

func TestQB13ScopedCursorAndQuota(t *testing.T) {
	doc := lecturePDF("", 0)
	configure, _ := mockClamd(t, doc, nil, "stream: OK", "stream: OK")
	f := start(t, false, configure)
	a, b := f.register(), f.register()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	other := a.create().scope(a)
	for _, key := range []string{"old", "new"} {
		u := with(sa, obj{"upload_id": a.do("BeginChatFile", startLecture(sa, key, doc))["upload_id"]})
		a.do("PutChatFilePart", fileChunk(u, 0, doc))
		check(t, a.do("FinishChatFile", u)["state"], "ready")
		a.do("SendMessage", with(u, obj{"type": "pdf", "client_msg_id": key}))
	}
	if ok, err := f.app.Store.ArchiveOnce(t.Context(), p.Now(), 10, false); err != nil || !ok {
		t.Fatal("archive", err)
	}
	pg := a.do("ListGroupFiles", with(sa, obj{"limit": 1}))
	check(t, one(t, pg, "files")["seq"], 2)
	next := obj{"cursor": pg["next"]}
	check(t, one(t, a.do("ListGroupFiles", with(sa, next)), "files")["seq"], 1)
	a.expect("INVALID_ARGUMENT", "ListGroupFiles", with(other, next))
	b.expect("INVALID_ARGUMENT", "ListGroupFiles", with(sb, next))
	second := obj{"cursor": b.do("ListGroupFiles", with(sb, obj{"limit": 1}))["next"]}
	g.act(b, "leave", b)
	b.expect("NOT_MEMBER", "ListGroupFiles", with(sb, second))
	current := g.join(b)
	b.expect("EPOCH_STALE", "ListGroupFiles", with(sb, second))
	b.expect("INVALID_ARGUMENT", "ListGroupFiles", with(current, second))
	check(t, len(items(b.do("ListGroupFiles", current), "files")), 2)
	for range 7 {
		a.do("BeginChatFile", with(startLecture(sa, p.ID("large"), doc), obj{"size": 8 << 20}))
	}
	a.expect("RATE_LIMITED", "BeginChatFile", with(startLecture(sa, "limit", doc), obj{"size": 8 << 20}))
}

func TestQB14ThreadOneTimelineAndVisibility(t *testing.T) {
	f := start(t, false)
	a, b, c := f.register(), f.register(), f.register()
	g := a.create()
	sa, sb, sc := g.scope(a), g.join(b), g.join(c)
	root := a.send(sa, "报名问题")
	rootID := root["message_id"]
	unrelated := a.send(sa, "无关话题")
	post := with(sb, obj{"thread_root_id": rootID, "reply_to": rootID, "text": "答复", "client_msg_id": "reply"})
	first := b.do("SendMessage", post)
	check(t, b.do("SendMessage", post)["message_id"], first["message_id"])
	second := a.do("SendMessage", with(sa, obj{"thread_root_id": rootID, "reply_to": first["message_id"], "text": "补充", "client_msg_id": "r2"}))
	b.expect("INVALID_ARGUMENT", "SendMessage", with(post, obj{"client_msg_id": "invalid", "reply_to": unrelated["message_id"]}))
	b.expect("INVALID_ARGUMENT", "SendMessage", with(post, obj{"client_msg_id": "invalid", "thread_root_id": first["message_id"], "reply_to": first["message_id"]}))
	query := with(sc, obj{"anchor_message_id": rootID, "limit": 1})
	page := c.do("ListThread", query)
	check(t, page["can_reply"], true)
	check(t, page["root"].(obj)["message_id"], rootID)
	check(t, one(t, page, "replies")["message_id"], first["message_id"])
	other := c.do("ListThread", with(query, obj{"cursor": page["next"]}))
	check(t, one(t, other, "replies")["reply_preview"], "答复")
	check(t, one(t, other, "replies")["seq"], second["seq"])
	check(t, len(items(c.do("GetHistory", sc), "messages")), 4)
	check(t, c.overview(g.id)["unread"], 4)
	c.viewed(sc, second)
	check(t, c.overview(g.id)["unread"], 3)
	c.do("DeleteForMe", operation(with(sc, obj{"message_id": rootID})))
	anchor := obj{"anchor_message_id": second["message_id"]}
	hidden := c.do("ListThread", with(sc, anchor))
	check(t, hidden["root"], nil)
	check(t, hidden["can_reply"], false)
	check(t, items(hidden, "replies")[0].(obj)["reply_unavailable"], true)
	c.expect("NOT_FOUND", "ListThread", query)
	a.do("Recall", operation(with(sa, obj{"message_id": rootID})))
	b.expect("NOT_FOUND", "SendMessage", with(post, obj{"client_msg_id": "late"}))
	b.do("Recall", operation(with(sb, obj{"message_id": first["message_id"]})))
	after := b.do("ListThread", with(sb, anchor))
	check(t, after["root"], nil)
	check(t, after["can_reply"], false)
	check(t, items(after, "replies")[0].(obj)["text"], "")
	check(t, items(after, "replies")[1].(obj)["reply_unavailable"], true)
	check(t, items(after, "replies")[1].(obj)["text"], "补充")
}

func TestQB14ThreadSubscription(t *testing.T) {
	f := start(t, true)
	a, b, c := f.register(), f.register(), f.register()
	g := a.create()
	sa, sb, sc := g.scope(a), g.join(b), g.join(c)
	root := a.send(sa, "报名")
	id := root["message_id"]
	key := with(sb, obj{"root_mid": id})
	subscribe := operation(with(key, obj{"mode": "subscribed"}))
	pref := b.do("SetThreadPreference", subscribe)
	check(t, b.do("SetThreadPreference", subscribe)["version"], pref["version"])
	pc := b.desktop()
	check(t, pc.do("GetThreadPreference", key)["mode"], "subscribed")
	reply := with(sa, obj{"thread_root_id": id, "reply_to": id, "client_msg_id": "r1", "text": "第一条"})
	reply["mention_ids"] = []string{b.uid}
	r1 := a.do("SendMessage", reply)
	check(t, a.do("SendMessage", reply)["message_id"], r1["message_id"])
	notice := awaitNotice(t, b, "thread_reply")
	check(t, notice["message_id"], r1["message_id"])
	replyKey := with(sb, obj{"root_mid": r1["message_id"]})
	b.expect("INVALID_ARGUMENT", "GetThreadPreference", replyKey)
	b.expect("INVALID_ARGUMENT", "SetThreadPreference", operation(with(replyKey, obj{"mode": "subscribed"})))
	check(t, notice["conversation_id"], g.id)
	check(t, notice["membership_epoch"], sb["membership_epoch"])
	mute := with(key, obj{"mode": "muted"})
	b.expect("VERSION_CONFLICT", "SetThreadPreference", operation(mute))
	pc.do("SetThreadPreference", operation(with(mute, obj{"expected_version": pref["version"]})))
	check(t, b.do("GetThreadPreference", key)["mode"], "muted")
	c.do("SetThreadPreference", operation(with(sc, obj{"root_mid": id, "mode": "subscribed"})))
	delete(reply, "mention_ids")
	r2 := a.do("SendMessage", with(reply, obj{"client_msg_id": "r2", "text": "第二条"}))
	check(t, awaitNotice(t, c, "thread_reply")["message_id"], r2["message_id"])
	old := notifications(b, "thread_reply")
	check(t, len(old), 1)
	check(t, old[0]["unavailable"], true)
	check(t, old[0]["message_id"], "")
	check(t, b.overview(g.id)["unread"], 3)
	g.act(b, "leave", b)
	b.expect("NOT_MEMBER", "GetThreadPreference", key)
	sb = g.join(b)
	b.expect("EPOCH_STALE", "GetThreadPreference", key)
	check(t, b.do("GetThreadPreference", with(sb, obj{"root_mid": id}))["mode"], "default")
}
