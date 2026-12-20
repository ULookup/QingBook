package tests

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"image"
	"image/jpeg"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
	"qingbook/internal/platform/media"
	"qingbook/internal/services/conversation"
	store "qingbook/internal/services/message-store"
)

// A little-endian EXIF GPS IFD with synthetic latitude and longitude.
func taggedChatPhoto(t *testing.T) obj {
	t.Helper()
	var photo, app1, out bytes.Buffer
	if err := jpeg.Encode(&photo, image.NewGray(image.Rect(0, 0, 512, 256)), nil); err != nil {
		t.Fatal(err)
	}
	app1.WriteString("Exif\x00\x00II")
	put := func(v any) {
		if err := binary.Write(&app1, binary.LittleEndian, v); err != nil {
			t.Fatal(err)
		}
	}
	entry := func(id, typ uint16, n, value uint32) { put(id); put(typ); put(n); put(value) }
	put(uint16(42))
	put(uint32(8))
	put(uint16(1))
	entry(0x8825, 4, 1, 26)
	put(uint32(0))
	put(uint16(4))
	entry(1, 2, 2, 'N')
	entry(2, 5, 3, 80)
	entry(3, 2, 2, 'E')
	entry(4, 5, 3, 104)
	put(uint32(0))
	put([]uint32{31, 1, 12, 1, 20, 1, 121, 1, 13, 1, 23, 1})
	out.Write([]byte{255, 216, 255, 225})
	if err := binary.Write(&out, binary.BigEndian, uint16(2+app1.Len())); err != nil {
		t.Fatal(err)
	}
	out.Write(app1.Bytes())
	out.Write(photo.Bytes()[2:])
	return obj{"content_type": "image/jpeg", "data": out.Bytes()}
}

func TestQB07MediaAcceptanceImages(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b, c := f.register(), f.register(), f.register()
	pc := b.desktop()
	g := a.create()
	sa, sb, sc := g.scope(a), g.join(b), g.join(c)
	other := a.create().scope(a)
	var ids []any
	for i, pic := range []obj{taggedChatPhoto(t), chatPNG(t, 512, 256)} {
		key := fmt.Sprintf("photo-%d", i)
		in := with(sa, obj{"image": pic, "client_msg_id": key})
		up := a.do("UploadChatImage", in)
		check(t, a.do("UploadChatImage", in)["upload_id"], up["upload_id"])
		m := obj{"client_msg_id": key, "upload_id": up["upload_id"], "type": "image"}
		a.expect("NOT_FOUND", "SendMessage", with(other, m))
		b.expect("NOT_FOUND", "SendMessage", with(sb, m))
		b.expect("NOT_FOUND", "GetChatImage", with(sb, obj{"message_id": up["upload_id"], "variant": "thumb"}))
		check(t, len(items(b.do("GetHistory", sb), "messages")), i)
		check(t, b.overview(g.id)["unread"], i)
		id := a.do("SendMessage", with(sa, m))["message_id"]
		check(t, a.do("SendMessage", with(sa, m))["message_id"], id)
		ids = append(ids, id)
	}
	check(t, len(items(a.do("GetHistory", other), "messages")), 0)
	if ok, err := f.app.Store.ArchiveOnce(t.Context(), p.Now(), 12, true); err != nil || !ok {
		t.Fatal("archive", err)
	}
	rows := items(pc.do("GetHistory", sb), "messages")
	check(t, len(rows), 2)
	for i, id := range ids {
		it := rows[i].(obj)
		check(t, it["message_id"], id)
		for _, field := range []string{"url", "object_key", "upload_id", "data", "image", "private_keys"} {
			if _, exists := it[field]; exists {
				t.Fatalf("unexpected timeline field %s", field)
			}
		}
		for variant, d := range map[string]device{"thumb": b, "full": pc} {
			data := d.do("GetChatImage", with(sb, obj{"message_id": id, "variant": variant}))["data"].(string)
			decoded, err := base64.StdEncoding.DecodeString(data)
			if err != nil || bytes.Contains(decoded, []byte("Exif")) {
				t.Fatal("invalid image or retained EXIF", err)
			}
			cfg, err := jpeg.DecodeConfig(bytes.NewReader(decoded))
			if err != nil {
				t.Fatal(err)
			}
			w := map[string]int{"thumb": 256, "full": 512}[variant]
			check(t, cfg.Width, w)
			check(t, cfg.Height, w/2)
		}
	}
	id := ids[0]
	b.do("DeleteForMe", operation(with(sb, obj{"message_id": id})))
	check(t, one(t, pc.do("GetHistory", sb), "messages")["message_id"], ids[1])
	for _, v := range []string{"thumb", "full"} {
		q := obj{"message_id": id, "variant": v}
		pc.expect("NOT_FOUND", "GetChatImage", with(sb, q))
		c.do("GetChatImage", with(sc, q))
	}
	g.act(c, "leave", c)
	c.expect("NOT_MEMBER", "GetHistory", sc)
	for _, v := range []string{"thumb", "full"} {
		q := obj{"message_id": id, "variant": v}
		c.expect("NOT_MEMBER", "GetChatImage", with(sc, q))
		a.do("GetChatImage", with(sa, q))
	}
	a.do("Recall", operation(with(sa, obj{"message_id": id})))
	sc = g.join(c)
	for _, v := range []string{"thumb", "full"} {
		q := obj{"message_id": id, "variant": v}
		c.expect("NOT_FOUND", "GetChatImage", with(sc, q))
		a.expect("NOT_FOUND", "GetChatImage", with(sa, q))
		pc.expect("NOT_FOUND", "GetChatImage", with(sb, q))
	}
	revoked := items(c.do("GetHistory", sc), "messages")[0].(obj)
	check(t, revoked["recalled"], true)
	check(t, revoked["width"], 0)
}

func TestQB07MediaAcceptanceImageRecovery(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b := f.register(), f.register()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	sh := f.app.Store.Route(g.id)
	upload := func(key string) any {
		return b.do("UploadChatImage", with(sb, obj{"client_msg_id": key, "image": chatPNG(t, 12, 8)}))["upload_id"]
	}
	lost := upload("cancelled")
	where := p.Fields{"upload_id": lost}
	var parts []store.ChatPart
	if err := sh.On(sh.DB.DB, store.ChatPart{}).Where(where).Find(&parts).Error; err != nil {
		t.Fatal(err)
	}
	check(t, len(parts), 2)
	if err := sh.On(sh.DB.DB, store.ChatUpload{}).Where(where).Update("expires_at", p.Now()-time.Minute.Milliseconds()).Error; err != nil {
		t.Fatal(err)
	}
	if err := f.app.Store.CleanupUploads(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, part := range parts {
		if _, err := f.app.Store.Objects.Get(t.Context(), part.ObjectKey); !os.IsNotExist(err) {
			t.Fatalf("orphan still reachable %v", err)
		}
	}
	b.expect("VERSION_CONFLICT", "SendMessage", with(sb, obj{"client_msg_id": "cancelled", "upload_id": lost, "type": "image"}))
	id := upload("retry")
	send := with(sb, obj{"type": "image", "client_msg_id": "retry", "upload_id": id})
	g.act(a, "mute", b)
	b.expect("MUTED", "SendMessage", send)
	check(t, a.overview(g.id)["unread"], 0)
	check(t, len(items(a.do("GetHistory", sa), "messages")), 0)
	a.expect("NOT_FOUND", "GetChatImage", with(sa, obj{"message_id": id, "variant": "full"}))
	g.act(a, "unmute", b)
	mid := b.do("SendMessage", send)["message_id"]
	var part store.ChatPart
	if err := sh.On(sh.DB.DB, store.ChatPart{}).Where(p.Fields{"upload_id": id, "part_index": 0}).Take(&part).Error; err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(string(f.app.Store.Objects.(media.Local)), part.ObjectKey)
	if err := os.Rename(path, path+".offline"); err != nil {
		t.Fatal(err)
	}
	get := with(sa, obj{"message_id": mid, "variant": "full"})
	a.expect("UNAVAILABLE", "GetChatImage", get)
	if err := os.Rename(path+".offline", path); err != nil {
		t.Fatal(err)
	}
	a.do("GetChatImage", get)
	check(t, one(t, a.do("GetHistory", sa), "messages")["message_id"], mid)
	check(t, a.overview(g.id)["unread"], 1)
}

func TestQB13MediaAcceptanceFileLifecycle(t *testing.T) {
	doc := lecturePDF("", 512<<10)
	configure, calls := mockClamd(t, doc, nil, "stream: OK", "stream: OK")
	f := start(t, false, configure)
	a, b, c := f.register(), f.register(), f.register()
	pc := a.desktop()
	g := a.create()
	sa, sb, sc := g.scope(a), g.join(b), g.join(c)
	var latest any
	for _, key := range []string{"first", "last"} {
		in := startLecture(sa, key, doc)
		u := a.do("BeginChatFile", in)
		up := with(sa, obj{"upload_id": u["upload_id"]})
		n := int(u["chunk_size"].(float64))
		a.do("PutChatFilePart", fileChunk(up, 0, doc[:n]))
		check(t, pc.do("BeginChatFile", in)["missing_parts"], []any{1})
		pc.do("PutChatFilePart", fileChunk(up, 0, doc[:n]))
		pc.do("PutChatFilePart", fileChunk(up, 1, doc[n:]))
		check(t, pc.do("FinishChatFile", up)["state"], "ready")
		check(t, a.do("FinishChatFile", up)["state"], "ready")
		send := with(up, obj{"type": "pdf", "client_msg_id": key})
		both := race(func() answer { return a.request("SendMessage", send) }, func() answer { return pc.request("SendMessage", send) })
		latest = requireOK(t, both[0])["message_id"]
		check(t, requireOK(t, both[1])["message_id"], latest)
	}
	check(t, calls.Load(), 2)
	sh := f.app.Store.Route(g.id)
	var bound []store.ChatUpload
	if err := sh.On(sh.DB.DB, store.ChatUpload{}).Where(p.Fields{"cid": g.id}).Find(&bound).Error; err != nil {
		t.Fatal(err)
	}
	check(t, len(bound), 2)
	for _, u := range bound {
		check(t, u.State, "bound")
		check(t, u.Size, len(doc))
	}
	if ok, err := f.app.Store.ArchiveOnce(t.Context(), p.Now(), 10, true); err != nil || !ok {
		t.Fatal("archive", err)
	}
	pg := b.do("ListGroupFiles", with(sb, obj{"limit": 1}))
	file := one(t, pg, "files")
	check(t, file["message_id"], latest)
	history := items(b.do("GetHistory", sb), "messages")
	check(t, len(history), 2)
	check(t, history[1].(obj)["seq"], file["seq"])
	check(t, history[1].(obj)["message_id"], latest)
	target := obj{"message_id": latest}
	b.do("ReadChatFilePart", with(sb, target))
	next := with(target, obj{"index": 1})
	g.act(a, "remove", b)
	b.expect("NOT_MEMBER", "ReadChatFilePart", with(sb, next))
	b.expect("NOT_MEMBER", "ListGroupFiles", with(sb, obj{"cursor": pg["next"]}))
	old := sb
	sb = g.join(b)
	b.expect("EPOCH_STALE", "ReadChatFilePart", with(old, next))
	b.expect("EPOCH_STALE", "ListGroupFiles", old)
	b.do("ReadChatFilePart", with(sb, next))
	b.do("DeleteForMe", operation(with(sb, target)))
	b.expect("NOT_FOUND", "ReadChatFilePart", with(sb, next))
	check(t, len(items(b.do("GetHistory", sb), "messages")), 1)
	check(t, len(items(b.do("ListGroupFiles", sb), "files")), 1)
	check(t, len(items(c.do("ListGroupFiles", sc), "files")), 2)
	c.do("ReadChatFilePart", with(sc, next))
	a.do("Recall", operation(with(sa, target)))
	// Simulate a lagging secondary index after the source is recalled.
	if err := sh.On(sh.DB.DB, store.ChatUpload{}).Where(p.Fields{"mid": latest}).Updates(p.Fields{"state": "bound", "file_name": "stale.pdf"}).Error; err != nil {
		t.Fatal(err)
	}
	for d, s := range map[device]obj{a: sa, b: sb, c: sc} {
		d.expect("NOT_FOUND", "ReadChatFilePart", with(s, next))
		if one(t, d.do("ListGroupFiles", s), "files")["message_id"] == latest {
			t.Fatal("stale file visible")
		}
		for _, v := range items(d.do("GetHistory", s), "messages") {
			it := v.(obj)
			if it["message_id"] == latest {
				check(t, it["file_name"], "")
				check(t, it["recalled"], true)
			}
		}
	}
}

func TestQB14MediaAcceptanceThread(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b := f.register(), f.register()
	pc := b.desktop()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	for i := 0; i < 40; i++ {
		a.send(sa, fmt.Sprintf("prelude-%d", i))
	}
	b.do("ClearBadge", operation(with(sb, obj{"through_seq": 40})))
	root := a.send(sa, "question")
	unrelated := a.send(sa, "other")
	id := root["message_id"]
	key := with(sb, obj{"root_mid": id})
	subscribed := operation(with(key, obj{"mode": "subscribed"}))
	pref := b.do("SetThreadPreference", subscribed)
	post := obj{"client_msg_id": "reply", "thread_root_id": id, "reply_to": id, "text": "answer"}
	g.act(a, "mute", b)
	b.expect("MUTED", "SendMessage", with(sb, post))
	g.act(a, "unmute", b)
	foreign := a.create()
	outside := a.send(foreign.scope(a), "outside")
	a.expect("NOT_FOUND", "SendMessage", with(sa, with(post, obj{"thread_root_id": outside["message_id"]})))
	first := a.do("SendMessage", with(sa, with(post, obj{"mention_ids": []string{b.uid}})))
	check(t, first["seq"], 43)
	thread := with(sb, obj{"anchor_message_id": id})
	shown := one(t, b.do("ListThread", thread), "replies")
	check(t, shown["message_id"], first["message_id"])
	check(t, shown["mentioned_me"], true)
	check(t, b.overview(g.id)["unread"], 3)
	b.viewed(sb, shown)
	pc.viewed(sb, first)
	check(t, pc.overview(g.id)["unread"], 2)
	check(t, a.readers(sa, root)["count"], 0)
	check(t, a.readers(sa, unrelated)["count"], 0)
	check(t, a.readers(sa, first)["count"], 1)
	r := one(t, pc.do("GetReadState", sb), "ranges")
	check(t, r["start"], 43)
	check(t, r["end"], 43)
	page := pc.do("PullTimeline", with(sb, obj{"after_seq": 40}))
	check(t, len(items(page, "messages")), 3)
	check(t, page["scanned_through"], 43)
	check(t, pc.overview(g.id)["unread"], 2)
	project := func(n int) {
		t.Helper()
		var rows []p.Outbox
		if err := f.app.Store.Route(g.id).DB.Where(p.Fields{"aggregate_id": id}).Find(&rows).Error; err != nil {
			t.Fatal(err)
		}
		check(t, len(rows), n)
		for _, row := range rows {
			var event p.Event
			if err := json.Unmarshal(row.Payload, &event); err != nil {
				t.Fatal(err)
			}
			check(t, event.Kind, "thread.replied")
			for range 2 {
				if err := f.app.Conversation.Project(t.Context(), event); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := f.app.Conversation.RunLaterReminders(t.Context(), p.Now()); err != nil {
			t.Fatal(err)
		}
		var alerts []conversation.ThreadAlert
		if err := f.app.Conversation.DB.Where(p.Fields{"owner": b.uid}).Find(&alerts).Error; err != nil {
			t.Fatal(err)
		}
		check(t, len(alerts), 1)
		check(t, alerts[0].MID, first["message_id"])
		check(t, alerts[0].State, "sent")
	}
	project(1)
	pc.do("SetThreadPreference", operation(with(key, obj{"mode": "muted", "expected_version": pref["version"]})))
	second := a.do("SendMessage", with(sa, with(post, obj{"reply_to": first["message_id"], "client_msg_id": "nested", "text": "more"})))
	project(2)
	check(t, pc.overview(g.id)["unread"], 3)
	replies := items(pc.do("ListThread", thread), "replies")
	check(t, len(replies), 2)
	main := items(pc.do("PullTimeline", with(sb, obj{"after_seq": 42})), "messages")
	check(t, len(main), 2)
	for i, m := range []obj{first, second} {
		for _, seq := range [][]any{replies, main} {
			it := seq[i].(obj)
			check(t, it["message_id"], m["message_id"])
			check(t, it["seq"], m["seq"])
			check(t, it["reply_to"], []any{id, first["message_id"]}[i])
			check(t, it["reply_preview"], []string{"question", "answer"}[i])
		}
	}
	g.act(b, "leave", b)
	b.expect("NOT_MEMBER", "SetThreadPreference", subscribed)
	current := g.join(b)
	b.expect("EPOCH_STALE", "SetThreadPreference", subscribed)
	check(t, b.do("GetThreadPreference", with(current, obj{"root_mid": id}))["mode"], "default")
	check(t, len(items(b.do("ListThread", with(current, obj{"anchor_message_id": id})), "replies")), 2)
	b.do("DeleteForMe", operation(with(current, obj{"message_id": id})))
	b.expect("NOT_FOUND", "SendMessage", with(current, with(post, obj{"reply_to": first["message_id"]})))
}

func TestQB13MediaAcceptanceScanOutcomes(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	a, b := f.register(), f.register()
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	var calls atomic.Int32
	slow, release := make(chan struct{}), make(chan struct{})
	f.app.Store.ScanPDF = func(ctx context.Context, _ []byte) error {
		switch calls.Add(1) {
		case 1:
			return context.DeadlineExceeded
		case 2:
			close(slow)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		default:
			return p.Invalid
		}
	}
	begin := func(key string, doc []byte) obj {
		t.Helper()
		u := with(sa, obj{"upload_id": a.do("BeginChatFile", startLecture(sa, key, doc))["upload_id"]})
		a.do("PutChatFilePart", fileChunk(u, 0, doc))
		return u
	}
	denied := func(u obj, key string) {
		t.Helper()
		a.expect("VERSION_CONFLICT", "SendMessage", with(u, obj{"client_msg_id": key, "type": "pdf"}))
		for _, d := range []struct {
			device
			scope obj
		}{{a, sa}, {b, sb}} {
			d.expect("NOT_FOUND", "ReadChatFilePart", with(d.scope, obj{"message_id": u["upload_id"]}))
			check(t, len(items(d.do("ListGroupFiles", d.scope), "files")), 0)
			check(t, len(items(d.do("GetHistory", d.scope), "messages")), 0)
		}
	}
	fake := begin("fake", []byte("invalid file"))
	check(t, a.do("FinishChatFile", fake)["state"], "rejected")
	denied(fake, "fake")
	check(t, calls.Load(), 0)
	u := begin("delayed", lecturePDF("", 0))
	check(t, a.do("FinishChatFile", u)["state"], "scanning")
	denied(u, "delayed")
	done := make(chan answer, 1)
	go func() { done <- a.request("FinishChatFile", u) }()
	select {
	case <-slow:
	case <-time.After(3 * time.Second):
		t.Fatal("scanner did not start")
	}
	// Expire only the scan lease. A newer attempt rejects the upload before
	// the previous scanner can return a clean result.
	sh := f.app.Store.Route(g.id)
	res := sh.On(sh.DB.DB, store.ChatUpload{}).Where(p.Fields{"upload_id": u["upload_id"], "state": "scanning"}).Update("scan_until", p.Now()-1)
	if res.Error != nil || res.RowsAffected != 1 {
		close(release)
		t.Fatal(res.Error, res.RowsAffected)
	}
	result := a.request("FinishChatFile", u)
	close(release)
	check(t, requireOK(t, result)["state"], "rejected")
	check(t, requireOK(t, <-done)["state"], "rejected")
	check(t, a.do("GetChatFileStatus", u)["state"], "rejected")
	check(t, calls.Load(), 3)
	denied(u, "delayed")
}
