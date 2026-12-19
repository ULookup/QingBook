//go:build drill

// These destructive-to-availability tests run only against a disposable local
// compose stack. They stop individual QingBook dependencies and restore them.
package tests

import (
	"bytes"
	"context"
	"fmt"
	"image"
	"image/png"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	p "qingbook/internal/platform"
	messagestore "qingbook/internal/services/message-store"
)

func compose(t *testing.T, args ...string) string {
	t.Helper()
	if os.Getenv("QS_TEST_HTTP") != "http://127.0.0.1:18080" || os.Getenv("QS_TEST_HTTP2") != "http://127.0.0.1:18081" {
		t.Fatal("use make drill against an isolated local stack")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", append([]string{"compose"}, args...)...)
	cmd.Dir = ".."
	output, err := cmd.Output()
	if err != nil {
		if exit, ok := err.(*exec.ExitError); ok {
			t.Fatalf("compose %s failed: %v %s", args[0], err, exit.Stderr)
		}
		t.Fatal(err)
	}
	return strings.TrimSpace(string(output))
}

// Use only the service's local Compose credentials. No root access, DDL or
// published database port is required on the Linux test host.
func drillDB(t *testing.T, domain string) *p.DB {
	t.Helper()
	host := strings.Fields(compose(t, "exec", "-T", "mysql", "getent", "hosts", "mysql"))
	if len(host) == 0 || !net.ParseIP(host[0]).IsPrivate() {
		t.Fatal("expected the isolated MySQL container address")
	}
	name := strings.ReplaceAll(domain, "-", "_")
	dsn := fmt.Sprintf("qs_%[1]s:local-%[1]s-only@tcp(%[2]s)/qs_%[1]s", name, net.JoinHostPort(host[0], "3306"))
	db, err := p.Open(t.Context(), domain, dsn, "", 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func outage(t *testing.T, service string, fn func()) {
	t.Helper()
	if compose(t, "ps", "-q", service) == "" {
		t.Fatalf("service %s is not running", service)
	}
	defer compose(t, "start", service)
	compose(t, "stop", "-t", "8", service)
	fn()
}

func eventually(t *testing.T, condition func() bool) {
	t.Helper()
	until := time.Now().Add(60 * time.Second)
	for time.Now().Before(until) {
		if condition() {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatal("recovery timed out")
}

func TestDrillDisabledAccount(t *testing.T) {
	checkDisabledAccount(t, start(t, true), func(uid string) {
		if !p.ValidID(uid) {
			t.Fatal("invalid fixture user ID")
		}
		compose(t, "exec", "-T", "auth", "/service", "disable", uid)
	})
}

// TestDrillAuthRedis checks fail-closed behavior and recovery of both
// credentials and active/revoked sessions from the dedicated AOF.
func TestDrillAuthRedis(t *testing.T) {
	f := start(t, true)
	phone := f.register()
	desktop := phone.desktop()
	phone.do("RevokeSession", obj{"session_id": desktop.sid})
	outage(t, "auth-redis", func() {
		phone.expect("UNAVAILABLE", "ListSessions", nil)
		device{fixture: f}.expect("UNAVAILABLE", "Login", obj{
			"account": phone.account, "password": "Test-Password-4", "device_id": "desktop",
		})
	})
	eventually(t, func() bool { return phone.request("ListSessions", nil).code == "OK" })
	desktop.expect("UNAUTHENTICATED", "ListSessions", nil)
	check(t, phone.desktop().uid, phone.uid)
	compose(t, "exec", "-T", "auth", "/service", "disable", phone.uid)
	compose(t, "exec", "-T", "auth", "/service", "enable", phone.uid)
	phone.expect("UNAUTHENTICATED", "ListSessions", nil)
	check(t, phone.desktop().uid, phone.uid)
}

// Exercise a failure after writing the payload and assigning the sequence,
// scoped to exactly one disposable conversation. No other row is modified.
func TestDrillAtomicCommit(t *testing.T) {
	f := start(t, true)
	a, b := f.register(), f.register().viaGateway(1)
	scope := a.connect(b)
	cid := scope["conversation_id"].(string)
	if !p.ValidID(cid) {
		t.Fatal("invalid fixture conversation ID")
	}
	command := with(scope, obj{"client_msg_id": "atomic", "text": "事务回滚与重试"})
	lookup := with(scope, obj{"client_msg_id": "atomic"})
	func() {
		// Reserve the first timeline event. The message insert succeeds but
		// the subsequent event conflicts, forcing the real transaction to roll back.
		db := drillDB(t, "message-store")
		conflict := messagestore.ConversationEvent{CID: cid, Seq: 1, EventType: "fixture", MID: p.ID("test"), CreatedAt: p.Now()}
		if err := db.Create(&conflict).Error; err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := db.Where(p.Fields{"mid": conflict.MID}).Delete(&conflict).Error; err != nil {
				t.Fatal(err)
			}
		}()
		a.expect("UNAVAILABLE", "SendMessage", command)
		a.viaGateway(1).expect("NOT_FOUND", "GetSendResult", lookup)
		check(t, len(items(b.do("GetHistory", scope), "messages")), 0)
	}()
	retried := a.viaGateway(1).do("SendMessage", command)
	check(t, retried["seq"], 1)
	check(t, a.do("GetSendResult", lookup)["message_id"], retried["message_id"])
	check(t, one(t, b.do("GetHistory", scope), "messages")["message_id"], retried["message_id"])
}

func TestDrillIncorrectAvatarCache(t *testing.T) {
	f := start(t, true)
	a := f.register()
	var img bytes.Buffer
	if err := png.Encode(&img, image.NewRGBA(image.Rect(0, 0, 4, 4))); err != nil {
		t.Fatal(err)
	}
	upload := obj{"content_type": "image/png", "data": img.Bytes()}
	id := a.do("UploadAvatar", upload)["avatar_id"].(string)
	check(t, a.do("UploadAvatar", upload)["avatar_id"], id)
	a.do("UpdateProfile", obj{"nickname": "回源测试", "avatar_id": id})
	want := a.do("GetAvatar", nil)["data"]
	key := "qs:avatar:" + id
	cmd := func(args ...string) string {
		return compose(t, append([]string{"exec", "-T", "redis", "redis-cli", "--raw"}, args...)...)
	}
	original := cmd("GET", key)
	check(t, len(original), 64)
	check(t, cmd("SET", key, p.Hash([]byte("incorrect key")), "EX", "60"), "OK")
	check(t, a.do("GetAvatar", nil)["data"], want)
	check(t, cmd("GET", key), original)
}

func TestDrillOfflineDependencies(t *testing.T) {
	f := start(t, true)
	a, b := f.register(), f.register()
	s := a.connect(b)
	cid := s["conversation_id"].(string)
	phone := b.socket(f.url)
	db := drillDB(t, "message-store")
	pending := func() int64 {
		var n int64
		if err := db.Model(&p.Outbox{}).Where(p.Fields{"aggregate_id": cid, "published_at": 0}).Count(&n).Error; err != nil {
			t.Fatal(err)
		}
		return n
	}
	outage(t, "redis", func() {
		a.desktop()
		a.do("ListContacts", nil)
		a.send(s, "cache unavailable")
		check(t, awaitHint(t, phone, "conversation.changed").Seq, "1")
		TestAvatarAndProfileBoundaries(t)
	})
	t.Log("Redis offline: login, avatar fallback, send and push passed")
	outage(t, "kafka", func() {
		a.send(s, "broker unavailable")
		check(t, len(items(b.do("GetHistory", s), "messages")), 2)
		check(t, pending(), 1)
	})
	eventually(t, func() bool { return pending() == 0 })
	_ = phone.SetReadDeadline(time.Now().Add(20 * time.Second))
	check(t, awaitHint(t, phone, "conversation.changed").Seq, "2")
	t.Log("Kafka offline: write, manual pull, outbox replay and delivery passed")
	outage(t, "nats", func() {
		a.send(s, "nats unavailable")
		check(t, one(t, b.do("PullTimeline", with(s, obj{"after_seq": "2"})), "messages")["seq"], "3")
	})
	_ = phone.SetReadDeadline(time.Now().Add(20 * time.Second))
	awaitHint(t, phone, "sync.required")
	a.send(s, "restored")
	for awaitHint(t, phone, "conversation.changed").Seq < 4 {
	}
	t.Log("NATS offline: pull and resubscribe passed")
}

func TestDrillPendingGreeting(t *testing.T) {
	f := start(t, true)
	a, b := f.register(), f.register()
	args := operation(obj{"user_id": b.uid, "text": "exactly once"})
	outage(t, "message-store", func() {
		pending := a.do("SendGreeting", args)
		check(t, pending["greeting_status"], "saving")
		b.expect("GREETING_PENDING", "DecideGreeting", operation(obj{"user_id": a.uid, "decision": "accept", "id": pending["greeting_id"]}))
	})
	var saved obj
	eventually(t, func() bool {
		saved = b.do("GetContact", obj{"user_id": a.uid})
		return saved["greeting_status"] == "pending"
	})
	check(t, a.do("SendGreeting", args)["greeting_id"], saved["greeting_id"])
	check(t, one(t, b.do("GetHistory", obj{"conversation_id": saved["conversation_id"]}), "messages")["text"], "exactly once")
}

func TestDrillGatewayDrain(t *testing.T) {
	f := start(t, true)
	sender, reader := f.register(), f.register()
	scope := sender.connect(reader)
	second := os.Getenv("QS_TEST_HTTP2")
	old := reader.socket(second)
	first := sender.send(scope, "before drain")
	check(t, awaitHint(t, old, "conversation.changed").Seq, first["seq"])
	outage(t, "gateway2", func() {
		awaitHint(t, old, "reconnect")
		if _, _, err := old.ReadMessage(); !websocket.IsCloseError(err, 1012) {
			t.Fatalf("expected controlled handover, got %v", err)
		}
		missed := sender.send(scope, "during handover")
		current := reader.socket(f.url)
		recovered := reader.do("PullTimeline", with(scope, obj{"after_seq": first["seq"]}))
		check(t, one(t, recovered, "messages")["message_id"], missed["message_id"])
		next := sender.send(scope, "after handover")
		// A delayed hint for the recovered message can arrive on the new
		// connection, even if the client already pulled its contents.
		for {
			h := awaitHint(t, current, "conversation.changed")
			if h.Seq >= 3 {
				check(t, h.Seq, next["seq"])
				break
			}
		}
	})
	reader.url = second
	eventually(t, func() bool { return reader.request("ListSessions", nil).code == "OK" })
	check(t, len(items(reader.do("GetHistory", scope), "messages")), 3)
}

func TestDrillArchive(t *testing.T) {
	f := start(t, true)
	a, b := f.register(), f.register()
	s := a.connect(b)
	m := a.send(s, "archive-only")
	id := m["message_id"].(string)
	db := drillDB(t, "message-store")
	name := "qingbook-test-" + p.Random(6)
	compose(t, "run", "-d", "--rm", "--no-deps", "--name", name, "-e", "QS_HOT_TTL=0s", "-e", "QS_ARCHIVE_INTERVAL=1s", "archive-worker")
	func() {
		defer func() {
			if e := exec.Command("docker", "stop", "-t", "8", name).Run(); e != nil {
				t.Errorf("stop worker: %v", e)
			}
		}()
		eventually(t, func() bool {
			var n int64
			err := db.Model(&messagestore.Message{}).Where(p.Fields{"mid": id, "body": nil}).Where(p.Ne("segment_key", "")).Count(&n).Error
			if err != nil {
				t.Fatal(err)
			}
			return n == 1
		})
	}()
	check(t, one(t, b.do("GetHistory", s), "messages")["text"], "archive-only")
	outage(t, "minio", func() {
		answer := b.request("GetHistory", s)
		if answer.code != "ARCHIVE_UNAVAILABLE" {
			t.Fatalf("expected retryable archive failure, got %q, %v", answer.code, answer.err)
		}
		a.send(s, "hot")
		check(t, one(t, b.do("GetHistory", with(s, obj{"limit": 1})), "messages")["text"], "hot")
	})
	eventually(t, func() bool { return b.request("GetHistory", s).code == "OK" })
	b.do("DeleteForMe", operation(with(s, obj{"message_id": id})))
	a.do("Recall", operation(with(s, obj{"message_id": id})))
	check(t, one(t, b.do("GetHistory", s), "messages")["text"], "hot")
	check(t, items(a.do("GetHistory", s), "messages")[0].(obj)["recalled"], true)
}
