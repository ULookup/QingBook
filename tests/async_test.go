package tests

import (
	"fmt"
	"os"
	"testing"
	"time"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
)

func TestAsyncDisabledAndLocalShards(t *testing.T) {
	f := start(t, true, func(c *app.Config) {
		c.AsyncWrites = false
		c.MessagePrimaries = []string{"", ""} // two isolated SQLite stores
		c.MessageTables = 4
	})
	a, b := f.register(), f.register()
	g := a.create()
	scope := g.scope(a)
	reader := g.join(b)
	args := with(scope, obj{"text": "explicitly opt in", "client_msg_id": "1"})
	a.expect("ASYNC_DISABLED", "EnqueueMessage", args)
	a.expect("NOT_FOUND", "GetSendResult", obj{"conversation_id": g.id, "client_msg_id": "1"})
	m := a.do("SendMessage", args)
	check(t, m["status"], "COMMITTED")
	check(t, one(t, b.do("PullTimeline", reader), "messages")["message_id"], m["message_id"])
}

func asyncStack(t *testing.T) *fixture {
	t.Helper()
	if os.Getenv("QS_TEST_ASYNC") != "1" || os.Getenv("QS_TEST_HTTP") == "" {
		t.Skip("[requires:async] requires an isolated asynchronous stack")
	}
	return start(t, true)
}

func ticket(t *testing.T, args, ack obj) obj {
	t.Helper()
	check(t, ack["status"], "ACCEPTED")
	check(t, ack["message_id"], "")
	check(t, ack["seq"], "0")
	check(t, ack["client_msg_id"], args["client_msg_id"])
	token, ok := ack["receipt_token"].(string)
	if !ok || token == "" || ack["accepted_at"] == "0" {
		t.Fatal("missing authenticated receipt")
	}
	return obj{"conversation_id": args["conversation_id"], "client_msg_id": args["client_msg_id"], "receipt_token": token}
}

func finalResult(t *testing.T, d device, lookup obj) obj {
	t.Helper()
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		result := d.do("GetSendResult", lookup)
		if result["status"] != "ACCEPTED" {
			return result
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatal("no terminal result for accepted command")
	return nil
}

func TestAsyncWrites(t *testing.T) {
	f := asyncStack(t)
	owner, member := f.register(), f.register().viaGateway(1)
	g := owner.create()
	scope, viewer := g.scope(owner), g.join(member)
	first := with(scope, obj{"client_msg_id": "queued-1", "text": "异步首条"})
	lookup := ticket(t, first, owner.do("EnqueueMessage", first))
	// ACKs never give a different principal or another command access to this send.
	member.expect("INVALID_ARGUMENT", "GetSendResult", lookup)
	owner.expect("INVALID_ARGUMENT", "GetSendResult", with(lookup, obj{"receipt_token": "invalid"}))
	owner.expect("INVALID_ARGUMENT", "GetSendResult", with(lookup, obj{"client_msg_id": "other"}))
	owner.expect("INVALID_ARGUMENT", "GetSendResult", with(lookup, obj{"conversation_id": p.ID("g")}))
	other := owner.viaGateway(1)
	duplicate := ticket(t, first, other.do("EnqueueMessage", first))
	conflict := with(first, obj{"text": "changed"})
	changed := ticket(t, conflict, owner.do("EnqueueMessage", conflict))
	var last obj
	for i := 2; i <= 24; i++ {
		args := with(scope, obj{"client_msg_id": fmt.Sprintf("queued-%d", i), "text": fmt.Sprintf("test-%d", i)})
		last = ticket(t, args, owner.viaGateway(i).do("EnqueueMessage", args))
	}
	end := finalResult(t, other, last)
	check(t, end["status"], "COMMITTED")
	check(t, end["seq"], 24)
	committed := finalResult(t, other, lookup)
	check(t, committed["seq"], 1)
	check(t, finalResult(t, owner, duplicate)["message_id"], committed["message_id"])
	owner.expect("IDEMPOTENCY_CONFLICT", "GetSendResult", changed)
	check(t, other.do("SendMessage", first)["message_id"], committed["message_id"])
	check(t, owner.do("GetSendResult", obj{"conversation_id": g.id, "client_msg_id": "queued-1"})["message_id"], committed["message_id"])
	rows := items(member.do("PullTimeline", viewer), "messages")
	check(t, len(rows), 24)
	for i, v := range rows {
		row := v.(obj)
		check(t, row["seq"], i+1)
		if i > 0 {
			check(t, row["text"], fmt.Sprintf("test-%d", i+1))
		}
	}
	// Direct conversations and quoted messages use the same pipeline.
	direct := owner.connect(member)
	original := member.send(direct, "quoted")
	args := with(direct, obj{"client_msg_id": "direct-1", "text": "async reply", "reply_to": original["message_id"]})
	result := finalResult(t, other, ticket(t, args, owner.do("EnqueueMessage", args)))
	check(t, result["status"], "COMMITTED")
	check(t, result["seq"], 2)
	member.viewed(direct, result)
	check(t, owner.readers(direct, result)["count"], 1)
}
