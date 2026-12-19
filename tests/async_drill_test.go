//go:build drill

package tests

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	p "qingbook/internal/platform"
	messagestore "qingbook/internal/services/message-store"
)

// Run only in the dedicated local stack. The existing outage helper restores
// the stopped dependency even if a check fails.
func asyncDrill(t *testing.T) *fixture {
	t.Helper()
	f := asyncStack(t)
	if os.Getenv("QS_TEST_WRITE_DRILL") != "1" {
		t.Skip("opt in to writer and broker outages on a disposable project")
	}
	for service, addr := range map[string]string{"gateway": "127.0.0.1:18080", "gateway2": "127.0.0.1:18081"} {
		check(t, compose(t, "port", service, "8080"), addr)
	}
	if compose(t, "ps", "-q", "message-writer") == "" {
		t.Fatal("expected a running writer")
	}
	return f
}

func TestAsyncWriterOutage(t *testing.T) {
	f := asyncDrill(t)
	a, b := f.register(), f.register().viaGateway(1)
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	args := with(sa, obj{"client_msg_id": p.ID("stable"), "text": "writer stopped"})
	denied := with(sb, obj{"client_msg_id": p.ID("denied"), "text": "pending before departure"})
	var ok, repeat, rejected obj
	outage(t, "message-writer", func() {
		ok = ticket(t, args, a.do("EnqueueMessage", args))
		repeat = ticket(t, args, a.viaGateway(1).do("EnqueueMessage", args))
		rejected = ticket(t, denied, b.do("EnqueueMessage", denied))
		check(t, a.do("GetSendResult", ok)["status"], "ACCEPTED")
		check(t, b.do("GetSendResult", rejected)["status"], "ACCEPTED")
		a.expect("NOT_FOUND", "GetSendResult", obj{"conversation_id": g.id, "client_msg_id": args["client_msg_id"]})
		check(t, len(items(a.do("PullTimeline", sa), "messages")), 0)
		g.act(b, "leave", b)
		sb = g.join(b)
	})
	first := finalResult(t, a, ok)
	check(t, first["status"], "COMMITTED")
	check(t, first["seq"], 1)
	check(t, finalResult(t, a, repeat)["message_id"], first["message_id"])
	bad := finalResult(t, b, rejected)
	check(t, bad["status"], "FAILED")
	check(t, bad["failure_code"], "EPOCH_STALE")
	check(t, bad["seq"], 0)
	check(t, b.do("GetSendResult", obj{"conversation_id": g.id, "client_msg_id": denied["client_msg_id"]})["failure_code"], "EPOCH_STALE")
	check(t, one(t, b.do("PullTimeline", sb), "messages")["message_id"], first["message_id"])
	check(t, b.send(sb, "new epoch, new send key")["seq"], 2)
}

// An unavailable identity store must leave the offset pending. Once restored,
// a disabled sender gets a durable rejection, and a different sender on the
// same partition must still commit exactly once.
func TestAsyncAuthOutage(t *testing.T) {
	f := asyncDrill(t)
	check(t, compose(t, "port", "prometheus", "9090"), "127.0.0.1:19090")
	a, b := f.register(), f.register().viaGateway(1)
	g := a.create()
	sa, sb := g.scope(a), g.join(b)
	if !p.ValidID(b.uid) {
		t.Fatal("invalid test fixture user")
	}
	denied := with(sb, obj{"client_msg_id": p.ID("before"), "text": "disabled while pending"})
	allowed := with(sa, obj{"client_msg_id": p.ID("after"), "text": "retry after recovery"})
	// Pause instead of restarting writers so the test does not implicitly
	// start Redis through the Compose dependency graph.
	compose(t, "pause", "message-writer")
	paused := true
	defer func() {
		if paused {
			compose(t, "unpause", "message-writer")
		}
	}()
	first := ticket(t, denied, b.do("EnqueueMessage", denied))
	second := ticket(t, allowed, a.do("EnqueueMessage", allowed))
	compose(t, "exec", "-T", "auth", "/service", "disable", b.uid)
	outage(t, "auth-redis", func() {
		compose(t, "unpause", "message-writer")
		paused = false
		a.expect("UNAVAILABLE", "GetSendResult", second)
		waitForPromQL(t, `sum(increase(qs_events_total{kind="write_queue_handle_failure"}[30s])) > 0
			and sum(increase(qs_events_total{kind="auth_redis_failure"}[30s])) > 0`)
	})
	eventually(t, func() bool { return a.request("ListSessions", nil).code == "OK" })
	good := finalResult(t, a, second)
	check(t, good["status"], "COMMITTED")
	check(t, good["seq"], 1)
	// The second commit cannot pass the first command in this conversation.
	compose(t, "exec", "-T", "auth", "/service", "enable", b.uid)
	b.expect("UNAUTHENTICATED", "ListSessions", nil)
	b = b.desktop()
	bad := finalResult(t, b, first)
	check(t, bad["status"], "FAILED")
	check(t, bad["failure_code"], "NOT_FOUND")
	check(t, bad["seq"], 0)
	check(t, one(t, b.do("PullTimeline", sb), "messages")["message_id"], good["message_id"])
}

func TestAsyncBrokerOutage(t *testing.T) {
	f := asyncDrill(t)
	a := f.register()
	g := a.create()
	s := g.scope(a)
	args := with(s, obj{"client_msg_id": p.ID("broker"), "text": "same request after recovery"})
	outage(t, "kafka", func() {
		// Allow the latest broker probe to expire before attempting a send.
		time.Sleep(4 * time.Second)
		a.expect("UNAVAILABLE", "EnqueueMessage", args)
		check(t, a.send(s, "synchronous while broker is down")["seq"], 1)
	})
	var ack obj
	eventually(t, func() bool {
		reply := a.request("EnqueueMessage", args)
		if reply.code != "OK" {
			return false
		}
		ack = ticket(t, args, reply.data)
		return true
	})
	check(t, finalResult(t, a, ack)["seq"], 2)
}

// Plain sends have no lookup dependency. Verify a row on the owning primary
// while the RPC process is still stopped, before querying it after recovery.
func TestAsyncStoreOutage(t *testing.T) {
	f := asyncDrill(t)
	a := f.register()
	g := a.create()
	args := with(g.scope(a), obj{"client_msg_id": p.ID("store"), "text": "without store RPC"})
	if !p.ValidID(g.id) {
		t.Fatal("invalid generated test conversation")
	}
	slot := messagestore.Slot(g.id)
	primary := fmt.Sprintf("mysql-ms%d", slot%2)
	query := fmt.Sprintf("SELECT COUNT(*) FROM messages_%02d WHERE cid='%s' AND client_id='%s'", (slot/2)%4, g.id, args["client_msg_id"])
	var lookup obj
	outage(t, "message-store", func() {
		lookup = ticket(t, args, a.do("EnqueueMessage", args))
		eventually(t, func() bool {
			count := compose(t, "exec", "-T", primary, "sh", "-ec",
				`test "$MS_ROLE" = primary && MYSQL_PWD="local-ms${MS_SHARD}-only" mysql -h127.0.0.1 -uqs_message_store "qs_message_store_${MS_SHARD}" -Nse "$1"`, "drill", query)
			return count == "1"
		})
	})
	eventually(t, func() bool {
		result := a.request("GetSendResult", lookup)
		return result.code == "OK" && result.data["status"] == "COMMITTED" && result.data["seq"] == "1"
	})
}

func waitForPromQL(t *testing.T, expression string) {
	t.Helper()
	until := time.Now().Add(100 * time.Second)
	for time.Now().Before(until) {
		resp, err := client.Get("http://127.0.0.1:19090/api/v1/query?query=" + url.QueryEscape(expression))
		if err != nil {
			t.Fatal(err)
		}
		var data struct {
			Status string
			Data   struct{ Result []json.RawMessage }
		}
		err = json.NewDecoder(resp.Body).Decode(&data)
		resp.Body.Close()
		if err != nil || data.Status != "success" {
			t.Fatalf("Prometheus query failed: %s", expression)
		}
		if len(data.Data.Result) > 0 {
			return
		}
		time.Sleep(2 * time.Second)
	}
	t.Fatalf("Prometheus condition timed out: %s", expression)
}

// Stop only the SQL thread in the disposable Compose shard selected by the
// conversation. Never promote a replica or direct business reads to it.
func TestAsyncReplicaOutage(t *testing.T) {
	f := asyncDrill(t)
	check(t, compose(t, "port", "prometheus", "9090"), "127.0.0.1:19090")
	a := f.register()
	g := a.create()
	shard := messagestore.Slot(g.id) % 2
	replica := fmt.Sprintf("mysql-ms%d-replica", shard)
	sql := func(query string) string {
		return compose(t, "exec", "-T", replica, "sh", "-ec",
			`test "$MS_ROLE" = replica && MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -Nse "$1"`, "drill", query)
	}
	check(t, sql("SELECT @@global.super_read_only AND @@global.read_only AND COUNT(*)=1 FROM performance_schema.replication_applier_status WHERE SERVICE_STATE='ON'"), "1")
	healthy := fmt.Sprintf(`qs_mysql_replica_healthy{shard="%d"} == 1`, shard)
	alert := fmt.Sprintf(`ALERTS{alertname="QingbookMessageReplicaUnhealthy",alertstate="firing",shard="%d"}`, shard)
	waitForPromQL(t, healthy)
	func() {
		defer sql("START REPLICA SQL_THREAD")
		sql("STOP REPLICA SQL_THREAD")
		args := with(g.scope(a), obj{"client_msg_id": p.ID("replica"), "text": "primary only"})
		lookup := ticket(t, args, a.do("EnqueueMessage", args))
		result := finalResult(t, a.viaGateway(1), lookup)
		check(t, result["status"], "COMMITTED")
		check(t, result["seq"], 1)
		check(t, one(t, a.do("PullTimeline", g.scope(a)), "messages")["message_id"], result["message_id"])
		waitForPromQL(t, fmt.Sprintf(`(qs_mysql_replica_sql_running{shard="%d"} == 0) and (qs_mysql_replica_gtid_caught_up == 0)`, shard))
		waitForPromQL(t, fmt.Sprintf(`qs_mysql_replica_healthy{shard="%d"} == 1`, 1-shard))
		waitForPromQL(t, alert)
		t.Logf("shard %d replication alert firing, primary read after commit succeeded", shard)
	}()
	waitForPromQL(t, "("+healthy+") and (qs_mysql_replica_gtid_caught_up == 1)")
	waitForPromQL(t, "absent("+alert+")")
	t.Log("replication caught up and alert cleared")
}

func TestAsyncPrimaryOutage(t *testing.T) {
	f := asyncDrill(t)
	check(t, compose(t, "port", "prometheus", "9090"), "127.0.0.1:19090")
	a := f.register()
	var groups [2]team
	for attempt := 0; attempt < 32 && (groups[0].id == "" || groups[1].id == ""); attempt++ {
		g := a.create()
		groups[messagestore.Slot(g.id)%2] = g
	}
	if groups[0].id == "" || groups[1].id == "" {
		t.Fatal("could not exercise both shards")
	}
	left, right := groups[0].scope(a), groups[1].scope(a)
	bad := with(left, obj{"client_msg_id": p.ID("paused"), "text": "retry on original primary"})
	good := with(right, obj{"client_msg_id": p.ID("live"), "text": "independent primary"})
	var lookup obj
	waitForPromQL(t, `qs_mysql_replica_healthy{shard="0"} == 1`)
	func() {
		const primary = "mysql-ms0"
		check(t, compose(t, "exec", "-T", primary, "printenv", "MS_ROLE"), "primary")
		defer compose(t, "start", primary)
		compose(t, "stop", "-t", "45", primary)
		waitForPromQL(t, `qs_mysql_primary_writable{shard="0"} == 0`)
		compose(t, "exec", "-T", "message-store", "/service", "health")
		lookup = ticket(t, bad, a.do("EnqueueMessage", bad))
		a.expect("UNAVAILABLE", "GetSendResult", lookup)
		second := ticket(t, good, a.do("EnqueueMessage", good))
		check(t, finalResult(t, a, second)["seq"], 1)
		check(t, a.send(right, "synchronous after asynchronous")["seq"], 2)
	}()
	waitForPromQL(t, `qs_mysql_primary_writable{shard="0"} == 1`)
	result := finalResult(t, a, lookup)
	check(t, result["status"], "COMMITTED")
	check(t, result["seq"], 1)
	check(t, a.do("SendMessage", bad)["message_id"], result["message_id"])
	check(t, len(items(a.do("PullTimeline", left), "messages")), 1)
	check(t, len(items(a.do("PullTimeline", right), "messages")), 2)
	waitForPromQL(t, `(qs_mysql_replica_healthy{shard="0"} == 1) and (qs_mysql_replica_gtid_caught_up == 1)`)
}
