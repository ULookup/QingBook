//go:build load

package tests

import (
	"fmt"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func loadNumber(t *testing.T, name string, def int) int {
	t.Helper()
	if value, ok := os.LookupEnv(name); ok {
		n, e := strconv.Atoi(value)
		if e != nil || n < 1 {
			t.Fatalf("%s must be a positive integer", name)
		}
		return n
	}
	return def
}

// Separate connection/fan-out work from the concurrent write benchmark. Every
// reader has its own account, session, subscription and download cursor.
func TestLoadFanout(t *testing.T) {
	if os.Getenv("QS_TEST_HTTP") == "" {
		t.Fatal("set QS_TEST_HTTP to an isolated gateway")
	}
	f := start(t, true)
	sender := f.register()
	group := sender.create()
	n := loadNumber(t, "QS_LOAD_READERS", 8)
	rounds := loadNumber(t, "QS_LOAD_ROUNDS", 1)
	if n >= 2000 {
		t.Fatal("reserve one group membership for the sender")
	}
	devices := make([]device, n)
	scopes := make([]obj, n)
	connections := make([]*websocket.Conn, n)
	scope := group.scope(sender)
	version := group.state(sender)["member_version"]
	for i := range devices {
		reader := f.register().viaGateway(i)
		devices[i] = reader
		request := reader.do("ChangeMember", operation(obj{"action": "apply", "conversation_id": group.id, "expected_version": version}))
		approved := sender.do("ChangeMember", operation(with(scope, obj{"action": "approve", "user_id": reader.uid, "expected_version": request["member_version"]})))
		version = approved["member_version"]
		for _, row := range items(approved, "members") {
			member := row.(obj)
			if member["user_id"] == reader.uid {
				scopes[i] = obj{"conversation_id": group.id, "membership_epoch": member["membership_epoch"]}
				break
			}
		}
		if scopes[i] == nil {
			t.Fatal("approved reader missing from group")
		}
		if (i+1)%250 == 0 {
			t.Logf("%d readers enrolled through public APIs", i+1)
		}
	}
	if n == 1999 {
		extra := f.register()
		extra.expect("GROUP_FULL", "ChangeMember", operation(obj{"action": "apply", "conversation_id": group.id, "expected_version": version}))
	}
	for i, reader := range devices {
		connections[i] = reader.socket(reader.url)
	}
	t.Logf("%d devices subscribed, starting %d rounds", n, rounds)
	// Bound the number of simultaneous HTTP requests even for a full group.
	requestAll := func(op string, args obj, verify func(obj)) {
		t.Helper()
		for start := 0; start < n; start += 12 {
			var calls []func() answer
			for i := start; i < min(n, start+12); i++ {
				calls = append(calls, func() answer { return devices[i].request(op, with(scopes[i], args)) })
			}
			for _, result := range race(calls...) {
				verify(requireOK(t, result))
			}
		}
	}
	elapsed := make([]time.Duration, rounds)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var commit obj
	for round := range rounds {
		if round > 0 {
			<-ticker.C
		}
		started := time.Now()
		commit = sender.send(scope, "群内提示与补拉")
		deadline := time.Now().Add(15 * time.Second)
		for _, ws := range connections {
			_ = ws.SetReadDeadline(deadline)
			for {
				h := awaitHint(t, ws, "conversation.changed")
				if h.Seq <= int64(round) {
					continue
				}
				check(t, h.CID, group.id)
				check(t, h.Seq, commit["seq"])
				break
			}
		}
		requestAll("PullTimeline", obj{"after_seq": round}, func(page obj) {
			check(t, one(t, page, "messages")["message_id"], commit["message_id"])
		})
		elapsed[round] = time.Since(started)
	}
	slices.Sort(elapsed)
	t.Attr("workload", fmt.Sprintf("readers=%d rounds=%d", n, rounds))
	t.Attr("p95_ns", strconv.FormatInt(elapsed[rounds*95/100].Nanoseconds(), 10))
	t.Logf("%d device hints and pulls, round p95 including downloads %v", n*rounds, elapsed[rounds*95/100])
	requestAll("ReportViewed", obj{"message_ids": []any{commit["message_id"]}}, func(v obj) {
		check(t, one(t, v, "ranges")["start"], commit["seq"])
	})
	missing := make(map[string]bool, n)
	for _, reader := range devices {
		missing[reader.uid] = true
	}
	query := with(scope, obj{"message_id": commit["message_id"], "limit": 100, "include_profiles": true})
	for {
		page := sender.do("GetReaders", query)
		check(t, page["count"], n)
		profiles := items(page, "profiles")
		check(t, len(profiles), len(items(page, "readers")))
		for i, id := range items(page, "readers") {
			check(t, profiles[i].(obj)["user_id"], id)
			if !missing[id.(string)] {
				t.Fatal("duplicate or unexpected reader")
			}
			delete(missing, id.(string))
		}
		if page["next"] == "" {
			break
		}
		query["cursor"] = page["next"]
	}
	check(t, len(missing), 0)
	t.Logf("verified %d distinct readers on the final message", n)
}

// This is a bounded end-to-end smoke load, not an estimate of peak capacity.
// Per-conversation sequences and complete catch-up are checked after the run.
func TestLoadWriteAndCatchup(t *testing.T) {
	runWriteLoad(t, false)
}

func TestAsyncLoadWriteAndCatchup(t *testing.T) {
	if os.Getenv("QS_TEST_ASYNC") != "1" {
		t.Skip("requires an isolated asynchronous stack")
	}
	runWriteLoad(t, true)
}

func runWriteLoad(t *testing.T, async bool) {
	if os.Getenv("QS_TEST_HTTP") == "" {
		t.Fatal("set QS_TEST_HTTP to an isolated gateway")
	}
	f := start(t, true)
	workers := loadNumber(t, "QS_LOAD_WORKERS", 16)
	conversations := loadNumber(t, "QS_LOAD_CONVERSATIONS", 4)
	senders := loadNumber(t, "QS_LOAD_SENDERS", 1)
	n := loadNumber(t, "QS_LOAD_MESSAGES", 400)
	if senders >= 2000 || n/conversations < senders {
		t.Fatal("reserve one reader and cover every sender in every conversation")
	}
	authors := make([]device, senders)
	for i := range authors {
		authors[i] = f.register()
	}
	reader := f.register()
	operation, outcome := "SendMessage", "commits"
	if async {
		operation, outcome = "EnqueueMessage", "acceptances"
	}
	writers := make([]obj, senders*conversations)
	var readers []obj
	for i := range conversations {
		team := authors[0].create()
		readers = append(readers, team.join(reader))
		writers[i] = team.scope(authors[0])
		for j := 1; j < senders; j++ {
			writers[j*conversations+i] = team.join(authors[j])
		}
	}
	type result struct {
		index    int
		answer   answer
		duration time.Duration
	}
	results := make(chan result, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for worker := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for index := worker; index < n; index += workers {
				author := authors[index/conversations%senders]
				args := with(writers[index%len(writers)], obj{"client_msg_id": fmt.Sprint("load-", index), "text": fmt.Sprint("服务端发送与补拉校验-", index)})
				before := time.Now()
				response := author.viaGateway(worker).request(operation, args)
				results <- result{index, response, time.Since(before)}
			}
		}()
	}
	started := time.Now()
	close(start)
	wg.Wait()
	duration := time.Since(started)
	close(results)
	latencies := make([]time.Duration, 0, n)
	seen := make(map[string]bool, n)
	receipts := make([]obj, len(writers))
	for r := range results {
		m := requireOK(t, r.answer)
		group := r.index % conversations
		if async {
			pos := r.index % len(writers)
			receipts[pos] = ticket(t, with(writers[pos], obj{"client_msg_id": fmt.Sprint("load-", r.index)}), m)
		} else {
			check(t, m["status"], "COMMITTED")
			id := fmt.Sprintf("%d/%v", group, m["seq"])
			if seen[id] {
				t.Fatal("duplicate seq", id)
			}
			seen[id] = true
		}
		latencies = append(latencies, r.duration)
	}
	slices.Sort(latencies)
	t.Logf("%d %s across %d groups with %d senders and %d workers in %v (%.1f/s), HTTP p50 %v p95 %v p99 %v", n, outcome, conversations, senders, workers, duration, float64(n)/duration.Seconds(), latencies[n/2], latencies[n*95/100], latencies[n*99/100])
	if async {
		// A high acceptance rate can hide a slow writer. Poll the primary
		// high-water marks until every message is visible to a second account.
		pending := make(map[int]int, conversations)
		for i := range readers {
			pending[i] = 1 + (n-1-i)/conversations
		}
		deadline := time.Now().Add(5 * time.Minute)
		for len(pending) > 0 {
			for i, want := range pending {
				page := reader.do("PullTimeline", with(readers[i], obj{"limit": 1}))
				if page["through_seq"] == strconv.Itoa(want) {
					delete(pending, i)
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("missing durable messages in %d groups", len(pending))
			}
			if len(pending) > 0 {
				time.Sleep(200 * time.Millisecond)
			}
		}
		total := time.Since(started)
		t.Logf("all %d visible in %v (%.1f/s), observed %v after last ACK including response checks and polling", n, total, float64(n)/total.Seconds(), total-duration)
		for i, lookup := range receipts {
			check(t, authors[i/conversations].do("GetSendResult", lookup)["status"], "COMMITTED")
		}
	}
	catchup := time.Now()
	received := 0
	expected := make(map[string]int, n)
	for i := range n {
		expected[fmt.Sprint("服务端发送与补拉校验-", i)] = i
	}
	for i, scope := range readers {
		after := 0
		for {
			page := reader.do("PullTimeline", with(scope, obj{"after_seq": after, "limit": 100}))
			for _, v := range items(page, "messages") {
				after++
				received++
				row := v.(obj)
				check(t, row["seq"], after)
				text := row["text"].(string)
				index, ok := expected[text]
				if !ok || index%conversations != i || row["sender_id"] != authors[index/conversations%senders].uid {
					t.Fatal("duplicate, corrupted or misrouted message")
				}
				delete(expected, text)
			}
			check(t, page["scanned_through"], after)
			if !page["has_more"].(bool) {
				break
			}
		}
	}
	check(t, n, received)
	check(t, len(expected), 0)
	t.Logf("pulled %d messages in %v", received, time.Since(catchup))
}
