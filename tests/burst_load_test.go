//go:build load

package tests

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"qingbook/internal/events"
)

type burstReader struct {
	device
	scope      obj
	ws         *websocket.Conn
	handshake  time.Duration
	arrivals   []time.Time
	duplicates int
	err        error
}

func (r *burstReader) open(ctx context.Context, started time.Time) error {
	addr := "ws" + strings.TrimPrefix(r.url, "http") + "/ws"
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, addr, http.Header{"Authorization": {"Bearer " + r.token}})
	if err != nil {
		return err
	}
	r.ws = conn
	deadline, _ := ctx.Deadline()
	_ = conn.SetReadDeadline(deadline)
	var ready events.Hint
	if err = conn.ReadJSON(&ready); err != nil {
		return err
	}
	if ready.Kind != "sync.required" {
		return fmt.Errorf("expected sync.required, got %q", ready.Kind)
	}
	r.handshake = time.Since(started)
	return conn.SetReadDeadline(time.Time{})
}

// One reader per socket. Don't start a clock on the first HTTP response:
// a socket can receive its hint before the sender has finished reading that response.
func (r *burstReader) listen(cid string, after int) error {
	for {
		var hint events.Hint
		if err := r.ws.ReadJSON(&hint); err != nil {
			return err
		}
		now := time.Now()
		if hint.Kind != "conversation.changed" {
			continue
		}
		if hint.CID != cid || hint.Seq < 1 || hint.Seq > int64(after+len(r.arrivals)) || hint.Parent != "" {
			return fmt.Errorf("misrouted or invalid hint at seq %d", hint.Seq)
		}
		if hint.Seq <= int64(after) {
			continue
		}
		index := int(hint.Seq) - after - 1
		if !r.arrivals[index].IsZero() {
			r.duplicates++
			continue
		}
		r.arrivals[index] = now
		if index == len(r.arrivals)-1 {
			return nil
		}
	}
}

// Nearest rank, including small samples such as the 20 sender requests.
func burstPercentile(sorted []time.Duration, p int) time.Duration {
	return sorted[(len(sorted)*p-1)/100]
}

func burstDuration(t *testing.T, key string, def time.Duration) time.Duration {
	t.Helper()
	value, ok := os.LookupEnv(key)
	if !ok {
		return def
	}
	d, err := time.ParseDuration(value)
	if err != nil || d < 0 {
		t.Fatalf("%s must be a nonnegative duration", key)
	}
	return d
}

// Counter deltas distinguish batching at Push, gateway queue merges and
// session RPCs. Use direct instance URLs on a dedicated stack only.
type burstCounts struct {
	started float64
	events  map[string]int64
}

func burstScrape(t *testing.T, endpoint string, gateway bool) burstCounts {
	t.Helper()
	resp, err := client.Get(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("metrics HTTP %d", resp.StatusCode)
	}
	out := burstCounts{events: make(map[string]int64)}
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		name, raw, _ := strings.Cut(scanner.Text(), " ")
		if name == "process_start_time_seconds" {
			out.started, err = strconv.ParseFloat(raw, 64)
			if err != nil {
				t.Fatal(err)
			}
			continue
		}
		label, ok := strings.CutPrefix(name, `qs_events_total{kind="`)
		if !ok {
			continue
		}
		label, ok = strings.CutSuffix(label, `"}`)
		if !ok {
			continue
		}
		value, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			t.Fatal(err)
		}
		out.events[label] = int64(value)
	}
	if scanner.Err() != nil || out.started == 0 || gateway && out.events["ws_connected"] == 0 {
		t.Fatalf("missing process or gateway metrics, scan error %v", scanner.Err())
	}
	return out
}

func burstSample(t *testing.T) func() {
	t.Helper()
	before := make(map[string]burstCounts)
	for _, key := range []string{"QS_BURST_METRICS", "QS_BURST_PUSH_METRICS"} {
		for endpoint := range strings.SplitSeq(os.Getenv(key), ",") {
			if endpoint = strings.TrimSpace(endpoint); endpoint != "" {
				before[endpoint] = burstScrape(t, endpoint, key == "QS_BURST_METRICS")
			}
		}
	}
	return func() {
		if len(before) == 0 {
			return
		}
		delta := make(map[string]int64)
		for endpoint, b := range before {
			a := burstScrape(t, endpoint, false)
			if a.started != b.started {
				t.Fatal("target restarted during burst")
			}
			for _, k := range []string{"ws_hint_merged", "gateway_validation_batch", "gateway_validation_tokens", "nats_batch_publish", "nats_batch_recipients", "nats_publish"} {
				if a.events[k] < b.events[k] {
					t.Fatal("burst counters reset")
				}
				delta[k] += a.events[k] - b.events[k]
			}
		}
		if os.Getenv("QS_BURST_METRICS") != "" {
			t.Logf("gateway ws_hint_merged=%d batch_validations=%d batched_tokens=%d", delta["ws_hint_merged"], delta["gateway_validation_batch"], delta["gateway_validation_tokens"])
		}
		if os.Getenv("QS_BURST_PUSH_METRICS") != "" {
			t.Logf("push nats_batch_publish=%d nats_batch_recipients=%d nats_publish=%d", delta["nats_batch_publish"], delta["nats_batch_recipients"], delta["nats_publish"])
		}
	}
}

func enrollBurst(t *testing.T, n int) (team, obj, []burstReader) {
	t.Helper()
	f := start(t, true)
	sender := f.register()
	group := sender.create()
	scope := group.scope(sender)
	version := group.state(sender)["member_version"]
	readers := make([]burstReader, n)
	for i := range readers {
		d := f.register().viaGateway(i)
		application := d.do("ChangeMember", operation(obj{"action": "apply", "conversation_id": group.id, "expected_version": version}))
		approved := sender.do("ChangeMember", operation(with(scope, obj{"action": "approve", "user_id": d.uid, "expected_version": application["member_version"]})))
		version = approved["member_version"]
		for _, v := range items(approved, "members") {
			member := v.(obj)
			if member["user_id"] == d.uid {
				readers[i] = burstReader{device: d, scope: obj{"conversation_id": group.id, "membership_epoch": member["membership_epoch"]}}
				break
			}
		}
		if readers[i].scope == nil {
			t.Fatalf("reader %d missing from approved members", i)
		}
		if (i+1)%250 == 0 {
			t.Logf("enrolled %d recipients via public APIs", i+1)
		}
	}
	return group, scope, readers
}

func dialBurst(t *testing.T, group team, readers []burstReader, after int) <-chan struct{} {
	t.Helper()
	n := len(readers)
	var wg sync.WaitGroup
	// On a failed send or a timeout, close readers before waiting for them.
	t.Cleanup(func() {
		for i := range readers {
			if readers[i].ws != nil {
				_ = readers[i].ws.Close()
			}
		}
		wg.Wait()
	})
	open, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	begin := make(chan struct{})
	var started time.Time
	for i := range readers {
		wg.Go(func() {
			<-begin
			readers[i].err = readers[i].open(open, started)
		})
	}
	started = time.Now()
	close(begin)
	wg.Wait()
	cancel()
	handshakeTime := time.Since(started)
	var handshakes []time.Duration
	for i := range readers {
		r := &readers[i]
		if r.err != nil {
			if i-len(handshakes) < 3 {
				t.Logf("reader %d handshake failed: %v", i, r.err)
			}
			continue
		}
		handshakes = append(handshakes, r.handshake)
	}
	if len(handshakes) != n {
		t.Fatalf("%d/%d devices established a socket and received sync.required", len(handshakes), n)
	}
	slices.Sort(handshakes)
	t.Logf("concurrent handshakes=%d wall=%v p95=%v p99=%v", n, handshakeTime, burstPercentile(handshakes, 95), burstPercentile(handshakes, 99))
	for i := range readers {
		wg.Go(func() { readers[i].err = readers[i].listen(group.id, after) })
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	return done
}

func burstText(i int) string { return fmt.Sprintf("群聊连续发送-%d", i+1) }

func burstRequests(t *testing.T, readers []burstReader, op string, args obj, verify func(obj)) {
	t.Helper()
	elapsed := make([]time.Duration, len(readers))
	started := time.Now()
	for start := 0; start < len(readers); start += 48 {
		var calls []func() answer
		for i := start; i < min(len(readers), start+48); i++ {
			calls = append(calls, func() answer {
				r := &readers[i]
				before := time.Now()
				reply := r.request(op, with(r.scope, args))
				elapsed[i] = time.Since(before)
				return reply
			})
		}
		for _, reply := range race(calls...) {
			verify(requireOK(t, reply))
		}
	}
	wall := time.Since(started)
	slices.Sort(elapsed)
	t.Logf("%s requests=%d concurrency<=48 wall=%v per-request p95=%v", op, len(readers), wall, burstPercentile(elapsed, 95))
}

func verifyBurst(t *testing.T, sender device, scope obj, readers []burstReader, mids []string, after int) {
	t.Helper()
	n, rounds := len(readers), len(mids)
	// Keep pulls and read receipts separate from the timed hint path.
	burstRequests(t, readers, "PullTimeline", obj{"after_seq": after, "limit": rounds}, func(page obj) {
		check(t, page["through_seq"], after+rounds)
		check(t, page["scanned_through"], after+rounds)
		check(t, page["has_more"], false)
		rows := items(page, "messages")
		check(t, len(rows), rounds)
		for j, v := range rows {
			row := v.(obj)
			check(t, row["seq"], after+j+1)
			check(t, row["message_id"], mids[j])
			check(t, row["sender_id"], sender.uid)
			check(t, row["text"], burstText(j))
		}
	})
	burstRequests(t, readers, "ReportViewed", obj{"message_ids": mids}, func(result obj) {
		span := one(t, result, "ranges")
		check(t, span["start"], after+1)
		check(t, span["end"], after+rounds)
	})
	for _, mid := range slices.Compact([]string{mids[0], mids[rounds-1]}) {
		pending := make(map[string]bool, n)
		for _, r := range readers {
			pending[r.uid] = true
		}
		cursor := ""
		for {
			page := sender.do("GetReaders", with(scope, obj{"message_id": mid, "limit": 100, "cursor": cursor}))
			check(t, page["count"], n)
			rows := items(page, "readers")
			if len(rows) == 0 {
				t.Fatal("empty reader snapshot page")
			}
			for _, uid := range rows {
				id := uid.(string)
				if !pending[id] {
					t.Fatal("unknown or duplicate reader")
				}
				delete(pending, id)
			}
			cursor = page["next"].(string)
			if cursor == "" {
				break
			}
		}
		check(t, len(pending), 0)
	}
	t.Logf("verified %d messages and read receipts, first/last GetReaders counts=%d", n*rounds, n)
}

func TestPerformanceBurst(t *testing.T) {
	if os.Getenv("QS_TEST_HTTP") == "" || os.Getenv("QS_TEST_HTTP2") == "" || os.Getenv("QS_TEST_HTTP") == os.Getenv("QS_TEST_HTTP2") {
		t.Skip("requires two distinct isolated QS_TEST_HTTP and QS_TEST_HTTP2 gateways")
	}
	n := loadNumber(t, "QS_LOAD_READERS", 1999)
	rounds := loadNumber(t, "QS_LOAD_ROUNDS", 20)
	interval := burstDuration(t, "QS_BURST_INTERVAL", 200*time.Millisecond)
	idle := burstDuration(t, "QS_BURST_IDLE", 25*time.Second)
	if n > 1999 || rounds > 100 {
		t.Fatal("use at most 1,999 recipients and 100 messages for one complete catch-up page")
	}
	group, scope, members := enrollBurst(t, n)
	runBurst(t, group, scope, members, 0, rounds, interval, idle)
	if os.Getenv("QS_BURST_SWEEP") == "1" {
		// Keep group size constant while varying online devices. The first
		// pass retains the original 1..20 sequence for the burst baseline.
		after := rounds
		for _, online := range []int{8, 128, 512, 1999} {
			if online > n {
				break
			}
			runBurst(t, group, scope, members[:online], after, 1, interval, idle)
			after++
		}
	}
}

func runBurst(t *testing.T, group team, scope obj, members []burstReader, after, rounds int, interval, idle time.Duration) {
	t.Helper()
	readers := slices.Clone(members)
	n := len(readers)
	for i := range readers {
		readers[i].arrivals = make([]time.Time, rounds)
	}
	done := dialBurst(t, group, readers, after)
	defer func() {
		for i := range readers {
			_ = readers[i].ws.Close()
		}
	}()
	time.Sleep(idle)
	observe := burstSample(t)

	begins := make([]time.Time, rounds)
	sendLatencies := make([]time.Duration, rounds)
	mids := make([]string, rounds)
	seen := make(map[string]bool, rounds)
	for i := range rounds {
		if i > 0 {
			time.Sleep(time.Until(begins[i-1].Add(interval)))
		}
		begins[i] = time.Now()
		commit := group.owner.send(scope, burstText(i))
		sendLatencies[i] = time.Since(begins[i])
		check(t, commit["status"], "COMMITTED")
		check(t, commit["seq"], after+i+1)
		mid, _ := commit["message_id"].(string)
		if mid == "" || seen[mid] {
			t.Fatalf("missing or duplicate message ID at seq %d", i+1)
		}
		seen[mid] = true
		mids[i] = mid
	}
	sendWall := time.Since(begins[0])
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		for i := range readers {
			_ = readers[i].ws.Close()
		}
		<-done
	}
	observe()

	arrivals := make([]time.Duration, 0, n*rounds)
	final := make([]time.Duration, 0, n)
	duplicates := 0
	for i := range readers {
		r := &readers[i]
		if r.err != nil && i-len(final) < 3 {
			t.Logf("reader %d disconnected or timed out before final hint: %v", i, r.err)
		}
		duplicates += r.duplicates
		for j, received := range r.arrivals {
			if received.IsZero() {
				continue
			}
			elapsed := received.Sub(begins[j])
			if elapsed < 0 {
				t.Fatalf("device %d received seq %d before it was sent", i, j+1)
			}
			arrivals = append(arrivals, elapsed)
			if j == rounds-1 {
				final = append(final, elapsed)
			}
		}
	}
	slices.Sort(sendLatencies)
	t.Logf("messages=%d interval=%v HTTP wall=%v p95=%v", rounds, interval, sendWall, burstPercentile(sendLatencies, 95))
	t.Logf("final seq=%d reached %d/%d, unique hints=%d, duplicate hints=%d, coalesced or unobserved intermediates=%d", after+rounds, len(final), n, len(arrivals), duplicates, n*(rounds-1)-(len(arrivals)-len(final)))
	if len(final) != n {
		t.Fatalf("%d recipients missed the final hint", n-len(final))
	}
	slices.Sort(arrivals)
	slices.Sort(final)
	if after == 0 {
		t.Attr("workload", fmt.Sprintf("readers=%d rounds=%d interval=%s", n, rounds, interval))
		t.Attr("p95_ns", strconv.FormatInt(burstPercentile(final, 95).Nanoseconds(), 10))
	}
	t.Logf("send-to-socket p95=%v p99=%v max=%v, final seq p95=%v max=%v", burstPercentile(arrivals, 95), burstPercentile(arrivals, 99), arrivals[len(arrivals)-1], burstPercentile(final, 95), final[n-1])

	verifyBurst(t, group.owner, scope, readers, mids, after)
}
