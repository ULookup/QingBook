//go:build load

package tests

import (
	"bufio"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type overviewGroup struct {
	writer, reader obj
	seen           []bool
	lastID, text   string
	window         map[int]overviewMessage
}

type overviewMessage struct{ id, body string }

// Concurrent commits can arrive in any order. Use the sequence actually
// assigned by the server both for the preview and for isolated read points.
func seedOverview(t *testing.T, sender, reader device, groups []overviewGroup, messages, points, parallel int) {
	t.Helper()
	for i := range groups {
		g := sender.create()
		groups[i] = overviewGroup{writer: g.scope(sender), reader: g.join(reader), seen: make([]bool, messages+1)}
	}
	viewed := make([]string, points)
	total := messages * len(groups)
	text := func(i int) string { return fmt.Sprintf("列表预览-%d", i) }
	for start := 0; start < total; start += parallel {
		var calls []func() answer
		for i := start; i < min(total, start+parallel); i++ {
			args := with(groups[i%len(groups)].writer, obj{"client_msg_id": fmt.Sprint("overview-", i), "type": "text", "text": text(i)})
			calls = append(calls, func() answer { return sender.viaGateway(i).request("SendMessage", args) })
		}
		for offset, result := range race(calls...) {
			i := start + offset
			g := &groups[i%len(groups)]
			m := requireOK(t, result)
			check(t, m["status"], "COMMITTED")
			seq, err := strconv.Atoi(m["seq"].(string))
			id, _ := m["message_id"].(string)
			if err != nil || seq <= 0 || seq > messages || g.seen[seq] || id == "" {
				t.Fatalf("invalid or duplicate commit at %d, seq %v", i, m["seq"])
			}
			g.seen[seq] = true
			if len(groups) == 1 && (seq <= 100 || seq > messages-100) {
				if g.window == nil {
					g.window = make(map[int]overviewMessage)
				}
				g.window[seq] = overviewMessage{id, text(i)}
			}
			if seq == messages {
				g.lastID, g.text = id, text(i)
			}
			if seq%2 == 0 && seq <= points*2 {
				viewed[seq/2-1] = id
			}
		}
	}
	for ids := range slices.Chunk(viewed, 100) {
		reader.do("ReportViewed", with(groups[0].reader, obj{"message_ids": ids}))
	}
}

type overviewWork struct {
	reader device
	first  overviewGroup
	verify func(answer)
}

func prepareOverview(t *testing.T, f *fixture, chats, limit, messages, points, seeders int) *overviewWork {
	t.Helper()
	sender, reader := f.register(), f.register()
	groups := make([]overviewGroup, chats)
	seedOverview(t, sender, reader, groups, messages, points, seeders)
	want := make(map[string]overviewGroup, chats)
	var ids []string
	for _, g := range groups {
		cid := g.reader["conversation_id"].(string)
		want[cid] = g
		ids = append(ids, cid)
	}
	slices.Sort(ids)
	next := ""
	if limit < chats {
		next = ids[limit-1]
	}
	verify := func(a answer) {
		t.Helper()
		page := requireOK(t, a)
		check(t, page["next"], next)
		rows := items(page, "conversations")
		check(t, len(rows), limit)
		seen := make(map[string]bool, limit)
		for _, row := range rows {
			item := row.(obj)
			grant, head, last := item["grant"].(obj), item["head"].(obj), item["last"].(obj)
			cid := grant["conversation_id"].(string)
			g, ok := want[cid]
			if !ok || seen[cid] || cid > ids[limit-1] {
				t.Fatalf("unexpected or duplicate conversation %s", cid)
			}
			seen[cid] = true
			check(t, grant["membership_epoch"], g.reader["membership_epoch"])
			check(t, head["conversation_id"], cid)
			check(t, head["seq"], messages)
			check(t, item["unread"], messages-points)
			check(t, item["preview_retryable"], false)
			check(t, last["seq"], messages)
			check(t, last["message_id"], g.lastID)
			check(t, last["sender_id"], sender.uid)
			check(t, last["text"], g.text)
			check(t, last["client_msg_id"], "")
		}
	}
	return &overviewWork{reader, groups[0], verify}
}

// Use an isolated stack. Defaults exercise 50 nonempty groups on one page.
// For the fragmented history case use QS_OVERVIEW_CHATS=1,
// QS_OVERVIEW_MESSAGES=20000 and QS_OVERVIEW_POINTS=199.
func TestPerformanceOverview(t *testing.T) {
	if os.Getenv("QS_TEST_HTTP") == "" {
		t.Skip("set QS_TEST_HTTP to an isolated gateway")
	}
	chats := loadNumber(t, "QS_OVERVIEW_CHATS", 50)
	limit := loadNumber(t, "QS_OVERVIEW_LIMIT", min(50, chats))
	messages := loadNumber(t, "QS_OVERVIEW_MESSAGES", 100)
	parallel := loadNumber(t, "QS_OVERVIEW_PARALLEL", 8)
	requests := loadNumber(t, "QS_OVERVIEW_REQUESTS", 96)
	seeders := loadNumber(t, "QS_OVERVIEW_SEEDERS", 16)
	pause := burstDuration(t, "QS_OVERVIEW_PAUSE", 0)
	points := 0
	if os.Getenv("QS_OVERVIEW_POINTS") != "0" {
		points = loadNumber(t, "QS_OVERVIEW_POINTS", 0)
	}
	if limit > min(100, chats) || parallel > requests {
		t.Fatal("use a page of up to 100 groups and at least one sample per worker")
	}
	if points > 0 && (chats != 1 || points > (messages-1)/2) {
		t.Fatal("isolated read points require a single group with at least 2*points+1 messages")
	}
	if os.Getenv("QS_OVERVIEW_PAGES") == "1" && (chats != 1 || messages < 100) {
		t.Fatal("hot page comparisons require one group and at least 100 messages")
	}
	work := prepareOverview(t, start(t, true), chats, limit, messages, points, seeders)
	reader, verify := work.reader, work.verify
	args := obj{"limit": limit}
	for i := range 4 {
		start := time.Now()
		a := reader.viaGateway(i).request("SyncOverview", args)
		d := time.Since(start)
		verify(a)
		t.Logf("warmup %d, %v", i+1, d)
	}
	t.Logf("warmup complete, groups=%d limit=%d messages/group=%d isolated reads=%d pause=%v", chats, limit, messages, points, pause)
	time.Sleep(pause)

	metrics := strings.FieldsFunc(os.Getenv("QS_OVERVIEW_METRICS"), func(r rune) bool { return r == ',' || r == ' ' })
	before := overviewMetrics(t, metrics)
	results := make([]answer, requests)
	elapsed := make([]time.Duration, requests)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range parallel {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d := reader.viaGateway(i)
			<-start
			for j := i; j < requests; j += parallel {
				before := time.Now()
				results[j] = d.request("SyncOverview", args)
				elapsed[j] = time.Since(before)
			}
		}()
	}
	begin := time.Now()
	close(start)
	wg.Wait()
	end := time.Now()
	after := overviewMetrics(t, metrics)
	if len(metrics) > 0 {
		var rpc, hits int64
		for i, counters := range after {
			if before[i].started != counters.started || counters.rpc < before[i].rpc || counters.hits < before[i].hits {
				t.Fatal("scrape target restarted or reset during measurement")
			}
			rpc += counters.rpc - before[i].rpc
			hits += counters.hits - before[i].hits
		}
		t.Logf("nested RPCs=%d, per page=%.2f, summary cache hits=%d/%d", rpc, float64(rpc)/float64(requests), hits, requests*limit)
	}
	var sum time.Duration
	for i, a := range results {
		verify(a)
		sum += elapsed[i]
	}
	slices.Sort(elapsed)
	pct := func(p int) time.Duration { return elapsed[(requests*p-1)/100] }
	t.Attr("workload", fmt.Sprintf("chats=%d limit=%d messages=%d points=%d requests=%d parallel=%d", chats, limit, messages, points, requests, parallel))
	t.Attr("p95_ns", strconv.FormatInt(pct(95).Nanoseconds(), 10))
	t.Logf("SyncOverview %s to %s, %d requests, %d workers, %.2f pages/s, mean %v, p50 %v, p95 %v, p99 %v, max %v",
		begin.UTC().Format(time.RFC3339Nano), end.UTC().Format(time.RFC3339Nano), requests, parallel, float64(requests)/end.Sub(begin).Seconds(),
		sum/time.Duration(requests), pct(50), pct(95), pct(99), elapsed[requests-1])
	if os.Getenv("QS_OVERVIEW_PAGES") == "1" {
		work.hotPages(t, messages)
	}
}

// Reuse the freshly seeded timeline. Verify both ends of the history,
// including exact message bodies and the absence of sender-only keys.
func (w *overviewWork) hotPages(t *testing.T, messages int) {
	for _, size := range []int{1, 25, 100} {
		for _, operation := range []string{"PullTimeline", "GetHistory"} {
			args := with(w.first.reader, obj{"limit": size})
			start := 1
			if operation == "GetHistory" {
				start = messages - size + 1
			}
			var elapsed []time.Duration
			for i := -4; i < 100; i++ {
				begin := time.Now()
				r := w.reader.viaGateway(i+4).request(operation, args)
				d := time.Since(begin)
				page := requireOK(t, r)
				check(t, page["through_seq"], messages)
				rows := items(page, "messages")
				check(t, len(rows), size)
				for offset, row := range rows {
					it := row.(obj)
					seq := start + offset
					want := w.first.window[seq]
					check(t, it["seq"], seq)
					check(t, it["message_id"], want.id)
					check(t, it["text"], want.body)
					check(t, it["client_msg_id"], "")
				}
				if i >= 0 {
					elapsed = append(elapsed, d)
				}
			}
			slices.Sort(elapsed)
			t.Logf("hot page %s size=%d n=%d p50=%v p95=%v p99=%v", operation, size, len(elapsed), burstPercentile(elapsed, 50), burstPercentile(elapsed, 95), burstPercentile(elapsed, 99))
		}
	}
}

// Match the baseline's independent reader. Keep absolute launch deadlines
// so a slow page does not reduce the offered write rate or hide lateness.
type concurrentOverview struct {
	work          *overviewWork
	results       [80]answer
	elapsed, late [80]time.Duration
	done          chan struct{}
}

func (c *concurrentOverview) run(start time.Time) {
	defer close(c.done)
	var workers sync.WaitGroup
	for j := range 8 {
		workers.Go(func() {
			d := c.work.reader.viaGateway(j)
			for i := j; i < len(c.results); i += 8 {
				planned := start.Add(2*time.Second + time.Duration(i)*500*time.Millisecond)
				time.Sleep(time.Until(planned))
				at := time.Now()
				c.late[i] = at.Sub(planned)
				c.results[i] = d.request("SyncOverview", obj{"limit": 50})
				c.elapsed[i] = time.Since(at)
			}
		})
	}
	workers.Wait()
}

func (c *concurrentOverview) verify(t *testing.T) {
	t.Helper()
	<-c.done
	for _, r := range c.results {
		c.work.verify(r)
	}
	slices.Sort(c.elapsed[:])
	slices.Sort(c.late[:])
	t.Logf("concurrent SyncOverview 100 groups x 100 messages, 50 rows/page, 80 requests, 2 pages/s p50=%v p95=%v p99=%v schedule_late_p95=%v",
		burstPercentile(c.elapsed[:], 50), burstPercentile(c.elapsed[:], 95), burstPercentile(c.elapsed[:], 99), burstPercentile(c.late[:], 95))
}

// Scrape the client counters at Conversation and Receipt. Gateway dispatch
// and authentication are excluded, matching the baseline's nested RPCs.
type overviewCounts struct {
	started   float64
	rpc, hits int64
}

func overviewMetrics(t *testing.T, urls []string) []overviewCounts {
	t.Helper()
	out := make([]overviewCounts, len(urls))
	for i, endpoint := range urls {
		res, err := client.Get(endpoint)
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != http.StatusOK {
			res.Body.Close()
			t.Fatalf("overview metrics returned %s", res.Status)
		}
		scanner := bufio.NewScanner(res.Body)
		for scanner.Scan() {
			name, value, _ := strings.Cut(scanner.Text(), " ")
			var dest *int64
			switch {
			case name == "process_start_time_seconds":
				out[i].started, err = strconv.ParseFloat(value, 64)
			case name == `qs_events_total{kind="overview_summary_hits"}`:
				dest = &out[i].hits
			case strings.HasPrefix(name, "qs_rpc_client_requests_total{"):
				dest = &out[i].rpc
			}
			if dest != nil {
				var n float64
				n, err = strconv.ParseFloat(value, 64)
				*dest += int64(n)
			}
			if err != nil {
				break
			}
		}
		res.Body.Close()
		if err != nil || scanner.Err() != nil || out[i].started <= 0 {
			t.Fatalf("invalid overview metrics, parse=%v scan=%v", err, scanner.Err())
		}
	}
	return out
}
