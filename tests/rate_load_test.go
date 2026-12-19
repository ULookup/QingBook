//go:build load

package tests

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"qingbook/internal/events"
	messagestore "qingbook/internal/services/message-store"
)

// Run against an isolated asynchronous stack. Supply the /metrics URLs of
// all writer replicas to measure commit throughput and latency. Without
// those URLs the endpoint is an independent reader's first covering WS hint.
func TestPerformanceRate(t *testing.T) {
	f := asyncStack(t)
	cfg := rateConfig{
		rate:       loadNumber(t, "QS_RATE_PER_SEC", 360),
		duration:   rateDuration(t, "QS_RATE_DURATION", 90*time.Second),
		timeout:    rateDuration(t, "QS_RATE_TIMEOUT", 2*time.Minute),
		workers:    loadNumber(t, "QS_RATE_WORKERS", 192),
		groups:     loadNumber(t, "QS_RATE_GROUPS", 1),
		senders:    loadNumber(t, "QS_RATE_SENDERS", 8),
		partitions: loadNumber(t, "QS_RATE_PARTITIONS", 8),
		shards:     loadNumber(t, "QS_RATE_SHARDS", 8),
		mode:       os.Getenv("QS_RATE_DISTRIBUTION"),
	}
	if cfg.mode == "" {
		cfg.mode = "balanced"
	}
	if cfg.mode != "balanced" && cfg.mode != "random" && cfg.mode != "mixed" {
		t.Fatal("QS_RATE_DISTRIBUTION must be balanced, random or mixed")
	}
	if cfg.senders >= 2000 || cfg.rate > 1000000 || cfg.duration > 24*time.Hour || cfg.partitions > 1024 || cfg.shards > messagestore.MaxShardCount {
		t.Fatal("invalid rate, duration, group size or routing layout")
	}
	total := int(cfg.duration/time.Second)*cfg.rate + int(cfg.duration%time.Second*time.Duration(cfg.rate)/time.Second)
	if total < cfg.groups || total > 2000000 {
		t.Fatal("schedule at least one message per group and at most 2 million messages")
	}
	if cfg.mode == "mixed" {
		cfg.hot = loadNumber(t, "QS_RATE_HOT_PERCENT", 80)
		if cfg.hot > 99 || cfg.groups < 2 || cfg.hotCount(total) == 0 || total-cfg.hotCount(total) < cfg.groups-1 {
			t.Fatal("mixed needs two or more groups, QS_RATE_HOT_PERCENT in 1..99 and at least one send per group")
		}
	}
	writers := strings.FieldsFunc(os.Getenv("QS_RATE_WRITER_METRICS"), func(r rune) bool { return r == ',' || r == ' ' })
	var pages *concurrentOverview
	if os.Getenv("QS_RATE_OVERVIEW") == "1" {
		if cfg.duration < 42*time.Second {
			t.Fatal("concurrent overview needs at least 42 seconds of writes")
		}
		work := prepareOverview(t, f, 100, 50, 100, 0, loadNumber(t, "QS_OVERVIEW_SEEDERS", 16))
		for i := range 4 {
			work.verify(work.reader.viaGateway(i).request("SyncOverview", obj{"limit": 50}))
		}
		pages = &concurrentOverview{work: work, done: make(chan struct{})}
	}
	groups, senders, reader := cfg.setup(t, f)
	var before []rateCounters
	var hints <-chan rateHint
	if len(writers) > 0 {
		before = scrapeRate(t, writers)
	} else {
		hints = watchRateHints(t, reader, total)
	}

	results := make([]rateRequest, total)
	start, finish, peak := cfg.dispatch(results, groups, senders, pages)
	deadline := finish.Add(cfg.timeout)
	var drains []<-chan rateDrain
	if cfg.mode == "mixed" {
		part, table := rateRoute(groups[0].id, cfg.partitions, cfg.shards)
		t.Logf("hot_percent=%d hot_partition=%d hot_table_slot=%d cold_groups=%d", cfg.hot, part, table, len(groups)-1)
		drains = append(drains, watchRateDrain(t.Context(), "hot", reader, groups[:1], finish, deadline))
		drains = append(drains, watchRateDrain(t.Context(), "cold", reader, groups[1:], finish, deadline))
	}
	var atACK rateCounters
	var samples []rateCounters
	if len(writers) > 0 {
		samples = scrapeRate(t, writers)
		atACK = rateDelta(t, before, samples)
	}
	observed := time.Now()
	latency, late := make([]time.Duration, total), make([]time.Duration, total)
	receipts := make(map[string]int, total)
	failures := map[string]int{}
	var limited int
	for i, r := range results {
		latency[i] = r.finish.Sub(r.start)
		late[i] = r.start.Sub(start.Add(cfg.offset(i)))
		switch {
		case r.err != nil:
			failures["transport"]++
			if failures["transport"] == 1 {
				t.Logf("first transport failure %v", r.err)
			}
		case r.code == "RATE_LIMITED":
			limited++
		case r.code != "OK":
			failures[r.code]++
		default:
			g := &groups[r.group]
			ticket(t, obj{"conversation_id": g.id, "client_msg_id": rateKey(i)}, r.data)
			receipts[rateBody(i)] = i
		}
	}
	slices.Sort(latency)
	slices.Sort(late)
	accepted := len(receipts)
	elapsed := finish.Sub(start)
	t.Attr("workload", fmt.Sprintf("rate=%d/s duration=%s %s hot=%d%% groups=%d senders=%d workers=%d writers=%d overview=%t",
		cfg.rate, cfg.duration, cfg.mode, cfg.hot, cfg.groups, cfg.senders, cfg.workers, len(writers), pages != nil))
	t.Attr("p95_ns", strconv.FormatInt(latency[total*95/100].Nanoseconds(), 10))
	t.Logf("target=%d/s duration=%v planned=%d workers=%d peak=%d accepted=%d rate_limited=%d failed=%d %v ACK/s=%.1f HTTP p50=%v p95=%v p99=%v schedule_late_p95=%v",
		cfg.rate, cfg.duration, total, cfg.workers, peak, accepted, limited, total-accepted-limited, failures,
		float64(accepted)/elapsed.Seconds(), latency[total/2], latency[total*95/100], latency[total*99/100], late[total*95/100])
	if len(failures) != 0 {
		t.Error("unexpected HTTP failures, ambiguous outcomes have not been retried")
	}
	if accepted == 0 {
		t.Fatal("no accepted writes")
	}

	if len(writers) > 0 {
		final := atACK
		for (final.final < accepted || final.committed+final.rejected < accepted) && time.Now().Before(deadline) {
			time.Sleep(150 * time.Millisecond)
			samples = scrapeRate(t, writers)
			final = rateDelta(t, before, samples)
			observed = time.Now()
		}
		t.Logf("writer committed_near_last_ACK=%d pending_near_last_ACK=%d committed=%d durable_rejected=%d pending=%d observed_after_last_ACK=%v committed/s=%.1f",
			atACK.committed, max(0, accepted-atACK.final), final.committed, final.rejected, max(0, accepted-final.final),
			observed.Sub(finish), float64(final.committed)/observed.Sub(start).Seconds())
		final.log(t, "write_queue_final", total)
		for i, current := range samples {
			current.logWriter(t, i, before[i])
		}
		if final.final != accepted || final.committed != accepted || final.rejected != 0 {
			t.Errorf("writer totals do not match %d accepted writes, check all replicas, other traffic and durable rejections", accepted)
		}
	} else {
		awaitRateHints(t, hints, deadline, groups, accepted)
	}
	for _, drain := range drains {
		d := <-drain
		t.Logf("%s planned=%d accepted=%d rate_limited=%d failed=%d first_probe_after_last_ACK=%v pending_at_first_probe=%d fully_visible_after_last_ACK=%v",
			d.class, d.planned, d.accepted, d.limited, d.planned-d.accepted-d.limited, d.first, d.pending, d.recovered)
		if d.err != nil {
			t.Errorf("%s drain failed: %v", d.class, d.err)
		}
	}
	if pages != nil {
		pages.verify(t)
	}
	verifyRate(t, groups, senders, reader, results, receipts, hints != nil)
}

type rateConfig struct {
	rate, workers, groups, senders, partitions, shards, hot int
	duration, timeout                                       time.Duration
	mode                                                    string
}

func rateDuration(t *testing.T, name string, def time.Duration) time.Duration {
	t.Helper()
	if raw := os.Getenv(name); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			t.Fatalf("%s must be a positive duration", name)
		}
		return d
	}
	return def
}

type rateGroup struct {
	id                         string
	view                       obj
	scopes                     []obj
	planned, accepted, limited int
	hints                      []time.Time
}

// Keep the writequeue codec's SHA-256 partition mapping and the store's
// persistent logical slots. For a 2 x 4 layout, slot % 8 uniquely identifies
// the (database, table) pair.
func rateRoute(cid string, partitions, shards int) (int, int) {
	key := sha256.Sum256([]byte(cid))
	return int(binary.BigEndian.Uint32(key[:4]) % uint32(partitions)), int(messagestore.Slot(cid)) % shards
}

// At most n % len(bins) bins may receive one extra conversation. The first
// such bins encountered win, including when only one group is requested.
func rateFits(bins []int, bin, n int) bool {
	base := n / len(bins)
	if bins[bin] != base {
		return bins[bin] < base
	}
	extra := n % len(bins)
	for _, used := range bins {
		if used > base {
			extra--
		}
	}
	return extra > 0
}

func (cfg rateConfig) setup(t *testing.T, f *fixture) ([]rateGroup, []device, device) {
	senders := make([]device, cfg.senders)
	for i := range senders {
		senders[i] = f.register()
	}
	reader := f.register().viaGateway(1)
	partitions, tables := make([]int, cfg.partitions), make([]int, cfg.shards)
	groups := make([]rateGroup, 0, cfg.groups)
	created := 0
	for len(groups) < cfg.groups {
		if created >= 16*cfg.partitions*cfg.shards+8*cfg.groups {
			t.Fatalf("could not balance partitions %v and tables %v", partitions, tables)
		}
		g := senders[0].create()
		created++
		partition, table := rateRoute(g.id, cfg.partitions, cfg.shards)
		if cfg.mode != "random" && (!rateFits(partitions, partition, cfg.groups) || !rateFits(tables, table, cfg.groups)) {
			continue
		}
		partitions[partition]++
		tables[table]++
		scopes := make([]obj, len(senders))
		scopes[0] = g.scope(senders[0])
		for j := 1; j < len(senders); j++ {
			scopes[j] = g.join(senders[j])
		}
		view := g.join(reader)
		check(t, reader.do("PullTimeline", with(view, obj{"limit": 1}))["through_seq"], 0)
		groups = append(groups, rateGroup{id: g.id, view: view, scopes: scopes})
	}
	t.Logf("created=%d selected=%d mode=%s partitions=%v tables=%v senders=%d second_gateway=%t",
		created, len(groups), cfg.mode, partitions, tables, len(senders), os.Getenv("QS_TEST_HTTP2") != "")
	return groups, senders, reader
}

type rateRequest struct {
	start, finish time.Time
	group, sender int
	answer
}

func rateKey(i int) string  { return "rate-" + strconv.Itoa(i) }
func rateBody(i int) string { return "定速写入校验-" + strconv.Itoa(i) }

func (cfg rateConfig) offset(i int) time.Duration {
	return time.Duration(i) * time.Second / time.Duration(cfg.rate)
}

func (cfg rateConfig) hotCount(n int) int { return (n*cfg.hot + 50) / 100 }

// Round each prefix of the open-loop schedule. Rotate senders and gateways
// within each class so a 50/50 split cannot pin one class to one gateway.
func (cfg rateConfig) target(i int) (group, sender, gateway int) {
	if cfg.mode != "mixed" {
		return i % cfg.groups, i / cfg.groups % cfg.senders, i % 2
	}
	hot := cfg.hotCount(i)
	if cfg.hotCount(i+1) > hot {
		return 0, hot % cfg.senders, hot % 2
	}
	cold := i - hot
	return 1 + cold%(cfg.groups-1), cold / (cfg.groups - 1) % cfg.senders, cold % 2
}

func (cfg rateConfig) dispatch(results []rateRequest, groups []rateGroup, senders []device, pages *concurrentOverview) (time.Time, time.Time, int64) {
	jobs := make(chan int)
	var wg sync.WaitGroup
	var active, peak atomic.Int64
	for range min(cfg.workers, len(results)) {
		wg.Go(func() {
			for i := range jobs {
				group, sender, gateway := cfg.target(i)
				d := senders[sender].viaGateway(gateway)
				args := with(groups[group].scopes[sender], obj{"client_msg_id": rateKey(i), "text": rateBody(i)})
				now := active.Add(1)
				for old := peak.Load(); now > old && !peak.CompareAndSwap(old, now); old = peak.Load() {
				}
				r := &results[i]
				r.group, r.sender = group, sender
				r.start = time.Now()
				r.answer = d.request("EnqueueMessage", args)
				r.finish = time.Now()
				active.Add(-1)
			}
		})
	}
	start := time.Now()
	if pages != nil {
		go pages.run(start)
	}
	for i := range results {
		// Never move future deadlines after a slow HTTP response. Record
		// worker exhaustion separately as client-side schedule lateness.
		time.Sleep(time.Until(start.Add(cfg.offset(i))))
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	var finish time.Time
	for _, r := range results {
		if r.finish.After(finish) {
			finish = r.finish
		}
		g := &groups[r.group]
		g.planned++
		if r.err == nil && r.code == "OK" {
			g.accepted++
		} else if r.err == nil && r.code == "RATE_LIMITED" {
			g.limited++
		}
	}
	return start, finish, peak.Load()
}

type rateDrain struct {
	class                               string
	planned, accepted, limited, pending int
	first, recovered                    time.Duration
	err                                 error
}

// Writer metrics are deliberately free of conversation labels. For a mixed
// run only, start independent primary-watermark probes after the last ACK.
// Each class stops as soon as its own accepted messages are visible.
func watchRateDrain(ctx context.Context, class string, reader device, groups []rateGroup, last, deadline time.Time) <-chan rateDrain {
	out := make(chan rateDrain, 1)
	pending := slices.Clone(groups)
	go func() {
		d := rateDrain{class: class}
		defer func() { out <- d }()
		for _, g := range pending {
			d.planned += g.planned
			d.accepted += g.accepted
			d.limited += g.limited
		}
		for len(pending) > 0 {
			next := pending[:0]
			left := 0
			for start := 0; start < len(pending); start += 8 {
				if ctx.Err() != nil || time.Now().After(deadline) {
					d.err = fmt.Errorf("timed out waiting for %d groups", len(pending))
					return
				}
				var calls []func() answer
				for _, g := range pending[start:min(start+8, len(pending))] {
					calls = append(calls, func() answer { return reader.request("PullTimeline", with(g.view, obj{"limit": 1})) })
				}
				for i, r := range race(calls...) {
					g := pending[start+i]
					seq, err := strconv.Atoi(fmt.Sprint(r.data["through_seq"]))
					if r.err != nil || r.code != "OK" || err != nil || seq < 0 || seq > g.accepted {
						d.err = fmt.Errorf("unexpected head %d for %s with %d ACKs (%s, %v)", seq, g.id, g.accepted, r.code, r.err)
						return
					}
					if seq < g.accepted {
						next = append(next, g)
						left += g.accepted - seq
					}
				}
			}
			if d.first == 0 {
				d.first, d.pending = time.Since(last), left
			}
			pending = next
			if left > 0 {
				time.Sleep(150 * time.Millisecond)
			}
		}
		d.recovered = time.Since(last)
	}()
	return out
}

type rateCounters struct {
	process, seconds                      float64
	final, committed, rejected, fast, mid int
	detail                                map[string]float64
}

func (c rateCounters) log(t *testing.T, stage string, planned int) {
	if c.final == 0 {
		t.Errorf("no %s observations", stage)
		return
	}
	t.Logf("%s n=%d mean=%.3fs <=1.024s=%d (%.3f%%) <=4.096s=%d (%.3f%%) <=1.024s/planned=%.3f%%",
		stage, c.final, c.seconds/float64(c.final), c.fast, 100*float64(c.fast)/float64(c.final),
		c.mid, 100*float64(c.mid)/float64(c.final), 100*float64(c.fast)/float64(planned))
}

// An aggregate across writers can hide a slow partition. Inspect each
// instance's deltas without adding conversation labels or exposing URLs.
func (c rateCounters) logWriter(t *testing.T, index int, before rateCounters) {
	n := c.final - before.final
	if n == 0 {
		t.Logf("writer[%d] idle", index)
		return
	}
	delta := func(k string) float64 { return c.detail[k] - before.detail[k] }
	mean := func(stage string) float64 {
		suffix := `{stage="` + stage + `"}`
		return 1000 * delta("qs_duration_seconds_sum"+suffix) / max(1, delta("qs_duration_seconds_count"+suffix))
	}
	polls := delta(`qs_duration_seconds_count{stage="write_queue_dispatch"}`)
	t.Logf("writer[%d] n=%d <=1.024s=%.2f%% mean_batch=%.2f conversations/poll=%.2f means_ms wait=%.2f authorize=%.2f head_lock=%.2f transaction=%.2f dispatch=%.2f commit=%.2f",
		index, n, 100*float64(c.fast-before.fast)/float64(n), delta("qs_write_batch_messages_sum")/max(1, delta("qs_write_batch_messages_count")),
		delta(`qs_events_total{kind="write_queue_poll_conversations"}`)/max(1, polls), mean("write_queue_wait"), mean("write_queue_authorize"), mean("head_lock"), mean("write_queue_transaction"), mean("write_queue_dispatch"), mean("write_queue_commit"))
}

func scrapeRate(t *testing.T, urls []string) []rateCounters {
	out := make([]rateCounters, len(urls))
	for i, url := range urls {
		resp, err := client.Get(url)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			t.Fatalf("writer %s returned %s", url, resp.Status)
		}
		s := bufio.NewScanner(resp.Body)
		c := &out[i]
		c.detail = make(map[string]float64)
		var fast, mid bool
		for s.Scan() {
			name, raw, _ := strings.Cut(s.Text(), " ")
			if name != "process_start_time_seconds" && !strings.Contains(name, "write_queue_") && !strings.Contains(name, "head_lock") && !strings.HasPrefix(name, "qs_write_batch_messages_") {
				continue
			}
			value, err := strconv.ParseFloat(raw, 64)
			if err != nil {
				resp.Body.Close()
				t.Fatalf("invalid writer metric %q", s.Text())
			}
			c.detail[name] = value
			switch name {
			case "process_start_time_seconds":
				c.process = value
			case `qs_events_total{kind="write_queue_committed"}`:
				c.committed = int(value)
			case `qs_events_total{kind="write_queue_rejected"}`:
				c.rejected = int(value)
			case `qs_duration_seconds_count{stage="write_queue_final"}`:
				c.final = int(value)
			case `qs_duration_seconds_sum{stage="write_queue_final"}`:
				c.seconds = value
			case `qs_duration_seconds_bucket{stage="write_queue_final",le="1.024"}`:
				c.fast, fast = int(value), true
			case `qs_duration_seconds_bucket{stage="write_queue_final",le="4.096"}`:
				c.mid, mid = int(value), true
			}
		}
		resp.Body.Close()
		if err := s.Err(); err != nil {
			t.Fatal(err)
		}
		if c.process == 0 || c.final > 0 && (!fast || !mid) {
			t.Fatalf("missing process or write_queue_final histogram metrics at %s", url)
		}
	}
	return out
}

func rateDelta(t *testing.T, before, after []rateCounters) rateCounters {
	var delta rateCounters
	for i, c := range after {
		b := before[i]
		if c.process != b.process || c.final < b.final || c.committed < b.committed || c.rejected < b.rejected {
			t.Fatalf("writer %d restarted or counters reset", i)
		}
		delta.final += c.final - b.final
		delta.committed += c.committed - b.committed
		delta.rejected += c.rejected - b.rejected
		delta.fast += c.fast - b.fast
		delta.mid += c.mid - b.mid
		delta.seconds += c.seconds - b.seconds
	}
	return delta
}

type rateHint struct {
	cid string
	seq int64
	at  time.Time
}

func watchRateHints(t *testing.T, reader device, total int) <-chan rateHint {
	c := reader.socket(reader.url)
	if err := c.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	out := make(chan rateHint, total)
	go func() {
		defer close(out)
		heads := map[string]int64{}
		for {
			var h events.Hint
			if err := c.ReadJSON(&h); err != nil {
				return
			}
			if h.Kind == "conversation.changed" && h.Seq > heads[h.CID] {
				heads[h.CID] = h.Seq
				out <- rateHint{h.CID, h.Seq, time.Now()}
			}
		}
	}()
	return out
}

func awaitRateHints(t *testing.T, hints <-chan rateHint, deadline time.Time, groups []rateGroup, accepted int) {
	index := make(map[string]*rateGroup, len(groups))
	for i := range groups {
		index[groups[i].id] = &groups[i]
	}
	timeout := time.NewTimer(time.Until(deadline))
	defer timeout.Stop()
	for remaining := accepted; remaining > 0; {
		select {
		case <-timeout.C:
			t.Errorf("%d accepted writes missing a covering WS hint", remaining)
			return
		case h, ok := <-hints:
			if !ok {
				t.Errorf("reader disconnected with %d writes pending", remaining)
				return
			}
			g := index[h.cid]
			if g == nil || h.seq > int64(g.accepted) {
				t.Errorf("unexpected hint for %q at %d", h.cid, h.seq)
				continue
			}
			// A coalesced high-water mark covers every earlier sequence.
			for int64(len(g.hints)) < h.seq {
				g.hints = append(g.hints, h.at)
				remaining--
			}
		}
	}
}

func verifyRate(t *testing.T, groups []rateGroup, senders []device, reader device, results []rateRequest, receipts map[string]int, ws bool) {
	start := time.Now()
	var hints rateCounters
	ids := make(map[string]bool, len(receipts))
	for group, g := range groups {
		after := 0
		for {
			page := reader.do("PullTimeline", with(g.view, obj{"after_seq": after, "limit": 100}))
			for _, raw := range items(page, "messages") {
				row := raw.(obj)
				check(t, row["seq"], after+1)
				body := row["text"].(string)
				id := row["message_id"].(string)
				i, ok := receipts[body]
				if !ok || results[i].group != group || id == "" || ids[id] {
					t.Fatal("duplicate, corrupted, misrouted or unacknowledged message", id)
				}
				sender := senders[results[i].sender]
				check(t, row["sender_id"], sender.uid)
				if after == 0 {
					lookup := ticket(t, obj{"conversation_id": g.id, "client_msg_id": rateKey(i)}, results[i].data)
					r := sender.do("GetSendResult", lookup)
					check(t, r["status"], "COMMITTED")
					check(t, r["message_id"], id)
					check(t, r["seq"], after+1)
				}
				if after < len(g.hints) {
					elapsed := g.hints[after].Sub(results[i].start)
					if elapsed < 0 {
						t.Fatal("hint predates send")
					}
					hints.final++
					hints.seconds += elapsed.Seconds()
					if elapsed <= 1024*time.Millisecond {
						hints.fast++
					}
					if elapsed <= 4096*time.Millisecond {
						hints.mid++
					}
				}
				delete(receipts, body)
				ids[id] = true
				after++
			}
			check(t, page["scanned_through"], after)
			check(t, page["through_seq"], g.accepted)
			if !page["has_more"].(bool) {
				break
			}
		}
		check(t, after, g.accepted)
	}
	check(t, len(receipts), 0)
	if ws {
		hints.log(t, "http_start_to_covering_ws_hint", len(results))
	}
	t.Logf("verified %d distinct committed messages, contiguous sequences and sender mapping in %v, duplicates=0 missing=0", len(ids), time.Since(start))
}

func TestRateWriterHistogram(t *testing.T) {
	reg := prometheus.NewRegistry()
	latency := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "qs_duration_seconds", Help: "test", Buckets: prometheus.ExponentialBuckets(0.00025, 2, 20),
	}, []string{"stage"})
	count := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "qs_events_total", Help: "test"}, []string{"kind"})
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}), latency, count)
	server := httptest.NewServer(promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	defer server.Close()
	urls := []string{server.URL}
	h := latency.WithLabelValues("write_queue_final")
	h.Observe(0.1)
	count.WithLabelValues("write_queue_committed").Inc()
	before := scrapeRate(t, urls)
	for _, seconds := range []float64{1.024, 2, 4.096, 8} {
		h.Observe(seconds)
	}
	count.WithLabelValues("write_queue_committed").Add(3)
	count.WithLabelValues("write_queue_rejected").Inc()
	d := rateDelta(t, before, scrapeRate(t, urls))
	if d.final != 4 || d.fast != 1 || d.mid != 3 || d.committed != 3 || d.rejected != 1 || d.seconds < 15.119 || d.seconds > 15.121 {
		t.Fatalf("incorrect histogram delta %+v", d)
	}
}

func TestRateGroupDistribution(t *testing.T) {
	for _, n := range []int{1, 5, 8, 17, 24} {
		p, s := make([]int, 8), make([]int, 8)
		selected := 0
		for i := 0; selected < n && i < 1024; i++ {
			a, b := rateRoute("g"+strconv.Itoa(i), len(p), len(s))
			if rateFits(p, a, n) && rateFits(s, b, n) {
				p[a]++
				s[b]++
				selected++
			}
		}
		if selected != n || slices.Max(p)-slices.Min(p) > 1 || slices.Max(s)-slices.Min(s) > 1 {
			t.Fatalf("unable to balance %d groups across %v and %v", n, p, s)
		}
	}
}

func TestRateMixedSchedule(t *testing.T) {
	for _, pct := range []int{1, 50, 80, 99} {
		cfg := rateConfig{groups: 24, senders: 8, hot: pct, mode: "mixed"}
		hits := make([]int, cfg.groups)
		hotGateways, coldGateways := [2]int{}, [2]int{}
		for i := range 32400 {
			g, sender, gateway := cfg.target(i)
			if sender != hits[g]%cfg.senders {
				t.Fatalf("unbalanced sender at index %d", i)
			}
			hits[g]++
			if g == 0 {
				hotGateways[gateway]++
			} else {
				coldGateways[gateway]++
			}
		}
		if hits[0] != 324*pct || slices.Max(hits[1:])-slices.Min(hits[1:]) > 1 || hotGateways[0] != hotGateways[1] || coldGateways[0] != coldGateways[1] {
			t.Fatalf("unbalanced mixed load %v %v %v", hits, hotGateways, coldGateways)
		}
	}
}

func TestRateMixedDrain(t *testing.T) {
	var probes [10]atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID      string `json:"request_id"`
			Payload struct {
				Group int `json:"conversation_id"`
			} `json:"payload"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		g := req.Payload.Group
		head := "3"
		if probes[g].Add(1) == 1 && g%2 == 1 {
			head = "1"
		}
		_ = json.NewEncoder(w).Encode(obj{"request_id": req.ID, "trace_id": "trace", "code": "OK", "payload": obj{"through_seq": head}})
	}))
	defer srv.Close()
	reader := device{fixture: &fixture{t: t, url: srv.URL}}
	groups := make([]rateGroup, len(probes))
	for i := range groups {
		groups[i] = rateGroup{view: obj{"conversation_id": i}, planned: 4, accepted: 3, limited: 1}
	}
	last := time.Now()
	d := <-watchRateDrain(t.Context(), "cold", reader, groups, last, last.Add(5*time.Second))
	if d.err != nil || d.pending != 10 || d.limited != 10 || d.accepted != 30 || d.recovered-d.first < 150*time.Millisecond {
		t.Fatalf("unexpected recovery %+v", d)
	}
	for i := range probes {
		if probes[i].Load() != int32(1+i%2) {
			t.Fatalf("group %d was skipped or polled after recovery", i)
		}
	}
}

func TestRateCoalescedHints(t *testing.T) {
	groups := []rateGroup{{id: "a", accepted: 3}, {id: "b", accepted: 1}}
	at := time.Now()
	hints := make(chan rateHint, 4)
	hints <- rateHint{"a", 2, at}
	hints <- rateHint{"a", 1, at.Add(time.Second)}
	hints <- rateHint{"b", 1, at.Add(2 * time.Second)}
	hints <- rateHint{"a", 3, at.Add(3 * time.Second)}
	close(hints)
	awaitRateHints(t, hints, time.Now().Add(time.Second), groups, 4)
	if !slices.Equal(groups[0].hints, []time.Time{at, at, at.Add(3 * time.Second)}) ||
		!slices.Equal(groups[1].hints, []time.Time{at.Add(2 * time.Second)}) {
		t.Fatal("coalesced or out-of-order hint changed the first covering timestamp")
	}
}
