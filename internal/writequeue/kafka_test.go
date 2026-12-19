//go:build drill

package writequeue

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	p "qingbook/internal/platform"
	"qingbook/internal/platform/kafkastats"
	messagepb "qingbook/internal/services/message/proto"
)

func decodeFailures(t *testing.T) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() != "qs_events_total" {
			continue
		}
		for _, m := range f.GetMetric() {
			for _, label := range m.GetLabel() {
				if label.GetName() == "kind" && label.GetValue() == "write_queue_decode_failure" {
					return m.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}

// QS_TEST_WRITE_BROKER must point at a disposable Kafka cluster, isolated
// from any live qs-message-writer group. All data uses a fresh temporary topic.
func TestKafkaWriteDelivery(t *testing.T) {
	addr := os.Getenv("QS_TEST_WRITE_BROKER")
	if addr == "" {
		t.Skip("set QS_TEST_WRITE_BROKER to a disposable Kafka broker")
	}
	ctx, stop := context.WithTimeout(t.Context(), 90*time.Second)
	defer stop()
	ctx = p.WithIdentity(ctx, p.Identity{UID: "u-test"})
	cfg := Config{Seeds: []string{addr}, Topic: p.ID("write-test"), Keys: "old:" + p.Random(32), Partitions: 2, MaxLag: 4, Timeout: 4 * time.Second}
	admin, err := kgo.NewClient(kgo.SeedBrokers(addr))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	create := kmsg.NewPtrCreateTopicsRequest()
	create.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: cfg.Topic, NumPartitions: 2, ReplicationFactor: 1}}
	if r, err := create.RequestWith(ctx, admin); err != nil || len(r.Topics) != 1 || r.Topics[0].ErrorCode != 0 {
		t.Fatalf("unable to create isolated test topic: %v", err)
	}
	defer func() {
		del := kmsg.NewPtrDeleteTopicsRequest()
		del.TopicNames = []string{cfg.Topic}
		del.Topics = []kmsg.DeleteTopicsRequestTopic{{Topic: &cfg.Topic}}
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if r, err := del.RequestWith(c, admin); err != nil || len(r.Topics) != 1 || r.Topics[0].ErrorCode != 0 {
			t.Errorf("unable to remove %s: %v", cfg.Topic, err)
		}
	}()
	wait := func(what string, ok func() bool) {
		t.Helper()
		for !ok() {
			select {
			case <-ctx.Done():
				t.Fatalf("timeout waiting for %s", what)
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
	wait("topic", func() bool {
		_, err := kafkastats.Sample(ctx, admin, cfg.Topic, Group, cfg.Partitions)
		return err == nil
	})
	producer := func(c Config) *Producer {
		t.Helper()
		q, err := NewProducer(c)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(q.Close)
		wait("lag probe", func() bool { q.gate.Lock(); defer q.gate.Unlock(); return time.Now().Before(q.gate.validUntil) })
		return q
	}
	old := producer(cfg)
	defer old.Close()
	rotated := cfg
	rotated.Keys = "new:" + p.Random(32) + "," + cfg.Keys
	now := producer(rotated)
	defer now.Close()

	enq := func(q *Producer, cid, id string) error {
		m := &messagepb.Send{ConversationId: cid, ClientMsgId: id, Text: "only ciphertext in Kafka", Type: "text"}
		ack, err := q.Enqueue(ctx, m)
		if err != nil {
			return err
		}
		v, err := now.Verify(ack.Token, p.UID(ctx), cid, id)
		if err != nil || v != ack || v.Digest != p.Digest(m) {
			t.Fatal("invalid acceptance")
		}
		return nil
	}
	const a, b = "g-0", "g-1" // partitions 0 and 1
	for _, x := range []struct {
		q       *Producer
		cid, id string
	}{{old, a, "first"}, {now, a, "future-key"}, {old, a, "after"}, {old, b, "independent"}} {
		if err := enq(x.q, x.cid, x.id); err != nil {
			t.Fatal(err)
		}
	}
	waitLag := func(n int64) {
		t.Helper()
		wait("group lag", func() bool {
			lag, err := kafkastats.GroupLag(ctx, admin, cfg.Topic, Group)
			return err == nil && lag == n
		})
	}
	waitLag(4)
	wait("backpressure", func() bool { old.gate.Lock(); defer old.gate.Unlock(); return old.gate.lag == 4 })
	wait("stalled partition without a running writer", func() bool {
		return testutil.ToFloat64(p.Gauges.WithLabelValues("write_queue_stalled_seconds")) > 0
	})
	if err := enq(old, a, "must-not-be-published"); err != p.Limited {
		t.Fatalf("backpressure: %v", err)
	}

	var mu sync.Mutex
	got := map[string][]string{}
	attempts := 0
	writer := func(c Config) func() {
		run, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			err := Consume(run, c, func(_ context.Context, batch []Command) error {
				mu.Lock()
				defer mu.Unlock()
				for _, cmd := range batch {
					id := cmd.Send.ClientMsgId
					if id == "first" {
						attempts++
						if attempts == 1 {
							return p.Unavailable
						}
					}
					got[cmd.Send.ConversationId] = append(got[cmd.Send.ConversationId], id)
				}
				return nil
			})
			done <- err
			if err != nil {
				stop()
			}
		}()
		return sync.OnceFunc(func() {
			cancel()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
	before := decodeFailures(t)
	closeOld := writer(cfg)
	defer closeOld()
	waitLag(2)
	wait("unknown key alert", func() bool { return decodeFailures(t) > before })
	// Hold both partitions at an unreadable command, each followed by
	// another readable command from the same conversation. A second member
	// joining the group must resume one partition from its blocked position.
	wait("writer progress", func() bool {
		now.gate.Lock()
		defer now.gate.Unlock()
		return now.gate.lag == 2 && now.gate.completed == now.gate.before
	})
	if err := enq(now, b, "future-key"); err != nil {
		t.Fatal(err)
	}
	if err := enq(now, b, "after"); err != nil {
		t.Fatal(err)
	}
	waitLag(4)
	before = decodeFailures(t)
	wait("both partitions blocked", func() bool { return decodeFailures(t) >= before+2 })
	mu.Lock()
	prefix := attempts == 2 && slices.Equal(got[a], []string{"first"}) &&
		slices.Equal(got[b], []string{"independent"})
	mu.Unlock()
	if !prefix {
		t.Fatal("a writer skipped a pending command or lost the healthy partition")
	}
	closeNew := writer(rotated)
	defer closeNew()
	waitLag(2)
	closeOld()
	waitLag(0)
	closeNew()
	if !slices.Equal(got[a], []string{"first", "future-key", "after"}) ||
		!slices.Equal(got[b], []string{"independent", "future-key", "after"}) {
		t.Fatalf("resume: %v", got)
	}

	// Back up partition one on the real broker. g-1, g-2 and g-4
	// deliberately share that partition. Keep partition zero unchanged
	// for the log-gap exercise below.
	pressure := rotated
	pressure.MaxLag = 2048
	pressure.MaxConversationLag = 512
	pressure.MaxPartitionLag = 640
	pressure.BatchSize = 64
	hot := producer(pressure)
	defer hot.Close()
	for i := range pressure.MaxPartitionLag {
		cid := b
		if i >= pressure.MaxConversationLag {
			cid = "g-2"
		}
		if err := enq(hot, cid, fmt.Sprint(i)); err != nil {
			t.Fatalf("premature backpressure at %d: %v", i, err)
		}
		if i == pressure.MaxConversationLag-1 {
			if err := enq(hot, b, "over-conversation"); err != p.Limited {
				t.Fatal("conversation budget not enforced", err)
			}
		}
	}
	waitLag(640)
	if err := enq(hot, "g-4", "over-partition"); err != p.Limited {
		t.Fatal("shared partition budget not enforced", err)
	}
	peer := producer(pressure)
	defer peer.Close()
	if err := enq(peer, "g-4", "over-peer"); err != p.Limited {
		t.Fatal("peer missed partition pressure", err)
	}
	if r, _, err := peer.gate.reserve(a); err != nil {
		t.Fatal("healthy partition rejected", err)
	} else {
		peer.gate.finish(r, false, -1)
	}
	wait("unconfirmed record age", func() bool {
		return testutil.ToFloat64(partitionOldest.WithLabelValues("1")) > 0
	})

	runBatch, cancelBatch := context.WithCancel(ctx)
	batchDone := make(chan error, 1)
	var largest, processed int
	nextID := map[string]int{b: 0, "g-2": pressure.MaxConversationLag}
	go func() {
		batchDone <- Consume(runBatch, pressure, func(work context.Context, batch []Command) error {
			mu.Lock()
			defer mu.Unlock()
			deadline, ok := work.Deadline()
			if !ok || time.Until(deadline) > handleBudget || work.Err() != nil || len(batch) > pressure.BatchSize {
				t.Error("incorrect ordered batch deadline or count")
			}
			largest = max(largest, len(batch))
			for _, cmd := range batch {
				cid := cmd.Send.ConversationId
				if cmd.Send.ClientMsgId != fmt.Sprint(nextID[cid]) || cid != batch[0].Send.ConversationId {
					t.Errorf("misordered, duplicate or mixed batch at %d", processed)
				}
				nextID[cid]++
				processed++
			}
			return nil
		})
	}()
	drainBatch := sync.OnceFunc(func() {
		cancelBatch()
		if err := <-batchDone; err != nil {
			t.Error(err)
		}
	})
	defer drainBatch()
	waitLag(0)
	drainBatch()
	if processed != pressure.MaxPartitionLag || largest <= 16 {
		t.Fatalf("dynamic delivery: commands=%d largest=%d", processed, largest)
	}
	t.Logf("pressure recovered: %d commands, largest transaction %d", processed, largest)
	peer.Close()
	hot.Close()

	wait("recovered budget", func() bool {
		now.gate.Lock()
		defer now.gate.Unlock()
		return now.gate.lag == 0 && now.gate.completed == now.gate.before
	})
	if err := enq(now, a, "simulate-expired-record"); err != nil {
		t.Fatal(err)
	}
	// Simulate retention removing one unprocessed record of our own topic.
	del := kmsg.NewPtrDeleteRecordsRequest()
	del.Topics = []kmsg.DeleteRecordsRequestTopic{{Topic: cfg.Topic, Partitions: []kmsg.DeleteRecordsRequestTopicPartition{{Partition: 0, Offset: 4}}}}
	r, err := del.RequestWith(ctx, admin)
	if err != nil || len(r.Topics) != 1 || len(r.Topics[0].Partitions) != 1 || r.Topics[0].Partitions[0].ErrorCode != 0 {
		t.Fatalf("test retention: %v", err)
	}
	if _, err := kafkastats.GroupLag(ctx, admin, cfg.Topic, Group); !errors.Is(err, kafkastats.ErrOffset) {
		t.Fatalf("retention gap: %v", err)
	}
	// On assignment the writer must also reject this position. Merely
	// stopping fresh admissions would allow a restart to skip the gap.
	fetch := kmsg.NewPtrOffsetFetchRequest()
	fetch.Group = Group
	fetch.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: cfg.Topic, Partitions: []int32{0}}}
	offsets, err := fetch.RequestWith(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	restarting := consumer{codec: now.codec, partitions: 2, next: make(map[int32]int64)}
	if err := restarting.assigned(ctx, admin, offsets); !errors.Is(err, kafkastats.ErrOffset) {
		t.Fatalf("writer ignored expired offset: %v", err)
	}
	wait("unavailable lag", func() bool { now.gate.Lock(); defer now.gate.Unlock(); return now.gate.validUntil.IsZero() })
	if err := enq(now, b, "must-also-be-rejected"); err != p.Unavailable {
		t.Fatalf("retention admission: %v", err)
	}
}
