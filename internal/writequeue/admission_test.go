package writequeue

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	p "qingbook/internal/platform"
)

func TestHotConversationAndPartitionRecovery(t *testing.T) {
	broker := &fakeBroker{begin: []int64{0, 0}, end: []int64{0, 0}, next: []int64{0, 0}}
	broker.produce = func(r *kgo.Record, done func(*kgo.Record, error)) {
		r.Offset = broker.end[r.Partition]
		broker.end[r.Partition]++
		done(r, nil)
	}
	q := testProducer(t, broker)
	q.gate.conversationLimit = 2
	q.gate.partitionLimit = 3
	send := func(cid string, want error) {
		t.Helper()
		m := exampleCommand()
		m.Send.ConversationId = cid
		result, err := q.Enqueue(m.Context(t.Context()), m.Send)
		if err != want || (result.Token != "") != (err == nil) {
			t.Fatalf("cid=%s error=%v want=%v", cid, err, want)
		}
	}
	// g-0 and g-3 share partition zero. A hot conversation cannot use
	// the whole partition budget or consume capacity on partition one.
	send("g-0", nil)
	send("g-0", nil)
	send("g-0", p.Limited)
	send("g-3", nil)
	send("g-3", p.Limited)
	send("g-1", nil)
	q.probe(t.Context())
	send("g-3", p.Limited)
	broker.next[0] = 1
	q.probe(t.Context())
	send("g-0", nil)
	send("g-0", p.Limited)
	// A fresh independent producer still sees the shared partition lag.
	other := testProducer(t, broker)
	other.gate.partitionLimit = 3
	if _, _, err := other.gate.reserve("g-3"); err != p.Limited {
		t.Fatalf("cold producer missed shared lag: %v", err)
	}
	broker.next[0], broker.next[1] = 4, 1
	q.probe(t.Context())
	for _, b := range q.gate.budgets {
		if len(b.accepted) != 0 || len(b.conversations) != 0 || b.unsampled != 0 || !b.oldest.IsZero() {
			t.Fatalf("retained drained budget: %+v", b)
		}
	}
	send("g-0", nil)
}

func TestAgeWithMovingOffsetsAndLateAcks(t *testing.T) {
	now := time.Now()
	a := admission{partitions: 2, limit: 100, maxAge: 4 * time.Second, validUntil: now.Add(time.Minute)}
	b := a.budget(0)
	// Offsets 1..10 are present at T=0. The head is moving, but the
	// unconfirmed records still age while new traffic is arriving.
	if age := b.sample(now.Add(-5*time.Second), 0, 1, 10); age != 0 {
		t.Fatal(age)
	}
	if age := b.sample(now.Add(-3*time.Second), 0, 3, 15); age != 2*time.Second {
		t.Fatal(age)
	}
	if age := b.sample(now, 0, 10, 12); age != 5*time.Second {
		t.Fatal(age)
	}
	if _, _, err := a.reserve("g-0"); err != p.Limited {
		t.Fatal("oldest pending record did not stop hot partition", err)
	}
	r, _, err := a.reserve("g-1")
	if err != nil {
		t.Fatal("unrelated partition was throttled", err)
	}
	a.finish(r, false, -1)
	if age := b.sample(now, 0, 11, 11); age != 3*time.Second {
		t.Fatal(age)
	}
	r, _, err = a.reserve("g-0")
	if err != nil {
		t.Fatal(err)
	}
	before := a.completed
	a.finish(r, true, 22)
	// The completion happened while a zero lag sample was being collected.
	b.sample(now, before, 0, 0)
	if b.unsampled != 1 || b.conversations["g-0"] != 1 || b.oldest != r.started {
		t.Fatal("dropped late ack", b)
	}
	b.sample(now.Add(time.Second), a.completed, 22, 1)
	if b.unsampled != 0 || b.conversations["g-0"] != 1 {
		t.Fatal("dropped uncommitted position", b)
	}
	b.sample(now.Add(2*time.Second), a.completed, 23, 2)
	if len(b.conversations) != 0 || len(b.accepted) != 0 {
		t.Fatal("retained committed position", b)
	}
}

func TestHotBudgetUnderConcurrency(t *testing.T) {
	a := admission{partitions: 2, limit: 100, partitionLimit: 20, conversationLimit: 5, validUntil: time.Now().Add(time.Minute)}
	var wg sync.WaitGroup
	var admitted atomic.Int32
	for range 100 {
		wg.Go(func() {
			r, _, err := a.reserve("g-0")
			if err == nil {
				offset := admitted.Add(1)
				a.finish(r, true, int64(offset))
			} else if err != p.Limited {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if admitted.Load() != 5 || a.inflight != 0 || a.budgets[0].inflight != 0 {
		t.Fatal("raced past hot limit", admitted.Load(), a.inflight)
	}
}

func TestPressureConfiguration(t *testing.T) {
	for _, change := range []func(*Config){
		func(c *Config) { c.MaxConversationLag = -1 },
		func(c *Config) { c.MaxPartitionLag = -1 },
		func(c *Config) { c.MaxPendingAge = -time.Second },
		func(c *Config) { c.BatchSize = 65 },
		func(c *Config) { c.BatchSize = -1 },
	} {
		c := testConfig()
		change(&c)
		if err := c.Validate(); err == nil {
			t.Fatal("invalid budget accepted")
		}
	}
}

func TestProbeOverlapDoesNotDoubleChargeAcknowledgements(t *testing.T) {
	broker := &fakeBroker{begin: []int64{0, 0}, end: []int64{0, 0}, next: []int64{0, 0}}
	q := testProducer(t, broker)
	a := &q.gate
	a.limit = 3
	a.partitionLimit = 3
	r, _, err := a.reserve("g-0")
	if err != nil {
		t.Fatal(err)
	}
	// The high watermark can include a command whose callback is still
	// awaiting scheduling in the producer. One record remains one charge.
	broker.end[0] = 2
	q.probe(t.Context())
	a.finish(r, true, 1)
	if a.completed != a.before || a.budgets[0].unsampled != 0 {
		t.Fatal("covered callback charged twice")
	}
	r, _, err = a.reserve("g-0")
	if err != nil {
		t.Fatal("lost final slot after concurrent ACK", err)
	}
	before := a.completed
	a.finish(r, true, 2)
	b := a.budgets[0]
	if b.unsampled != 1 {
		t.Fatal("new offset ignored")
	}
	// This time the callback ran during the sample and before the
	// observed high watermark was applied.
	b.sample(time.Now(), before, 0, 3)
	if b.unsampled != 0 || b.conversations["g-0"] != 2 {
		t.Fatal("failed to reconcile overlapping callback", b)
	}
	b.sample(time.Now(), a.completed, 2, 1)
	if b.unsampled != 0 || b.conversations["g-0"] != 1 {
		t.Fatal("released an unconfirmed offset", b)
	}
}
