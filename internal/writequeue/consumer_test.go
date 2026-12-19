package writequeue

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	p "qingbook/internal/platform"
	"qingbook/internal/platform/kafkastats"
)

type fakeCommitter struct {
	brokerError error
	commits     map[int32]int64
	rewind      map[int32]kgo.EpochOffset
	paused      []int32
}

func (c *fakeCommitter) CommitRecords(_ context.Context, records ...*kgo.Record) error {
	if c.brokerError != nil {
		return c.brokerError
	}
	c.commits = make(map[int32]int64)
	for _, r := range records {
		c.commits[r.Partition] = r.Offset + 1
	}
	return nil
}
func (c *fakeCommitter) PauseFetchPartitions(parts map[string][]int32) map[string][]int32 {
	c.paused = parts[Topic]
	return parts
}
func (c *fakeCommitter) SetOffsets(positions map[string]map[int32]kgo.EpochOffset) {
	c.rewind = positions[Topic]
}

func newConsumer(t *testing.T) *consumer {
	return &consumer{codec: testCodec(t, testConfig()), batchSize: 16, partitions: 2, next: map[int32]int64{0: 0, 1: 0}, retry: make(map[int32]time.Time)}
}
func makeRecord(t *testing.T, c *consumer, cid string, offset int64) *kgo.Record {
	t.Helper()
	cmd := exampleCommand()
	cmd.Send.ConversationId = cid
	cmd.Send.ClientMsgId = fmt.Sprint(offset)
	r, _, err := c.codec.encode(cmd, c.partitions)
	if err != nil {
		t.Fatal(err)
	}
	r.Offset = offset
	return r
}
func fetched(records ...*kgo.Record) kgo.Fetches {
	f := kgo.FetchTopic{Topic: Topic}
	for _, r := range records {
		f.Partitions = append(f.Partitions, kgo.FetchPartition{Partition: r.Partition, Records: []*kgo.Record{r}})
	}
	return kgo.Fetches{{Topics: []kgo.FetchTopic{f}}}
}

func TestCommitOnlyProcessedPrefixes(t *testing.T) {
	q := newConsumer(t)
	cl := new(fakeCommitter)
	var records []*kgo.Record
	for i := range 19 {
		records = append(records, makeRecord(t, q, "g-0", int64(i)))
	}
	records = append(records, makeRecord(t, q, "g-1", 0))
	q.handle = func(ctx context.Context, b []Command) error {
		if ctx.Err() != nil {
			t.Error("drain should finish the polled batch")
		}
		if b[0].Send.ConversationId == "g-0" {
			if b[0].Send.ClientMsgId == "16" {
				return p.Unavailable
			}
			if len(b) != 16 {
				t.Errorf("unexpected batch size %d", len(b))
			}
		}
		return nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := q.process(ctx, cl, fetched(records...), false); err != nil {
		t.Fatal(err)
	}
	if cl.commits[0] != 16 || cl.commits[1] != 1 || !slices.Equal(cl.paused, []int32{0}) || cl.rewind[0].Offset != 16 {
		t.Fatalf("commit=%v pause=%v rewind=%v", cl.commits, cl.paused, cl.rewind)
	}
	if _, _, err := q.batches(records[17:19]); !errors.Is(err, kafkastats.ErrOffset) {
		t.Fatal("retried past failed offset")
	}
	var order []string
	q.handle = func(_ context.Context, b []Command) error {
		for _, cmd := range b {
			order = append(order, cmd.Send.ClientMsgId)
		}
		return nil
	}
	if err := q.process(t.Context(), cl, fetched(records[16:19]...), false); err != nil {
		t.Fatal(err)
	}
	if cl.commits[0] != 19 || !slices.Equal(order, []string{"16", "17", "18"}) {
		t.Fatalf("bad replay order: %v", order)
	}
}

func TestPoisonAndCommitFailure(t *testing.T) {
	q := newConsumer(t)
	first := makeRecord(t, q, "g-0", 0)
	broken := makeRecord(t, q, "g-0", 1)
	broken.Value = nil
	last := makeRecord(t, q, "g-0", 2)
	handled := 0
	q.handle = func(_ context.Context, b []Command) error { handled += len(b); return nil }
	cl := &fakeCommitter{brokerError: errors.New("session revoked")}
	batch := fetched(first, broken, last)
	if err := q.process(t.Context(), cl, batch, false); err != p.Unavailable || q.next[0] != 0 {
		t.Fatal("advanced after failed commit")
	}
	cl.brokerError = nil
	if err := q.process(t.Context(), cl, batch, false); err != nil {
		t.Fatal(err)
	}
	if handled != 2 || q.next[0] != 1 || cl.rewind[0].Offset != 1 {
		t.Fatal("bad prefix after replay")
	}
	if err := q.process(t.Context(), cl, kgo.NewErrFetch(kerr.OffsetOutOfRange), false); err != p.Unavailable {
		t.Fatal("retention gap ignored")
	}
}

func TestGroupSessionNotification(t *testing.T) {
	q := newConsumer(t)
	cl := new(fakeCommitter)
	transient := kgo.NewErrFetch(&kgo.ErrGroupSession{Err: kerr.CoordinatorNotAvailable})
	if err := q.process(t.Context(), cl, transient, false); err != nil {
		t.Fatalf("empty session notification discarded a rejoining member: %v", err)
	}
	lost := kgo.NewErrFetch(&kgo.ErrGroupSession{Err: kafkastats.ErrOffset})
	if err := q.process(t.Context(), cl, lost, false); err != p.Unavailable {
		t.Fatal("session notification masked an expired offset")
	}
	mixed := append(transient, fetched(makeRecord(t, q, "g-0", 0))...)
	if err := q.process(t.Context(), cl, mixed, false); err != p.Unavailable || len(cl.commits) != 0 || q.next[0] != 0 {
		t.Fatal("ambiguous fetch advanced a partition")
	}
	if heartbeat+handleBudget+commitBudget >= memberTimeout {
		t.Fatal("drain budget must leave room for heartbeats")
	}
}

// Two conversations share partition zero. A failure in g-3 must not let a
// later g-0 offset hide the hole, even if all g-0 commands committed first.
func TestInterleavedFailureCommitsOnlyDurablePrefix(t *testing.T) {
	q := newConsumer(t)
	var records []*kgo.Record
	for i := range 40 {
		cid := []string{"g-0", "g-3"}[i%2]
		r := makeRecord(t, q, cid, int64(i))
		if r.Partition != 0 {
			t.Fatal("fixture must share a partition")
		}
		records = append(records, r)
	}
	cl := new(fakeCommitter)
	var got [2][]string
	q.handle = func(_ context.Context, commands []Command) error {
		if len(commands) == 0 || len(commands) > 16 {
			t.Errorf("bad batch size %d", len(commands))
		}
		cid := commands[0].Send.ConversationId
		index := 0
		if cid == "g-3" {
			index = 1
		}
		for _, cmd := range commands {
			if cmd.Send.ConversationId != cid {
				t.Error("mixed conversations in one transaction")
			}
			got[index] = append(got[index], cmd.Send.ClientMsgId)
		}
		if index == 1 && commands[0].Send.ClientMsgId == "33" {
			return p.Unavailable
		}
		return nil
	}
	if err := q.process(t.Context(), cl, fetched(records...), false); err != nil {
		t.Fatal(err)
	}
	if cl.commits[0] != 33 || cl.rewind[0].Offset != 33 || q.next[0] != 33 {
		t.Fatal("advanced past the first incomplete offset", cl.commits, cl.rewind)
	}
	for i := range 40 {
		if got[i%2][i/2] != fmt.Sprint(i) {
			t.Fatal("order changed within conversation")
		}
	}
	q.handle = func(_ context.Context, b []Command) error { return nil }
	if err := q.process(t.Context(), cl, fetched(records[33:]...), false); err != nil || cl.commits[0] != 40 {
		t.Fatal("failed to replay partial batch", err)
	}
}

func TestCorruptCommandBlocksFollowingConversations(t *testing.T) {
	q := newConsumer(t)
	first := makeRecord(t, q, "g-0", 0)
	bad := makeRecord(t, q, "g-3", 1)
	bad.Value = nil
	later := makeRecord(t, q, "g-0", 2)
	q.handle = func(_ context.Context, b []Command) error {
		if len(b) != 1 || b[0].Send.ClientMsgId != "0" {
			t.Error("read past unauthenticated command")
		}
		return nil
	}
	cl := new(fakeCommitter)
	if err := q.process(t.Context(), cl, fetched(first, bad, later), false); err != nil || cl.commits[0] != 1 {
		t.Fatal("bad commit", err)
	}
}

func TestDynamicDeliveryBoundaries(t *testing.T) {
	q := newConsumer(t)
	q.batchSize = 64
	commands := make([]Command, 135)
	for i := range commands {
		commands[i] = exampleCommand()
		commands[i].Send.ClientMsgId = fmt.Sprint(i)
	}
	var sizes []int
	handled := 0
	q.handle = func(_ context.Context, batch []Command) error {
		sizes = append(sizes, len(batch))
		for _, v := range batch {
			if v.Send.ClientMsgId != fmt.Sprint(handled) {
				t.Fatal("delivery reordered commands")
			}
			handled++
		}
		return nil
	}
	if n := q.deliver(t.Context(), commands); n != len(commands) || !slices.Equal(sizes, []int{64, 64, 7}) {
		t.Fatal(n, sizes)
	}
	q.batchSize = 32
	if len(q.prefix(commands)) != 32 || len(q.prefix(commands[:1])) != 1 {
		t.Fatal("ignored operator cap or blocked light batch")
	}
	for _, cmd := range commands {
		cmd.Send.Text = strings.Repeat("🟡", 4096)
	}
	prefix := q.prefix(commands)
	if len(prefix) >= 32 || len(prefix) < 1 {
		t.Fatalf("no byte bound, got %d", len(prefix))
	}
	size := 0
	for _, cmd := range prefix {
		size += proto.Size(cmd.Send)
	}
	if size > maxBatchBytes || size+proto.Size(commands[len(prefix)].Send) <= maxBatchBytes {
		t.Fatal("did not choose largest safe byte prefix", size)
	}
}

func TestLargeBatchFailureCommitsExactlyOnePrefix(t *testing.T) {
	q := newConsumer(t)
	q.batchSize = 64
	cl := new(fakeCommitter)
	var records []*kgo.Record
	for i := range 130 {
		records = append(records, makeRecord(t, q, "g-0", int64(i)))
	}
	q.handle = func(_ context.Context, batch []Command) error {
		if batch[0].Send.ClientMsgId == "64" {
			return p.Unavailable
		}
		return nil
	}
	if err := q.process(t.Context(), cl, fetched(records...), false); err != nil {
		t.Fatal(err)
	}
	if cl.commits[0] != 64 || cl.rewind[0].Offset != 64 || q.next[0] != 64 {
		t.Fatal("advanced over failed large batch", cl.commits, cl.rewind)
	}
}
