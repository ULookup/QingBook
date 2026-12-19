package writequeue

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	p "qingbook/internal/platform"
	"qingbook/internal/platform/kafkastats"
)

type fakeBroker struct {
	begin, end, next []int64
	unavailable      bool
	produce          func(*kgo.Record, func(*kgo.Record, error))
}

func (b *fakeBroker) TryProduce(_ context.Context, r *kgo.Record, callback func(*kgo.Record, error)) {
	b.produce(r, callback)
}
func (*fakeBroker) Close() {}
func (b *fakeBroker) Request(_ context.Context, req kmsg.Request) (kmsg.Response, error) {
	if b.unavailable {
		return nil, errors.New("internal broker detail")
	}
	switch r := req.(type) {
	case *kmsg.MetadataRequest:
		if r.AllowAutoTopicCreation {
			return nil, errors.New("unexpected topic creation")
		}
		t := kmsg.MetadataResponseTopic{Topic: r.Topics[0].Topic}
		for i := range b.end {
			t.Partitions = append(t.Partitions, kmsg.MetadataResponseTopicPartition{Partition: int32(i)})
		}
		return &kmsg.MetadataResponse{Topics: []kmsg.MetadataResponseTopic{t}}, nil
	case *kmsg.OffsetFetchRequest:
		if r.Group != Group {
			return nil, errors.New("wrong group")
		}
		if b.next == nil {
			return nil, kerr.GroupIDNotFound
		}
		t := kmsg.OffsetFetchResponseTopic{Topic: r.Topics[0].Topic}
		for i, v := range b.next {
			t.Partitions = append(t.Partitions, kmsg.OffsetFetchResponseTopicPartition{Partition: int32(i), Offset: v})
		}
		return &kmsg.OffsetFetchResponse{Topics: []kmsg.OffsetFetchResponseTopic{t}}, nil
	case *kmsg.ListOffsetsRequest:
		data := b.end
		if r.Topics[0].Partitions[0].Timestamp == -2 {
			data = b.begin
		}
		t := kmsg.ListOffsetsResponseTopic{Topic: r.Topics[0].Topic}
		for i, v := range data {
			t.Partitions = append(t.Partitions, kmsg.ListOffsetsResponseTopicPartition{Partition: int32(i), Offset: v})
		}
		return &kmsg.ListOffsetsResponse{Topics: []kmsg.ListOffsetsResponseTopic{t}}, nil
	default:
		panic("unexpected Kafka request")
	}
}

func testProducer(t *testing.T, b *fakeBroker) *Producer {
	c := testConfig()
	q := &Producer{client: b, codec: testCodec(t, c), ready: make(chan struct{}), timeout: time.Second, gate: admission{partitions: c.Partitions, limit: int64(c.MaxLag)}}
	q.probe(t.Context())
	close(q.ready)
	return q
}

func TestLagAndFailClosed(t *testing.T) {
	ctx := t.Context()
	for _, x := range []struct {
		beg, end, next []int64
		lag            int64
		err            error
	}{
		{[]int64{0, 0}, []int64{0, 0}, nil, 0, nil},
		{[]int64{0, 0}, []int64{10, 4}, nil, 14, nil},
		{[]int64{2, 0}, []int64{10, 4}, []int64{7, -1}, 7, nil},
		{[]int64{2, 0}, []int64{10, 4}, []int64{1, 0}, 0, kafkastats.ErrOffset},
		{[]int64{2, 0}, []int64{10, 4}, nil, 0, kafkastats.ErrOffset},
		{[]int64{0, 0}, []int64{10, 4}, []int64{11, 1}, 0, kafkastats.ErrOffset},
		{[]int64{0}, []int64{10, 4}, []int64{0, 0}, 0, kafkastats.ErrUnavailable},
		{[]int64{0, 0}, []int64{10, 4}, []int64{7}, 0, kafkastats.ErrUnavailable},
	} {
		b := &fakeBroker{begin: x.beg, end: x.end, next: x.next}
		lag, err := kafkastats.GroupLag(ctx, b, Topic, Group)
		if lag != x.lag || err != x.err {
			t.Errorf("positions %v/%v/%v: got lag %d, err %v", x.beg, x.end, x.next, lag, err)
		}
	}
	b := &fakeBroker{begin: []int64{0, 0}, end: []int64{5, 3}}
	q := testProducer(t, b)
	m := exampleCommand()
	send := func(want error) {
		t.Helper()
		ack, err := q.Enqueue(m.Context(ctx), m.Send)
		if err != want || ack.Token != "" {
			t.Fatalf("got %v, expected %v", err, want)
		}
	}
	send(p.Limited)
	b.end = []int64{0, 0, 0}
	q.probe(ctx)
	send(p.Unavailable)
	b.end = []int64{3, 1}
	q.probe(ctx)
	q.gate.validUntil = time.Now().Add(-time.Second)
	send(p.Unavailable)
	b.unavailable = true
	q.probe(ctx)
	send(p.Unavailable)
}

func TestAdmissionBoundAcrossConcurrentSends(t *testing.T) {
	b := &fakeBroker{begin: []int64{0, 0}, end: []int64{4, 2}}
	b.produce = func(r *kgo.Record, done func(*kgo.Record, error)) { done(r, nil) }
	q := testProducer(t, b)
	var sent atomic.Int32
	var group sync.WaitGroup
	for range 64 {
		group.Go(func() {
			m := exampleCommand()
			ack, err := q.Enqueue(m.Context(t.Context()), m.Send)
			switch err {
			case nil:
				if ack.Digest != p.Digest(m.Send) || ack.Token == "" {
					t.Error("missing receipt")
				}
				sent.Add(1)
			case p.Limited:
			default:
				t.Errorf("unexpected admission: %v", err)
			}
		})
	}
	group.Wait()
	if sent.Load() != 2 || q.gate.inflight != 0 {
		t.Fatalf("expected 2 admissions, got %d", sent.Load())
	}
}

func TestAmbiguousAckAndBufferLimits(t *testing.T) {
	m := exampleCommand()
	ctx := m.Context(t.Context())
	b := &fakeBroker{begin: []int64{0, 0}, end: []int64{0, 0}}
	q := testProducer(t, b)
	q.timeout = 25 * time.Millisecond
	var late func()
	b.produce = func(r *kgo.Record, done func(*kgo.Record, error)) { late = func() { done(r, nil) } }
	ack, err := q.Enqueue(ctx, m.Send)
	if err != p.Unavailable || ack.Token != "" || late == nil || q.gate.inflight != 1 {
		t.Fatal("ambiguous delivery was acknowledged or untracked")
	}
	late()
	if q.gate.inflight != 0 {
		t.Fatal("inflight reservation leaked")
	}
	b.produce = func(r *kgo.Record, done func(*kgo.Record, error)) { done(r, kgo.ErrMaxBuffered) }
	if _, err := q.Enqueue(ctx, m.Send); err != p.Limited {
		t.Fatalf("full buffer: %v", err)
	}
	b.produce = func(r *kgo.Record, done func(*kgo.Record, error)) { done(r, errors.New("private detail")) }
	if _, err := q.Enqueue(ctx, m.Send); err != p.Unavailable {
		t.Fatal("unsafe broker error")
	}
	if _, err := q.Enqueue(ctx, nil); err != p.Invalid || q.gate.inflight != 0 {
		t.Fatal("invalid send left a reservation")
	}
}

func TestStalledHeadIgnoresProgressOnOtherPartitions(t *testing.T) {
	var a admission
	now := time.Now()
	for _, step := range []struct {
		at      int
		pending map[int32]int64
		stalled int
	}{
		{0, map[int32]int64{0: 0, 1: 12}, 0},
		{2, map[int32]int64{0: 0, 1: 42}, 2},
		{5, map[int32]int64{0: 0, 1: 78}, 5},
		{9, map[int32]int64{0: 1, 1: 78}, 4},
		{10, map[int32]int64{0: 1}, 1},
		{14, nil, 0},
		{15, map[int32]int64{0: 1}, 0},
	} {
		got := a.stalled(now.Add(time.Duration(step.at)*time.Second), step.pending)
		if got != time.Duration(step.stalled)*time.Second {
			t.Fatalf("at %ds, stalled %v, want %ds", step.at, got, step.stalled)
		}
	}
}
