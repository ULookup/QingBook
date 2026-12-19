package writequeue

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	p "qingbook/internal/platform"
	"qingbook/internal/platform/kafkastats"
	messagepb "qingbook/internal/services/message/proto"
)

const (
	probeInterval = time.Second
	probeTimeout  = 2 * time.Second
)

var (
	partitionLag = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "qs_write_partition_lag", Help: "Uncommitted write commands by partition at the latest valid probe.",
	}, []string{"partition"})
	partitionOldest = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "qs_write_partition_oldest_seconds", Help: "Observed age of the oldest pending write by partition, including progress with growing lag.",
	}, []string{"partition"})
	partitionStall = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "qs_write_partition_stalled_seconds", Help: "Observed seconds with backlog and no offset progress by write partition.",
	}, []string{"partition"})
)

type publisher interface {
	kmsg.Requestor
	TryProduce(context.Context, *kgo.Record, func(*kgo.Record, error))
	Close()
}

type Producer struct {
	client  publisher
	codec   *codec
	timeout time.Duration
	gate    admission
	ready   chan struct{}
	done    chan struct{}
	stop    context.CancelFunc
	once    sync.Once
}

func NewProducer(c Config) (*Producer, error) {
	codec, err := c.codec()
	if err != nil {
		return nil, err
	}
	// franz-go enables idempotence by default. Bound both record count and
	// bytes, and use TryProduce so a full buffer cannot stall gateway RPCs.
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.Seeds...), kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.StopProducerOnDataLossDetected(),
		kgo.MaxBufferedBytes(8<<20), kgo.MaxBufferedRecords(512),
		kgo.ProducerBatchCompression(kgo.NoCompression()),
		kgo.ProduceRequestTimeout(max(c.Timeout, 100*time.Millisecond)),
		kgo.RecordDeliveryTimeout(max(c.Timeout, time.Second)))
	if err != nil {
		return nil, errConfig
	}
	q := &Producer{
		client: cl, codec: codec, timeout: c.Timeout,
		gate: admission{partitions: c.Partitions, limit: int64(c.MaxLag),
			partitionLimit: int64(c.MaxPartitionLag), conversationLimit: int64(c.MaxConversationLag), maxAge: c.MaxPendingAge},
		ready: make(chan struct{}), done: make(chan struct{}),
	}
	p.Gauges.WithLabelValues("write_queue_lag_limit").Set(float64(c.MaxLag))
	p.Gauges.WithLabelValues("write_queue_partition_lag_limit").Set(float64(c.MaxPartitionLag))
	p.Gauges.WithLabelValues("write_queue_conversation_lag_limit").Set(float64(c.MaxConversationLag))
	p.Gauges.WithLabelValues("write_queue_age_seconds_limit").Set(c.MaxPendingAge.Seconds())
	for _, kind := range []string{"conversation", "partition", "age"} {
		p.Add("write_queue_"+kind+"_backpressure", 0)
	}
	p.Gauges.WithLabelValues("write_queue_inflight").Add(0)
	p.Gauges.WithLabelValues("write_queue_lag_valid").Set(0)
	ctx, stop := context.WithCancel(context.Background())
	q.stop = stop
	go q.watch(ctx)
	return q, nil
}

func (q *Producer) Close() {
	q.once.Do(func() {
		q.stop()
		<-q.done
		q.gate.Lock()
		q.gate.validUntil = time.Time{}
		q.gate.Unlock()
		q.client.Close()
	})
}

func (q *Producer) watch(ctx context.Context) {
	defer close(q.done)
	defer p.Gauges.WithLabelValues("write_queue_lag_valid").Set(0)
	tick := time.NewTicker(probeInterval)
	defer tick.Stop()
	for first := true; ; first = false {
		read, stop := context.WithTimeout(ctx, probeTimeout)
		q.probe(read)
		stop()
		if first {
			close(q.ready)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (q *Producer) probe(ctx context.Context) {
	a := &q.gate
	a.Lock()
	// Reserve concurrent completions unless their offsets are already
	// covered by the new broker watermark.
	before, expected := a.completed, a.partitions
	a.Unlock()
	sample, err := kafkastats.Sample(ctx, q.client, q.codec.topic, Group, expected)
	a.Lock()
	defer a.Unlock()
	if err != nil || ctx.Err() != nil {
		a.validUntil = time.Time{}
		p.Gauges.WithLabelValues("write_queue_lag_valid").Set(0)
		if !errors.Is(ctx.Err(), context.Canceled) {
			p.Count("write_queue_lag_failure")
			if errors.Is(err, kafkastats.ErrOffset) {
				p.Count("write_queue_offset_failure")
			}
		}
		return
	}
	a.before, a.lag, a.partitions = a.completed, sample.Lag, sample.Partitions
	now := time.Now()
	a.validUntil = now.Add(probeInterval + probeTimeout)
	p.Gauges.WithLabelValues("write_queue_lag").Set(float64(sample.Lag))
	p.Gauges.WithLabelValues("write_queue_stalled_seconds").Set(a.stalled(now, sample.Pending).Seconds())
	var oldest time.Duration
	for part, records := range sample.ByPartition {
		label := strconv.Itoa(int(part))
		budget := a.budget(part)
		age := budget.sample(now, before, sample.Pending[part], records)
		a.before -= budget.unsampled
		oldest = max(oldest, age)
		partitionOldest.WithLabelValues(label).Set(age.Seconds())
		partitionLag.WithLabelValues(label).Set(float64(records))
		seconds := 0.0
		if h, pending := a.heads[part]; pending {
			seconds = now.Sub(h.since).Seconds()
		}
		partitionStall.WithLabelValues(label).Set(seconds)
	}
	p.Gauges.WithLabelValues("write_queue_oldest_seconds").Set(oldest.Seconds())
	p.Gauges.WithLabelValues("write_queue_lag_valid").Set(1)
}

// Enqueue returns a verifiable receipt only after the broker acknowledges the
// record. A timeout is ambiguous. Retry using the same payload and client ID.
func (q *Producer) Enqueue(ctx context.Context, req *messagepb.Send) (receipt Receipt, err error) {
	started := time.Now()
	traceID := p.Who(ctx).Trace
	ctx, span := p.Start(ctx, "write_queue.publish")
	defer func() {
		p.Finish(span, err)
		p.Observe("write_queue_publish", time.Since(started))
		switch err {
		case nil:
			p.Count("write_queue_accepted")
		case p.Limited:
			p.Count("write_queue_backpressure")
		case p.Unavailable:
			p.Count("write_queue_publish_failure")
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, q.timeout)
	defer cancel()
	select {
	case <-ctx.Done():
		return Receipt{}, p.Unavailable
	case <-q.ready:
	}
	reservation, n, err := q.gate.reserve(req.GetConversationId())
	if err != nil {
		return Receipt{}, err
	}
	m := Command{UID: p.UID(ctx), Trace: traceID, Parent: p.TraceParent(ctx), Send: req, CreatedAt: p.Now()}
	r, digest, err := q.codec.encode(m, n)
	if err != nil || ctx.Err() != nil {
		q.gate.finish(reservation, false, -1)
		if err != nil {
			return Receipt{}, err
		}
		return Receipt{}, p.Unavailable
	}
	// The deadline bounds the RPC even if an idempotent produce must wait for
	// an in-flight batch to resolve. One caller's cancellation must not cancel
	// another caller's batched write. Keep the reservation until the callback.
	ack := make(chan error, 1)
	q.client.TryProduce(context.Background(), r, func(published *kgo.Record, e error) {
		offset := int64(-1)
		if e == nil {
			if published == nil || published.Partition != reservation.partition || published.Offset < 0 {
				e = p.Unavailable
			} else {
				offset = published.Offset
			}
		}
		q.gate.finish(reservation, !errors.Is(e, kgo.ErrMaxBuffered), offset)
		ack <- e
	})
	select {
	case <-ctx.Done():
		return Receipt{}, p.Unavailable
	case err = <-ack:
		if errors.Is(err, kgo.ErrMaxBuffered) {
			return Receipt{}, p.Limited
		}
		if err != nil {
			return Receipt{}, p.Unavailable
		}
		return q.codec.receipt(m, digest), nil
	}
}
