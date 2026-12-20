package events

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace"
	p "qingbook/internal/platform"
	"qingbook/internal/platform/kafkastats"
)

const (
	PushGroup      = "qs-push"
	ProjectorGroup = "qs-conversation-projector"
	SpaceGroup     = "qs-space-projector"
	CalendarGroup  = "qs-calendar-projector"
)

var lag = promauto.NewGaugeVec(prometheus.GaugeOpts{Name: "qs_kafka_fetch_lag", Help: "Difference between partition high watermark and last fetched batch end. Use broker group lag for scaling."}, []string{"group", "partition"})

var (
	groupLag = promauto.NewGaugeVec(prometheus.GaugeOpts{Name: "qs_kafka_committed_lag", Help: "Total broker end offsets minus committed offsets of this event group, sampled once per replica. Use max, not sum, across replicas."}, []string{"group"})
	lagValid = promauto.NewGaugeVec(prometheus.GaugeOpts{Name: "qs_kafka_committed_lag_valid", Help: "Whether the latest full group lag probe succeeded."}, []string{"group"})
)

// A blocked projector is precisely when the last fetch watermark stops
// updating. Probe independently of Poll and never interpret a failed probe
// as an empty queue. This goroutine cannot advance or rewind consumer offsets.
func sampleLag(ctx context.Context, cl *kgo.Client, topic, group string) {
	tick := time.NewTicker(10 * time.Second)
	defer tick.Stop()
	valid := lagValid.WithLabelValues(group)
	defer valid.Set(0)
	for ctx.Err() == nil {
		probe, cancel := context.WithTimeout(ctx, 3*time.Second)
		n, err := kafkastats.GroupLag(probe, cl, topic, group)
		cancel()
		if err == nil {
			groupLag.WithLabelValues(group).Set(float64(n))
			valid.Set(1)
		} else {
			valid.Set(0)
			if ctx.Err() == nil {
				p.Count("event_group_lag_failure")
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

type Producer struct {
	*kgo.Client
	topic string
}

func NewProducer(seeds []string, topic string) (*Producer, error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(seeds...), kgo.DefaultProduceTopic(topic), kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)), kgo.RecordDeliveryTimeout(12*time.Second), kgo.ProduceRequestTimeout(8*time.Second))
	if err != nil {
		return nil, err
	}
	return &Producer{cl, topic}, nil
}

func (k *Producer) Publish(ctx context.Context, batch []p.Event) error {
	return k.PublishTopics(ctx, batch, RecommendationTopic)
}

// Acknowledge the outbox only after both topics have broker confirmation.
// If just one succeeds, replay is safe in both projections.
func (k *Producer) PublishTopics(ctx context.Context, batch []p.Event, rankingTopic string) (err error) {
	finish := traceBatch(ctx, batch, "outbox.publish")
	defer func() { finish(err) }()
	shared, ranking := SplitTopics(batch)
	if len(ranking) > 0 && (rankingTopic == "" || rankingTopic == k.topic) {
		return p.Invalid
	}
	records := make([]*kgo.Record, 0, len(shared)+len(ranking))
	for _, route := range []struct {
		topic  string
		events []p.Event
	}{{k.topic, shared}, {rankingTopic, ranking}} {
		for _, e := range route.events {
			data, err := json.Marshal(e)
			if err != nil {
				return err
			}
			records = append(records, &kgo.Record{Topic: route.topic, Key: []byte(e.Key), Value: data})
		}
	}
	return k.ProduceSync(ctx, records...).FirstErr()
}

func Consume(ctx context.Context, seeds []string, topic, group string, process Handler) error {
	cl, e := kgo.NewClient(kgo.SeedBrokers(seeds...), kgo.ConsumeTopics(topic), kgo.ConsumerGroup(group),
		kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(100*time.Millisecond), kgo.RebalanceTimeout(60*time.Second))
	if e != nil {
		return e
	}
	defer cl.CloseAllowingRebalance()
	monitor, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		sampleLag(monitor, cl, topic, group)
	}()
	defer func() { stop(); <-done }()
	for ctx.Err() == nil {
		f := cl.PollRecords(ctx, 256)
		if len(f.Errors()) > 0 && ctx.Err() == nil {
			p.Count("kafka_fetch_error")
		}
		records := f.Records()
		if len(records) == 0 {
			cl.AllowRebalance()
			if len(f.Errors()) > 0 {
				Pause(ctx, time.Second)
			}
			continue
		}
		f.EachPartition(func(part kgo.FetchTopicPartition) {
			if n := len(part.Records); n != 0 {
				lag.WithLabelValues(group, strconv.Itoa(int(part.Partition))).Set(float64(max(0, part.HighWatermark-part.Records[n-1].Offset-1)))
			}
		})
		// Finish a polled batch during graceful termination. Never move past
		// failed work. On failure leave the group and replay from committed offsets.
		work, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		err := handleBatch(work, group, records, process)
		if err == nil {
			err = cl.CommitRecords(work, records...)
		}
		cancel()
		cl.AllowRebalance()
		if err != nil {
			p.Count("kafka_batch_failure")
			return err
		}
	}
	return nil
}

func handleBatch(ctx context.Context, group string, records []*kgo.Record, process Handler) error {
	batch := make([]p.Event, 0, len(records))
	for _, record := range records {
		var e p.Event
		if json.Unmarshal(record.Value, &e) != nil || e.Schema != 1 || e.ID == "" || e.Key != string(record.Key) {
			return errors.New("invalid event envelope")
		}
		p.Observe(group+"_queue", time.Since(time.UnixMilli(e.Time)))
		batch = append(batch, e)
	}
	finish := traceBatch(ctx, batch, group+".consume")
	err := process(ctx, batch)
	finish(err)
	return err
}

func traceBatch(ctx context.Context, batch []p.Event, name string) func(error) {
	var spans []trace.Span
	for i := range batch {
		child, span := p.Continue(ctx, batch[i].Parent, name)
		if span != nil {
			spans = append(spans, span)
			batch[i].Parent = p.TraceParent(child)
		}
	}
	return func(e error) {
		for _, span := range spans {
			p.Finish(span, e)
		}
	}
}
