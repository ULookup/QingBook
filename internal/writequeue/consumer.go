package writequeue

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/protobuf/proto"
	p "qingbook/internal/platform"
	"qingbook/internal/platform/kafkastats"
)

// Handler processes up to 64 ordered commands for one conversation.
// Different conversations may be processed concurrently. Return nil only
// after every outcome is durable, including any permanent business rejection.
// Redelivery after a failed database write or lost offset commit is expected.
type Handler func(context.Context, []Command) error

const (
	// Heartbeats run independently of SQL processing. Keep the whole drain
	// plus one heartbeat under the member timeout, and allow a longer broker
	// rebalance window for the last commit and cooperative revocation.
	heartbeat     = 3 * time.Second
	memberTimeout = 20 * time.Second
	handleBudget  = 12 * time.Second
	commitBudget  = 3 * time.Second
	// Bound the plaintext size as well as the command count, so a run of
	// maximum-size messages cannot monopolize a database transaction.
	maxBatchBytes = 256 << 10
)

var batchSizes = promauto.NewHistogram(prometheus.HistogramOpts{
	Name: "qs_write_batch_messages", Help: "Number of ordered commands per writer transaction attempt.",
	Buckets: []float64{1, 2, 4, 8, 16, 24, 32, 48, 64},
})

type consumer struct {
	codec     *codec
	handle    Handler
	batchSize int
	// Rebalance callbacks run on the Kafka client's goroutines.
	mu         sync.Mutex
	partitions int
	next       map[int32]int64
	retry      map[int32]time.Time
}

func Consume(ctx context.Context, c Config, h Handler) error {
	codec, err := c.codec()
	if err != nil {
		return err
	}
	if h == nil {
		return errConfig
	}
	q := consumer{codec: codec, handle: h, batchSize: c.BatchSize, partitions: c.Partitions, next: make(map[int32]int64), retry: make(map[int32]time.Time)}
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.Seeds...), kgo.ConsumeTopics(c.Topic), kgo.ConsumerGroup(Group),
		kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.RebalanceTimeout(60*time.Second),
		kgo.SessionTimeout(memberTimeout), kgo.HeartbeatInterval(heartbeat),
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()), kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.OnOffsetsFetched(q.assigned), kgo.MaxConcurrentFetches(2),
		kgo.FetchMaxWait(100*time.Millisecond), kgo.BrokerMaxReadBytes(8<<20),
		kgo.FetchMaxBytes(4<<20), kgo.FetchMaxPartitionBytes(2*maxBatchBytes))
	if err != nil {
		return errConfig
	}
	defer cl.CloseAllowingRebalance()
	for ctx.Err() == nil {
		poll, cancel := q.pollContext(ctx, cl)
		fetches := cl.PollRecords(poll, 256)
		expired := errors.Is(poll.Err(), context.DeadlineExceeded)
		cancel()
		err := q.process(ctx, cl, fetches, expired)
		cl.AllowRebalance()
		if err != nil && ctx.Err() == nil {
			return p.Unavailable
		}
	}
	return nil
}

// Confirm the assigned offsets before franz-go positions a new group at the
// beginning of its log. Missing commits are safe only if offset zero remains.
func (q *consumer) assigned(ctx context.Context, cl *kgo.Client, resp *kmsg.OffsetFetchResponse) error {
	if len(resp.Topics) == 0 && resp.ErrorCode == 0 {
		return nil
	}
	ctx, stop := context.WithTimeout(ctx, probeTimeout)
	defer stop()
	q.mu.Lock()
	width := q.partitions
	q.mu.Unlock()
	n, next, err := kafkastats.Assignment(ctx, cl, q.codec.topic, width, resp)
	if err != nil {
		if errors.Is(err, kafkastats.ErrOffset) {
			p.Count("write_queue_offset_failure")
		}
		p.Count("write_queue_fetch_failure")
		return err
	}
	q.mu.Lock()
	q.partitions = n
	for part, offset := range next {
		q.next[part] = offset
	}
	q.mu.Unlock()
	return nil
}

// Back off only partitions whose prefix could not be processed. A timeout
// here wakes PollRecords even when every assigned partition is paused.
func (q *consumer) pollContext(ctx context.Context, cl *kgo.Client) (context.Context, context.CancelFunc) {
	var resume []int32
	var earliest time.Time
	now := time.Now()
	for part, t := range q.retry {
		if !t.After(now) {
			resume = append(resume, part)
			delete(q.retry, part)
		} else if earliest.IsZero() || t.Before(earliest) {
			earliest = t
		}
	}
	if len(resume) > 0 {
		cl.ResumeFetchPartitions(map[string][]int32{q.codec.topic: resume})
	}
	if earliest.IsZero() {
		return context.WithCancel(ctx)
	}
	return context.WithDeadline(ctx, earliest)
}

type committer interface {
	CommitRecords(context.Context, ...*kgo.Record) error
	PauseFetchPartitions(map[string][]int32) map[string][]int32
	SetOffsets(map[string]map[int32]kgo.EpochOffset)
}

type partBatch struct {
	records []*kgo.Record
	done    int
}

// The command topic is append-only, without compaction or transactional
// producers. Never acknowledge a later offset across a hole in this log.
func (q *consumer) batches(records []*kgo.Record) (map[int32]*partBatch, int, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	parts := make(map[int32]*partBatch)
	for _, r := range records {
		b := parts[r.Partition]
		if b == nil {
			b = new(partBatch)
			parts[r.Partition] = b
		}
		position, known := q.next[r.Partition]
		if !known || r.Topic != q.codec.topic || r.Offset != position+int64(len(b.records)) {
			return nil, 0, kafkastats.ErrOffset
		}
		b.records = append(b.records, r)
	}
	return parts, q.partitions, nil
}

func (q *consumer) process(ctx context.Context, cl committer, f kgo.Fetches, expired bool) error {
	for _, e := range f.Errors() {
		if ctx.Err() != nil {
			return nil
		}
		if expired && errors.Is(e.Err, context.DeadlineExceeded) {
			continue
		}
		var loss *kgo.ErrDataLoss
		var session *kgo.ErrGroupSession
		p.Count("write_queue_fetch_failure")
		if errors.Is(e.Err, kerr.OffsetOutOfRange) || errors.Is(e.Err, kafkastats.ErrOffset) || errors.As(e.Err, &loss) {
			p.Count("write_queue_offset_failure")
		} else if errors.As(e.Err, &session) && f.NumRecords() == 0 {
			// franz-go invalidates the lost assignment and retries JoinGroup
			// with its existing member ID. Replacing the client here would
			// leave that ID behind until the broker expires it. Never ignore
			// a poll containing records or a missing offset.
			continue
		}
		return p.Unavailable
	}
	parts, width, err := q.batches(f.Records())
	if err != nil {
		p.Count("write_queue_offset_failure")
		return err
	}
	if len(parts) == 0 {
		return nil
	}

	// Bound time spent blocking rebalance callbacks, and drain a polled
	// batch even on graceful shutdown. Reserve a separate commit budget.
	drain := context.WithoutCancel(ctx)
	work, stop := context.WithTimeout(drain, handleBudget)
	started := time.Now()
	q.dispatch(work, parts, width)
	p.Observe("write_queue_dispatch", time.Since(started))
	stop()

	var last []*kgo.Record
	var paused []int32
	rewind := make(map[int32]kgo.EpochOffset)
	var count int
	for part, b := range parts {
		if b.done > 0 {
			last = append(last, b.records[b.done-1])
			count += b.done
		}
		if b.done < len(b.records) {
			failed := b.records[b.done]
			paused = append(paused, part)
			rewind[part] = kgo.EpochOffset{Epoch: -1, Offset: failed.Offset}
		}
	}
	if len(last) > 0 {
		commit, cancel := context.WithTimeout(drain, commitBudget)
		start := time.Now()
		err := cl.CommitRecords(commit, last...)
		cancel()
		p.Observe("write_queue_commit", time.Since(start))
		if err != nil {
			p.Count("write_queue_commit_failure")
			return p.Unavailable
		}
		p.Add("write_queue_consumed", count)
		q.mu.Lock()
		for _, r := range last {
			q.next[r.Partition] = r.Offset + 1
		}
		q.mu.Unlock()
	}
	if len(paused) > 0 {
		// SetOffsets changes only local fetch positions. The next poll must
		// see each failed offset again. Rebalances resume at broker commits.
		cl.PauseFetchPartitions(map[string][]int32{q.codec.topic: paused})
		cl.SetOffsets(map[string]map[int32]kgo.EpochOffset{q.codec.topic: rewind})
		for _, part := range paused {
			q.retry[part] = time.Now().Add(time.Second)
		}
	}
	return nil
}

// A fetch may contain only one partition with many interleaved conversations.
// Decode its readable prefix, preserving order within each conversation. Never
// start work after a record whose identity or routing could not be verified.
type conversationBatch struct {
	part     *partBatch
	commands []Command
	indexes  []int
	done     int
}

func (q *consumer) dispatch(ctx context.Context, parts map[int32]*partBatch, width int) {
	var batches []*conversationBatch
	for _, part := range parts {
		byCID := make(map[string]*conversationBatch)
		for index, record := range part.records {
			cmd, err := q.codec.decode(record, width)
			if err != nil {
				p.Count("write_queue_decode_failure")
				break
			}
			cid := cmd.Send.ConversationId
			b := byCID[cid]
			if b == nil {
				b = &conversationBatch{part: part}
				batches = append(batches, b)
				byCID[cid] = b
			}
			b.commands = append(b.commands, cmd)
			b.indexes = append(b.indexes, index)
			part.done++
		}
	}
	// Dispatch long serial runs first so other workers can drain short
	// conversations during the same poll, before committing the prefix.
	p.Add("write_queue_poll_conversations", len(batches))
	slices.SortStableFunc(batches, func(a, b *conversationBatch) int {
		return len(b.commands) - len(a.commands)
	})
	var workers sync.WaitGroup
	jobs := make(chan *conversationBatch)
	for range min(8, len(batches)) {
		workers.Go(func() {
			for b := range jobs {
				b.done = q.deliver(ctx, b.commands)
			}
		})
	}
	for _, b := range batches {
		jobs <- b
	}
	close(jobs)
	workers.Wait()
	// Commit only the contiguous durable prefix. A different conversation
	// can have committed past a failed offset. Such sends replay by durable
	// send key, never consuming another sequence or generating a second event.
	for _, b := range batches {
		if b.done < len(b.indexes) {
			b.part.done = min(b.part.done, b.indexes[b.done])
		}
	}
}

// Consume the largest available prefix respecting both bounds. Do not wait
// for a timer or another poll on a lightly loaded conversation. A full batch
// can grow past the former 16-command boundary without delaying a lone send.
func (q *consumer) prefix(commands []Command) []Command {
	n := q.batchSize
	if n == 0 {
		n = 64
	}
	batch := commands[:min(n, len(commands))]
	bytes := 0
	for i, cmd := range batch {
		bytes += proto.Size(cmd.Send)
		if i > 0 && bytes > maxBatchBytes {
			return batch[:i]
		}
	}
	return batch
}

func (q *consumer) deliver(ctx context.Context, commands []Command) int {
	done := 0
	for done < len(commands) {
		batch := q.prefix(commands[done:])
		if ctx.Err() != nil {
			p.Count("write_queue_handle_failure")
			return done
		}
		start := time.Now()
		batchSizes.Observe(float64(len(batch)))
		for _, m := range batch {
			p.Observe("write_queue_wait", max(0, start.Sub(time.UnixMilli(m.CreatedAt))))
		}
		err := q.handle(ctx, batch)
		p.Observe("write_queue_handle", time.Since(start))
		if err != nil {
			p.Count("write_queue_handle_failure")
			return done
		}
		done += len(batch)
	}
	return done
}
