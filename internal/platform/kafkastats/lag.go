// Package kafkastats reads committed consumer group offsets and broker
// watermarks. It does not join groups or change delivery positions.
package kafkastats

import (
	"context"
	"errors"
	"math"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var (
	ErrOffset      = errors.New("consumer group offset outside retained Kafka log")
	ErrUnavailable = errors.New("consumer group lag unavailable")
)

// Snapshot includes the committed position of every nonempty partition.
// A monitor can track how long any one head has remained unacknowledged,
// even if other partitions are making progress and no new fetches arrive.
type Snapshot struct {
	Partitions  int
	Lag         int64
	ByPartition map[int32]int64
	Pending     map[int32]int64
}

// GroupLag sums the broker lag of every partition. When there is no prior
// commit and the log no longer starts at zero, lag is unknown (ErrOffset).
func GroupLag(ctx context.Context, cl kmsg.Requestor, topic, group string) (int64, error) {
	s, err := Sample(ctx, cl, topic, group, 0)
	return s.Lag, err
}

// Assignment validates the offsets returned at join time before reading
// any commands. A consumer may be assigned only a subset of the partitions.
func Assignment(ctx context.Context, cl kmsg.Requestor, topic string, expected int, resp *kmsg.OffsetFetchResponse) (int, map[int32]int64, error) {
	n, err := partitionCount(ctx, cl, topic, expected)
	if err != nil {
		return 0, nil, err
	}
	next, err := committed(resp, topic, n)
	if err == nil && len(next) > 0 {
		_, err = retainedLag(ctx, cl, topic, next)
	}
	if err != nil {
		return 0, nil, err
	}
	return n, next, nil
}

// Verify the whole routing domain, including partitions with no previous
// group commits. Never auto-create a topic with the broker's default policy.
func partitionCount(ctx context.Context, cl kmsg.Requestor, topic string, expected int) (int, error) {
	if cl == nil || topic == "" || ctx.Err() != nil {
		return 0, ErrUnavailable
	}
	req := kmsg.NewPtrMetadataRequest()
	req.AllowAutoTopicCreation = false
	req.Topics = []kmsg.MetadataRequestTopic{{Topic: &topic}}
	resp, err := req.RequestWith(ctx, cl)
	if err != nil || resp == nil || len(resp.Topics) != 1 {
		return 0, ErrUnavailable
	}
	t := resp.Topics[0]
	n := len(t.Partitions)
	if t.ErrorCode != 0 || t.Topic == nil || *t.Topic != topic || n == 0 || (expected != 0 && n != expected) {
		return 0, ErrUnavailable
	}
	seen := make([]bool, n)
	for _, r := range t.Partitions {
		if r.ErrorCode != 0 || r.Leader < 0 || r.Partition < 0 || int(r.Partition) >= n || seen[r.Partition] {
			return 0, ErrUnavailable
		}
		seen[r.Partition] = true
	}
	return n, nil
}

// A new group (or uninitialized partition) starts at zero. If retention
// already removed any uncommitted record we must fail closed, not silently
// advance to the earliest remaining record.
func committed(resp *kmsg.OffsetFetchResponse, topic string, n int) (map[int32]int64, error) {
	if resp == nil || resp.ErrorCode != 0 || len(resp.Topics) != 1 || resp.Topics[0].Topic != topic {
		return nil, ErrUnavailable
	}
	next := make(map[int32]int64)
	for _, r := range resp.Topics[0].Partitions {
		_, duplicate := next[r.Partition]
		if duplicate || r.ErrorCode != 0 || r.Offset < -1 || r.Partition < 0 || int(r.Partition) >= n {
			return nil, ErrUnavailable
		}
		next[r.Partition] = max(0, r.Offset)
	}
	return next, nil
}

// Sample reads one topic for one group. A nonzero expected count enforces
// a fixed partition map for clients that depend on key ordering.
func Sample(ctx context.Context, cl kmsg.Requestor, topic, group string, expected int) (Snapshot, error) {
	if group == "" {
		return Snapshot{}, ErrUnavailable
	}
	n, err := partitionCount(ctx, cl, topic, expected)
	if err != nil {
		return Snapshot{}, err
	}
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Group = group
	partitions := make([]int32, n)
	for i := range partitions {
		partitions[i] = int32(i)
	}
	req.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: topic, Partitions: partitions}}
	resp, err := req.RequestWith(ctx, cl)
	var next map[int32]int64
	switch {
	case errors.Is(err, kerr.GroupIDNotFound) || (err == nil && resp != nil && resp.ErrorCode == kerr.GroupIDNotFound.Code):
		next = make(map[int32]int64, n)
		for _, i := range partitions {
			next[i] = 0
		}
	case err != nil:
		return Snapshot{}, ErrUnavailable
	default:
		next, err = committed(resp, topic, n)
		if err != nil || len(next) != n {
			return Snapshot{}, ErrUnavailable
		}
	}
	result, err := retainedLag(ctx, cl, topic, next)
	if err == nil {
		result.Partitions = n
	}
	return result, err
}

// Query explicit lower and upper bounds. An incomplete broker response,
// including a partial success from a multi-broker request, is not a zero lag.
func retainedLag(ctx context.Context, cl kmsg.Requestor, topic string, next map[int32]int64) (Snapshot, error) {
	result := Snapshot{Pending: make(map[int32]int64), ByPartition: make(map[int32]int64, len(next))}
	for _, ts := range []int64{-2, -1} {
		req := kmsg.NewPtrListOffsetsRequest()
		t := kmsg.NewListOffsetsRequestTopic()
		t.Topic = topic
		for part := range next {
			r := kmsg.NewListOffsetsRequestTopicPartition()
			r.Partition = part
			r.Timestamp = ts
			t.Partitions = append(t.Partitions, r)
		}
		req.Topics = []kmsg.ListOffsetsRequestTopic{t}
		resp, err := req.RequestWith(ctx, cl)
		if err != nil || resp == nil || len(resp.Topics) != 1 || resp.Topics[0].Topic != topic ||
			len(resp.Topics[0].Partitions) != len(next) {
			return Snapshot{}, ErrUnavailable
		}
		seen := make(map[int32]bool)
		for _, r := range resp.Topics[0].Partitions {
			position, ok := next[r.Partition]
			if !ok || seen[r.Partition] || r.ErrorCode != 0 || r.Offset < 0 {
				return Snapshot{}, ErrUnavailable
			}
			seen[r.Partition] = true
			if ts == -2 {
				if position < r.Offset {
					return Snapshot{}, ErrOffset
				}
			} else {
				if position > r.Offset {
					return Snapshot{}, ErrOffset
				}
				if (r.Offset - position) > math.MaxInt64-result.Lag {
					return Snapshot{}, ErrUnavailable
				}
				result.Lag += r.Offset - position
				result.ByPartition[r.Partition] = r.Offset - position
				if r.Offset > position {
					result.Pending[r.Partition] = position
				}
			}
		}
	}
	return result, nil
}
