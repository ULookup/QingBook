package kafkastats

import (
	"context"
	"math"
	"slices"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type requestFunc func(kmsg.Request) (kmsg.Response, error)

func (f requestFunc) Request(_ context.Context, req kmsg.Request) (kmsg.Response, error) {
	return f(req)
}

// Verify that monitoring targets exactly the requested group, including
// partitions with no committed position, without joining or committing.
func TestGroupLag(t *testing.T) {
	const group = "projection-reader"
	topic := "qs.events.v1"
	metadata := kmsg.MetadataResponseTopic{Topic: &topic, Partitions: []kmsg.MetadataResponseTopicPartition{
		{Partition: 1}, {Partition: 0},
	}}
	offsets := &kmsg.OffsetFetchResponse{Topics: []kmsg.OffsetFetchResponseTopic{{
		Topic: topic, Partitions: []kmsg.OffsetFetchResponseTopicPartition{{Partition: 1, Offset: -1}, {Partition: 0, Offset: 2}},
	}}}
	first, end := [2]int64{1, 0}, [2]int64{4, 7}
	wantParts := []int32{0, 1}
	cl := requestFunc(func(req kmsg.Request) (kmsg.Response, error) {
		switch r := req.(type) {
		case *kmsg.MetadataRequest:
			if r.AllowAutoTopicCreation || len(r.Topics) != 1 || *r.Topics[0].Topic != topic {
				t.Fatal("unsafe metadata request")
			}
			return &kmsg.MetadataResponse{Topics: []kmsg.MetadataResponseTopic{metadata}}, nil
		case *kmsg.OffsetFetchRequest:
			if r.Group != group || len(r.Topics) != 1 || r.Topics[0].Topic != topic ||
				!slices.Equal(r.Topics[0].Partitions, wantParts) {
				t.Fatal("unexpected group, topic, or partition set")
			}
			return offsets, nil
		case *kmsg.ListOffsetsRequest:
			if len(r.Topics) != 1 || r.Topics[0].Topic != topic || len(r.Topics[0].Partitions) != len(wantParts) {
				t.Fatal("unexpected watermark request")
			}
			response := kmsg.ListOffsetsResponseTopic{Topic: topic}
			for _, p := range r.Topics[0].Partitions {
				if !slices.Contains(wantParts, p.Partition) || (p.Timestamp != -2 && p.Timestamp != -1) {
					t.Fatal("unexpected partition or timestamp")
				}
				value := end[p.Partition]
				if p.Timestamp == -2 {
					value = first[p.Partition]
				}
				response.Partitions = append(response.Partitions, kmsg.ListOffsetsResponseTopicPartition{Partition: p.Partition, Offset: value})
			}
			return &kmsg.ListOffsetsResponse{Topics: []kmsg.ListOffsetsResponseTopic{response}}, nil
		default:
			t.Fatalf("unexpected Kafka request %T", req)
			return nil, nil
		}
	})
	check := func(lag int64, want error) {
		t.Helper()
		if got, err := GroupLag(t.Context(), cl, topic, group); got != lag || err != want {
			t.Fatalf("got (%d, %v), want (%d, %v)", got, err, lag, want)
		}
	}
	check(9, nil)
	sample, err := Sample(t.Context(), cl, topic, group, 2)
	if err != nil || sample.ByPartition[0] != 2 || sample.ByPartition[1] != 7 || sample.Pending[0] != 2 || sample.Pending[1] != 0 {
		t.Fatal("per-partition lag and commit positions disagree", sample, err)
	}
	offsets.ErrorCode = kerr.GroupAuthorizationFailed.Code
	check(0, ErrUnavailable)
	offsets.ErrorCode = kerr.GroupIDNotFound.Code
	check(0, ErrOffset)
	first[0] = 0
	check(11, nil)
	end[1] = math.MaxInt64
	check(0, ErrUnavailable)
	end[1] = 7
	offsets.ErrorCode = 0
	offsets.Topics[0].Partitions = offsets.Topics[0].Partitions[:1]
	check(0, ErrUnavailable)
	wantParts = []int32{1}
	n, assigned, err := Assignment(t.Context(), cl, topic, 2, offsets)
	if err != nil || n != 2 || len(assigned) != 1 || assigned[1] != 0 {
		t.Fatalf("unexpected partial assignment %d, %v, %v", n, assigned, err)
	}
	first[1] = 1
	if _, _, err := Assignment(t.Context(), cl, topic, 2, offsets); err != ErrOffset {
		t.Fatal("lost history on an assigned partition")
	}
	metadata.Partitions[0].Leader = -1
	check(0, ErrUnavailable)
}

func TestInvalidSample(t *testing.T) {
	cl := requestFunc(func(kmsg.Request) (kmsg.Response, error) { return nil, nil })
	for _, pair := range [][2]string{{"", "group"}, {"topic", ""}, {"topic", "group"}} {
		if _, err := GroupLag(t.Context(), cl, pair[0], pair[1]); err != ErrUnavailable {
			t.Fatal("invalid input or empty metadata accepted")
		}
	}
}
