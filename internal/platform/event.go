package platform

import (
	"context"
	"encoding/json"
	"strconv"

	"gorm.io/gorm"

	commonpb "qingbook/internal/rpc/proto"
)

// PostFeatures carries numeric state only to the recommendation projector.
// Revision orders snapshots for the post and separately for each acting viewer.
type PostFeatures struct {
	PublicSince  int64  `json:"public_since,omitempty"`
	Active       bool   `json:"active"`
	Author       string `json:"author,omitempty"`
	CreatedAt    int64  `json:"created_at,omitempty"`
	LikeCount    int64  `json:"like_count,omitempty"`
	CommentCount int64  `json:"comment_count,omitempty"`
	Liked        bool   `json:"liked,omitempty"`
	Favorited    bool   `json:"favorited,omitempty"`
}

// Event is a notification/invalidation contract. No display text, credentials,
// nicknames or quote previews travel through Kafka.
type Event struct {
	Change   string           `json:"change,omitempty"`
	Post     *PostFeatures    `json:"post,omitempty"`
	Parent   string           `json:"traceparent,omitempty"`
	ID       string           `json:"event_id"`
	Schema   int              `json:"schema_version"`
	Kind     string           `json:"kind"`
	Key      string           `json:"aggregate_id"`
	Version  int64            `json:"aggregate_version"`
	Time     int64            `json:"occurred_at"`
	Trace    string           `json:"trace_id"`
	CID      string           `json:"conversation_id,omitempty"`
	Seq      int64            `json:"seq,omitempty"`
	Revision int64            `json:"revision,omitempty"`
	Users    []string         `json:"user_ids,omitempty"`
	Epoch    int64            `json:"membership_epoch,omitempty"`
	Ranges   []*commonpb.Span `json:"viewed,omitempty"`
	// An epoch on a departure names the identity that ended, not a new one.
	Departed  string `json:"departed,omitempty"`
	Dissolved bool   `json:"dissolved,omitempty"`
	// Cross-domain inbox projections carry references, never display text.
	Notice    string `json:"notice,omitempty"`
	Actor     string `json:"actor_id,omitempty"`
	Reference string `json:"reference_id,omitempty"`
}

// TraceEvent captures the originating RPC before multiple callers share a
// transaction. Never inherit another message's trace from the batch leader.
func TraceEvent(ctx context.Context, e Event) Event {
	e.Trace = Who(ctx).Trace
	e.Parent = TraceParent(ctx)
	return e
}

func Emit(ctx context.Context, tx *gorm.DB, e Event) error {
	return EmitBatch(ctx, tx, []Event{TraceEvent(ctx, e)})
}

func EmitBatch(ctx context.Context, tx *gorm.DB, batch []Event) error {
	if len(batch) == 0 {
		return nil
	}
	rows := make([]Outbox, 0, len(batch))
	for _, e := range batch {
		e.ID = ID("ev")
		e.Schema = 1
		if e.Time == 0 {
			e.Time = Now()
		}
		if e.Key == "" {
			e.Key = e.CID
		}
		b, err := json.Marshal(e)
		if err != nil {
			return err
		}
		rows = append(rows, Outbox{EventID: e.ID, AggregateID: e.Key, OccurredAt: e.Time, Payload: b})
	}
	return tx.WithContext(ctx).CreateInBatches(&rows, 256).Error
}

// RankingActor separates personalization generations without rewriting
// existing projection rows, delayed events or explicit content exclusions.
func RankingActor(uid string, generation int64) string {
	if generation == 0 {
		return uid
	}
	return "rank." + CommandKey(uid, "ranking_generation", strconv.FormatInt(generation, 10))
}
