package space

import (
	"context"
	"errors"
	"slices"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	recommendationpb "qingbook/internal/services/recommendation/proto"
	spacepb "qingbook/internal/services/space/proto"
)

func recommendable(x *record, viewer string) bool {
	return x != nil && x.Visibility == "public" && x.RepostId == "" && x.AuthorId != viewer
}

// Keep explicit exclusions in Space so the same rule covers stale rankings,
// old snapshots and the chronological page during a ranker outage.
type RecommendationExclusion struct {
	UID      string `gorm:"column:uid;type:varchar(80);primaryKey"`
	PostID   string `gorm:"column:post_id;type:varchar(80);primaryKey"`
	Revision int64  `gorm:"column:revision;type:bigint;not null"`
	Hidden   bool   `gorm:"column:hidden;type:boolean;not null"`
}

func (RecommendationExclusion) TableName() string { return "space_recommendation_exclusions" }

func (row RecommendationExclusion) event() p.Event {
	change := "not_interested"
	if !row.Hidden {
		change = "undo_not_interested"
	}
	return p.Event{Kind: "post.feedback", Key: row.PostID, Actor: row.UID, Revision: row.Revision, Change: change}
}

func setExclusion(ctx context.Context, tx *gorm.DB, id string, hidden bool) error {
	row := RecommendationExclusion{UID: p.UID(ctx), PostID: id}
	if err := p.InsertOnce(tx, &row); err != nil {
		return err
	}
	if err := p.Lock(tx).Take(&row).Error; err != nil {
		return err
	}
	row.Hidden = hidden
	row.Revision++
	if err := tx.Model(&row).Updates(p.Fields{"hidden": row.Hidden, "revision": row.Revision}).Error; err != nil {
		return err
	}
	return p.Emit(ctx, tx, row.event())
}

// RebuildExclusions includes undo rows. Concurrent changes have a greater
// revision and win regardless of relay delivery order.
func (s *Service) RebuildExclusions(ctx context.Context) error {
	var last RecommendationExclusion
	for {
		db := s.DB.WithContext(ctx)
		if last.UID != "" {
			db = db.Where(clause.Or(p.Gt("uid", last.UID), clause.And(p.Eq("uid", last.UID), p.Gt("post_id", last.PostID))))
		}
		var rows []RecommendationExclusion
		if err := db.Order(p.Asc("uid")).Order(p.Asc("post_id")).Limit(256).Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		batch := make([]p.Event, 0, len(rows))
		for _, row := range rows {
			batch = append(batch, p.TraceEvent(ctx, row.event()))
		}
		if err := s.DB.Write(ctx, func(tx *gorm.DB) error { return p.EmitBatch(ctx, tx, batch) }); err != nil {
			return err
		}
		last = rows[len(rows)-1]
	}
}

func (s *Service) RecordRecommendationFeedback(ctx context.Context, r *spacepb.RecommendationFeedback) (*commonpb.Empty, error) {
	exclusion := r.Action == "not_interested" || r.Action == "undo_not_interested"
	if !p.ValidID(r.OperationId) || !exclusion && r.Action != "impression" && r.Action != "open" {
		return nil, p.Invalid
	}
	x, _, err := s.resolve(ctx, r.PostId)
	if err != nil {
		return nil, err
	}
	if !recommendable(x, p.UID(ctx)) {
		return nil, p.Missing
	}
	// Reserve one operation across all actions. Positive feedback is retried
	// outside the transaction with the original timestamp on every replay.
	receipt := new(wrapperspb.Int64Value)
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "recommendation_feedback", r.OperationId, r, receipt, func() error {
			if err := p.TakeQuota(tx, "recommendation_feedback:"+p.UID(ctx), time.Minute, 600); err != nil {
				return err
			}
			receipt.Value = p.Now()
			if exclusion {
				return setExclusion(ctx, tx, r.PostId, r.Action == "not_interested")
			}
			return nil
		})
	})
	if err != nil || exclusion {
		return &commonpb.Empty{}, err
	}
	if s.Recommendation == nil {
		return nil, p.Unavailable
	}
	return s.Recommendation.RecordFeedback(ctx, &recommendationpb.Feedback{
		PostId: r.PostId, Action: r.Action, OccurredAt: receipt.Value,
	})
}

func (s *Service) visibleRecommendations(ctx context.Context, ids []string) (chain, error) {
	all, _, err := s.visible(ctx, ids)
	if err != nil || len(all) == 0 {
		return all, err
	}
	var hidden []string
	if err := s.DB.WithContext(ctx).Model(&RecommendationExclusion{}).
		Where(p.Fields{"uid": p.UID(ctx), "post_id": ids, "hidden": true}).Pluck("post_id", &hidden).Error; err != nil {
		return nil, err
	}
	for _, id := range hidden {
		delete(all, id)
	}
	return all, nil
}

func (s *Service) recommended(ctx context.Context, r *spacepb.FeedQuery) (*spacepb.Posts, error) {
	if r.Limit < 0 || r.AuthorId != "" {
		return nil, p.Invalid
	}
	limit := p.Limit(r.Limit)
	if s.Recommendation == nil {
		if r.Cursor != "" {
			return nil, p.Unavailable
		}
		return s.latestOriginals(ctx, limit)
	}
	out := &spacepb.Posts{Mode: "recommended"}
	query := &recommendationpb.CandidateQuery{Cursor: r.Cursor, Limit: int32(limit), Scene: "space"}
	for pass := 0; pass < 8; pass++ {
		lookup, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		page, err := s.Recommendation.GetCandidates(lookup, query)
		cancel()
		if err != nil {
			if query.Cursor == "" && ctx.Err() == nil && (status.Code(err) == codes.Unavailable ||
				status.Code(err) == codes.DeadlineExceeded || errors.Is(err, context.DeadlineExceeded)) {
				return s.latestOriginals(ctx, limit)
			}
			return nil, err
		}
		if pass == 0 && page.RequestId != "" {
			// Only the opaque ranking ID and rule version belong on the trace.
			// Neither is a metric label or part of the public feed response.
			trace.SpanFromContext(ctx).SetAttributes(
				attribute.String("recommendation.request_id", page.RequestId),
				attribute.String("recommendation.strategy_version", page.StrategyVersion),
			)
		}
		if query.Cursor == "" && page.ColdStart {
			return s.latestOriginals(ctx, limit)
		}
		ids := make([]string, 0, len(page.Candidates))
		for _, candidate := range page.Candidates {
			ids = append(ids, candidate.PostId)
		}
		all, err := s.visibleRecommendations(ctx, ids)
		if err != nil {
			return nil, err
		}
		for _, candidate := range page.Candidates {
			x := all[candidate.PostId]
			if !recommendable(x, p.UID(ctx)) || x.Version != candidate.Version {
				p.Count("recommendation_candidate_filtered")
				continue
			}
			out.Posts = append(out.Posts, x.Post)
			if len(out.Posts) == limit {
				out.Next = candidate.Cursor
				return out, nil
			}
		}
		out.Next = page.Next
		if out.Next == "" {
			break
		}
		// Refill sparse pages in batches. Each hit carries a resume position
		// so a partial final batch discards no eligible posts.
		query.Cursor, query.Limit = out.Next, 100
	}
	return out, nil
}

// A first-page outage or uninitialized projection may show a single, clearly
// marked chronological page. Never mix a fallback with an existing ranking.
func (s *Service) latestOriginals(ctx context.Context, limit int) (*spacepb.Posts, error) {
	p.Count("recommendation_fallback")
	out := &spacepb.Posts{Mode: "latest"}
	var ids []string
	err := s.DB.WithContext(ctx).Model(&Post{}).
		Where(p.Fields{"visibility": "public", "deleted": false, "parent_id": ""}).
		Where(p.Ne("author", p.UID(ctx))).Order(p.Desc("created_at")).Order(p.Desc("post_id")).
		Limit(400).Pluck("post_id", &ids).Error
	if err != nil {
		return nil, err
	}
	for batch := range slices.Chunk(ids, 100) {
		all, err := s.visibleRecommendations(ctx, batch)
		if err != nil {
			return nil, err
		}
		for _, id := range batch {
			if x := all[id]; recommendable(x, p.UID(ctx)) {
				out.Posts = append(out.Posts, x.Post)
				if len(out.Posts) == limit {
					return out, nil
				}
			}
		}
	}
	return out, nil
}
