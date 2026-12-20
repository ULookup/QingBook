package recommendation

import (
	"context"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	recommendationpb "qingbook/internal/services/recommendation/proto"
)

type Service struct {
	recommendationpb.UnimplementedRecommendationServer
	DB *p.DB
}

// Project applies absolute snapshots. A late interaction can still be the
// newest one for that viewer, even when another user advanced the post.
func (s *Service) Project(ctx context.Context, e p.Event) error {
	if e.Kind == "post.feedback" {
		if !p.ValidID(e.Actor) || !p.ValidID(e.Key) || e.Revision < 1 ||
			e.Change != "not_interested" && e.Change != "undo_not_interested" {
			p.Count("recommendation_invalid_event")
			return nil
		}
		return s.DB.Write(ctx, func(tx *gorm.DB) error {
			pref := &Preference{UID: e.Actor, PostID: e.Key}
			if err := p.InsertOnce(tx, pref); err != nil {
				return err
			}
			return tx.Model(pref).Where(p.Lt("exclusion_revision", e.Revision)).Updates(p.Fields{
				"exclusion_revision": e.Revision, "hidden": e.Change == "not_interested",
			}).Error
		})
	}
	if e.Kind != "post.changed" && e.Kind != "post.engaged" || e.Post == nil {
		return nil
	}
	f := *e.Post
	if !p.ValidID(e.Key) || e.Version < 1 || e.Revision < 1 ||
		f.Active && (!p.ValidID(f.Author) || f.CreatedAt < 1 || f.PublicSince > e.Revision || f.LikeCount < 0 || f.CommentCount < 0) {
		p.Count("recommendation_invalid_event")
		return nil
	}
	if !f.Active {
		f = p.PostFeatures{}
	} else {
		f.PublicSince = max(1, f.PublicSince)
	}
	return s.DB.Write(ctx, func(tx *gorm.DB) error {
		post := &Feature{PostID: e.Key}
		if err := p.InsertOnce(tx, post); err != nil {
			return err
		}
		if err := tx.Model(post).Where(p.Lt("revision", e.Revision)).Updates(p.Fields{
			"revision": e.Revision, "version": e.Version, "active": f.Active, "author": f.Author, "public_since": f.PublicSince,
			"created_at": f.CreatedAt, "like_count": f.LikeCount, "comment_count": f.CommentCount,
		}).Error; err != nil {
			return err
		}
		if e.Change != "interaction" || !p.ValidID(e.Actor) {
			return nil
		}
		pref := &Preference{UID: e.Actor, PostID: e.Key}
		if err := p.InsertOnce(tx, pref); err != nil {
			return err
		}
		return tx.Model(pref).Where(p.Lt("revision", e.Revision)).Updates(p.Fields{
			"revision": e.Revision, "liked": f.Liked, "favorited": f.Favorited,
		}).Error
	})
}

// The Space receipt timestamp is immutable across RPC retries. An old open
// can advance OpenedAt without rolling back a more recent impression.
func (s *Service) RecordFeedback(ctx context.Context, r *recommendationpb.Feedback) (*commonpb.Empty, error) {
	uid := p.UID(ctx)
	if !p.ValidID(uid) {
		return nil, p.Unauthorized
	}
	if !p.ValidID(r.PostId) || r.OccurredAt < 1 || r.Action != "open" && r.Action != "impression" {
		return nil, p.Invalid
	}
	return &commonpb.Empty{}, s.DB.Write(ctx, func(tx *gorm.DB) error {
		pref := &Preference{UID: p.RankingActor(uid, r.Generation), PostID: r.PostId}
		if err := p.InsertOnce(tx, pref); err != nil {
			return err
		}
		if r.Action == "open" {
			if err := tx.Model(pref).Where(p.Lt("opened_at", r.OccurredAt)).Update("opened_at", r.OccurredAt).Error; err != nil {
				return err
			}
		}
		return tx.Model(pref).Where(p.Lt("seen_at", r.OccurredAt)).Update("seen_at", r.OccurredAt).Error
	})
}
