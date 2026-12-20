package space

import (
	"context"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
)

// RebuildRecommendations publishes fresh, versioned snapshots to the same
// transactional outbox as live writes. It needs only the Space database.
// Interrupted runs can be repeated while the service accepts new writes.
func (s *Service) RebuildRecommendations(ctx context.Context) error {
	if err := s.seedPublicInteractions(ctx); err != nil {
		return err
	}
	for after := ""; ; {
		var ids []string
		if err := s.DB.WithContext(ctx).Model(&Post{}).Where(p.Gt("post_id", after)).
			Order(p.Asc("post_id")).Limit(100).Pluck("post_id", &ids).Error; err != nil {
			return err
		}
		for _, id := range ids {
			if err := s.rebuildPost(ctx, id); err != nil {
				return err
			}
			after = id
		}
		if len(ids) < 100 {
			break
		}
	}
	return s.RebuildExclusions(ctx)
}

// The old schema did not capture visibility at interaction time. Only an
// unedited, currently public original is known to have always been public.
// Existing action snapshots, including cancellations, always win.
func (s *Service) seedPublicInteractions(ctx context.Context) error {
	var uid, postID string
	for {
		q := s.DB.WithContext(ctx)
		if uid != "" {
			q = q.Where(clause.Or(p.Gt("uid", uid), clause.And(p.Eq("uid", uid), p.Gt("post_id", postID))))
		}
		var keys []Interaction
		if err := q.Select("uid", "post_id").Order(p.Asc("uid")).Order(p.Asc("post_id")).Limit(100).Find(&keys).Error; err != nil {
			return err
		}
		if len(keys) == 0 {
			return nil
		}
		err := s.DB.Write(ctx, func(tx *gorm.DB) error {
			ids := make([]string, 0, len(keys))
			match := make([]clause.Expression, 0, len(keys))
			for _, k := range keys {
				ids = append(ids, k.PostID)
				match = append(match, clause.And(p.Eq("uid", k.UID), p.Eq("post_id", k.PostID)))
			}
			var posts []Post
			if err := p.Lock(tx).Select("post_id").Where(p.Fields{"post_id": ids, "version": 1, "visibility": "public", "parent_id": "", "deleted": false}).
				Order(p.Asc("post_id")).Find(&posts).Error; err != nil {
				return err
			}
			eligible := map[string]bool{}
			for _, post := range posts {
				eligible[post.PostID] = true
			}
			var current []Interaction
			if err := tx.Where(clause.Or(match...)).Find(&current).Error; err != nil {
				return err
			}
			var signals []PublicInteraction
			for _, actor := range current {
				if eligible[actor.PostID] {
					signals = append(signals, PublicInteraction{PostID: actor.PostID, UID: actor.UID, PublicSince: 1, Liked: actor.Liked, Favorited: actor.SavedAt > 0})
				}
			}
			if len(signals) == 0 {
				return nil
			}
			return p.InsertOnce(tx, &signals)
		})
		if err != nil {
			return err
		}
		last := keys[len(keys)-1]
		uid, postID = last.UID, last.PostID
	}
}

func (s *Service) rebuildPost(ctx context.Context, id string) error {
	after := ""
	for {
		more := false
		err := s.DB.Write(ctx, func(tx *gorm.DB) error {
			e, err := snapshot(tx, id, false)
			if err != nil {
				return err
			}
			var users []PublicInteraction
			if e.Post.Active {
				if err = tx.Where(p.Fields{"post_id": id, "public_since": e.Post.PublicSince}).Where(p.Gt("uid", after)).
					Order(p.Asc("uid")).Limit(101).Find(&users).Error; err != nil {
					return err
				}
			}
			if len(users) == 0 {
				return p.Emit(ctx, tx, e)
			}
			batch := make([]p.Event, 0, len(users))
			more = len(users) > 100
			for _, actor := range users[:min(len(users), 100)] {
				state := *e.Post
				state.Liked, state.Favorited = actor.Liked, actor.Favorited
				e.Post, e.Actor, e.Change = &state, actor.UID, "interaction"
				batch = append(batch, p.TraceEvent(ctx, e))
				after = actor.UID
			}
			return p.EmitBatch(ctx, tx, batch)
		})
		if err != nil || !more {
			return err
		}
	}
}
