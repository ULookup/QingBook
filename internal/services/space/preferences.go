package space

import (
	"context"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	"qingbook/internal/rpc/account"
	commonpb "qingbook/internal/rpc/proto"
	pb "qingbook/internal/services/space/proto"
)

// A reset moves future ranking signals into a fresh namespace. Explicit
// exclusions and the user's real likes and favorites keep their original IDs.
type RankHead struct {
	Owner               string `gorm:"type:varchar(80);primaryKey"`
	Generation, Version int64
}

type ReducedAuthor struct {
	Owner  string `gorm:"type:varchar(80);primaryKey"`
	Author string `gorm:"type:varchar(80);primaryKey"`
}

func init() { Models = append(Models, &RankHead{}, &ReducedAuthor{}) }

func lockRank(tx *gorm.DB, owner string) (RankHead, error) {
	h := RankHead{Owner: owner}
	if err := p.InsertOnce(tx, &h); err != nil {
		return h, err
	}
	err := p.Lock(tx).Take(&h).Error
	return h, err
}

func (s *Service) rankingSettings(ctx context.Context) (RankHead, []string, error) {
	key := p.Fields{"owner": p.UID(ctx)}
	var head RankHead
	var ids []string
	err := s.DB.Snapshot(ctx, func(tx *gorm.DB) error {
		if e := tx.Where(key).Limit(1).Find(&head).Error; e != nil {
			return e
		}
		return tx.Model(&ReducedAuthor{}).Where(key).Order(p.Asc("author")).Pluck("author", &ids).Error
	})
	return head, ids, err
}

func (s *Service) ListRecommendationPreferences(ctx context.Context, r *commonpb.Cursor) (*pb.RankingPolicy, error) {
	if r.Limit < 0 || r.AfterRevision != 0 || r.Cursor != "" && !p.ValidID(r.Cursor) {
		return nil, p.Invalid
	}
	head, ids, e := s.rankingSettings(ctx)
	if e != nil {
		return nil, e
	}
	out := &pb.RankingPolicy{Version: head.Version}
	for _, id := range ids {
		if id <= r.Cursor {
			continue
		}
		if len(out.ReducedAuthors) == p.Limit(r.Limit) {
			out.Next = out.ReducedAuthors[len(out.ReducedAuthors)-1]
			break
		}
		out.ReducedAuthors = append(out.ReducedAuthors, id)
	}
	return out, nil
}

func (s *Service) SetAuthorReduction(ctx context.Context, r *pb.RankingChange) (*pb.RankingPolicy, error) {
	if !p.ValidID(r.AuthorId) || r.AuthorId == p.UID(ctx) {
		return nil, p.Invalid
	}
	if r.Enabled {
		if err := account.Exists(ctx, s.Auth, r.AuthorId); err != nil {
			return nil, err
		}
	}
	return s.setRanking(ctx, r, false)
}

func (s *Service) ResetRankingPreferences(ctx context.Context, r *pb.RankingChange) (*pb.RankingPolicy, error) {
	if r.AuthorId != "" || r.Enabled {
		return nil, p.Invalid
	}
	return s.setRanking(ctx, r, true)
}

func (s *Service) setRanking(ctx context.Context, r *pb.RankingChange, reset bool) (*pb.RankingPolicy, error) {
	uid := p.UID(ctx)
	kind := "reduce_author"
	if reset {
		kind = "rank_reset"
	}
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, kind, r.OperationId, r, &commonpb.Empty{}, func() error {
			h, e := lockRank(tx, uid)
			if e != nil {
				return e
			}
			if h.Version != r.ExpectedVersion {
				return p.Conflict
			}
			row := ReducedAuthor{Owner: uid, Author: r.AuthorId}
			if reset {
				if e := tx.Where(p.Fields{"owner": uid}).Delete(&ReducedAuthor{}).Error; e != nil {
					return e
				}
				h.Generation++
			} else if r.Enabled {
				if e := p.InsertOnce(tx, &row); e != nil {
					return e
				}
				var n int64
				if e := tx.Model(&ReducedAuthor{}).Where(p.Fields{"owner": uid}).Count(&n).Error; e != nil {
					return e
				}
				if n > 1000 {
					return p.Limited
				}
			} else if e := tx.Delete(&row).Error; e != nil {
				return e
			}
			h.Version++
			if e := tx.Save(&h).Error; e != nil {
				return e
			}
			return p.Emit(ctx, tx, p.Event{Kind: "ranking.policy_changed", Key: uid, Version: h.Version, Users: []string{uid}})
		})
	})
	if err != nil {
		return nil, err
	}
	return s.ListRecommendationPreferences(ctx, &commonpb.Cursor{})
}
