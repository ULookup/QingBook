package space

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"gorm.io/gen/field"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	"qingbook/internal/platform/media"
	commonpb "qingbook/internal/rpc/proto"
	authpb "qingbook/internal/services/auth/proto"
	spacepb "qingbook/internal/services/space/proto"
)

func (s *Service) mentions(ctx context.Context, ids []string) error {
	if len(ids) > 20 {
		return p.Invalid
	}
	if len(ids) == 0 {
		return nil
	}
	for _, id := range ids {
		if !p.ValidID(id) {
			return p.Invalid
		}
	}
	active, err := s.Auth.ExistingUsers(ctx, &authpb.UserLookup{UserIds: ids})
	if err != nil {
		return err
	}
	if len(active.UserIds) != len(ids) {
		return p.Invalid
	}
	rel, err := s.relations(ctx, ids)
	if err != nil {
		return err
	}
	if len(rel.restricted) != 0 {
		return p.Restricted
	}
	return nil
}

func (s *Service) CreatePost(ctx context.Context, r *spacepb.PostWrite) (*spacepb.Post, error) {
	return s.writePost(ctx, r, false)
}
func (s *Service) UpdatePost(ctx context.Context, r *spacepb.PostWrite) (*spacepb.Post, error) {
	return s.writePost(ctx, r, true)
}

func (s *Service) writePost(ctx context.Context, r *spacepb.PostWrite, edit bool) (*spacepb.Post, error) {
	if !p.ValidID(r.OperationId) || !slices.Contains([]string{"public", "friends", "private"}, r.Visibility) ||
		r.Text != "" && !p.ValidText(r.Text, 4096) || r.RemoveImage && r.Image != nil {
		return nil, p.Invalid
	}
	if err := s.mentions(ctx, r.MentionIds); err != nil {
		return nil, err
	}
	kind, imageKey := "create_post", ""
	var err error
	var target *record
	var all chain
	if edit {
		if r.ExpectedVersion < 1 || r.RepostId != "" {
			return nil, p.Invalid
		}
		kind = "update_post"
		target, all, err = s.resolve(ctx, r.PostId)
		if err != nil {
			return nil, err
		}
		if target.AuthorId != p.UID(ctx) {
			return nil, p.Forbidden
		}
		if !r.RemoveImage {
			imageKey = target.image
		}
	} else {
		if r.PostId != "" || r.ExpectedVersion != 0 || r.RemoveImage {
			return nil, p.Invalid
		}
		if r.RepostId != "" {
			target, all, err = s.resolve(ctx, r.RepostId)
			if err != nil {
				return nil, err
			}
			if len(all) > maxDepth {
				return nil, p.Invalid
			}
		}
	}
	if r.Image != nil {
		imageKey, err = media.PutImage(ctx, s.Objects, r.Image)
		if err != nil {
			return nil, err
		}
	}
	if r.Text == "" && imageKey == "" && r.RepostId == "" && (!edit || target.RepostId == "") {
		return nil, p.Invalid
	}
	ref := new(spacepb.PostID)
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, kind, r.OperationId, r, ref, func() error {
			if err := lockChain(tx, all); err != nil {
				return err
			}
			if err := p.TakeQuota(tx, "posts:"+p.UID(ctx), time.Minute, 60); err != nil {
				return err
			}
			now := p.Now()
			mentions := strings.Join(r.MentionIds, ",")
			recipients := map[string]string{}
			for _, id := range r.MentionIds {
				if !edit || !slices.Contains(target.MentionIds, id) {
					recipients[id] = "mention"
				}
			}
			if edit {
				ref.PostId = r.PostId
				if target.Version != r.ExpectedVersion {
					return p.Conflict
				}
				err = tx.Model(&Post{}).Where(p.Fields{"post_id": r.PostId}).Updates(p.Fields{
					"body_text": r.Text, "visibility": r.Visibility, "mentions": mentions, "image_key": imageKey, "updated_at": now, "version": target.Version + 1,
				}).Error
			} else {
				ref.PostId = p.ID("post")
				if target != nil {
					recipients[target.AuthorId] = "repost"
				}
				err = tx.Create(&Post{PostID: ref.PostId, Author: p.UID(ctx), BodyText: r.Text, Visibility: r.Visibility,
					ParentID: r.RepostId, Mentions: mentions, ImageKey: imageKey, CreatedAt: now, UpdatedAt: now, Version: 1}).Error
			}
			if err != nil {
				return err
			}
			if err = projectPost(ctx, tx, ref.PostId, true); err != nil {
				return err
			}
			if err = s.notify(ctx, tx, ref.PostId, "", recipients); err != nil {
				return err
			}
			return p.Emit(ctx, tx, p.Event{Kind: "space.changed", Key: ref.PostId, Version: r.ExpectedVersion + 1, Users: []string{p.UID(ctx)}})
		})
	})
	if err != nil {
		return nil, err
	}
	return s.GetPost(ctx, ref)
}

func deletePost(ctx context.Context, tx *gorm.DB, id string, version int64) error {
	res := tx.Model(&Post{}).Where(p.Fields{"post_id": id, "version": version, "deleted": false}).
		Updates(p.Fields{"deleted": true, "body_text": "", "image_key": "", "mentions": "", "version": version + 1, "updated_at": p.Now()})
	if res.Error != nil || res.RowsAffected == 0 {
		return res.Error
	}
	return projectPost(ctx, tx, id, true)
}

func (s *Service) DeletePost(ctx context.Context, r *spacepb.PostDelete) (*commonpb.Empty, error) {
	if !p.ValidID(r.PostId) || r.ExpectedVersion < 1 {
		return nil, p.Invalid
	}
	return &commonpb.Empty{}, s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "delete_post", r.OperationId, r, &commonpb.Empty{}, func() error {
			var row Post
			err := p.Lock(tx).Select("version").Where(p.Fields{"post_id": r.PostId, "author": p.UID(ctx), "deleted": false}).Take(&row).Error
			version := row.Version
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return p.Missing
			}
			if err != nil {
				return err
			}
			if version != r.ExpectedVersion {
				return p.Conflict
			}
			if err = deletePost(ctx, tx, r.PostId, version); err != nil {
				return err
			}
			return p.Emit(ctx, tx, p.Event{Kind: "space.changed", Key: r.PostId, Version: version + 1, Users: []string{p.UID(ctx)}})
		})
	})
}

func (s *Service) SetPostLike(ctx context.Context, r *spacepb.PostState) (*spacepb.Post, error) {
	return s.interact(ctx, r, false)
}
func (s *Service) SetFavorite(ctx context.Context, r *spacepb.PostState) (*spacepb.Post, error) {
	return s.interact(ctx, r, true)
}

func (s *Service) interact(ctx context.Context, r *spacepb.PostState, favorite bool) (*spacepb.Post, error) {
	kind := "like"
	if favorite {
		kind = "favorite"
	}
	x, all, err := s.resolve(ctx, r.PostId)
	if err != nil && (r.Enabled || !errors.Is(err, p.Missing)) {
		return nil, err
	}
	uid := p.UID(ctx)
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, kind, r.OperationId, r, &commonpb.Empty{}, func() error {
			if err := lockChain(tx, all); err != nil {
				return err
			}
			if x == nil {
				// A lost grant must never prevent removing one's own saved reference.
				if err := p.Lock(tx).Select("post_id").Where(p.Fields{"post_id": r.PostId}).Take(&Post{}).Error; errors.Is(err, gorm.ErrRecordNotFound) {
					return nil
				} else if err != nil {
					return err
				}
			}
			if r.Enabled {
				if err := p.InsertOnce(tx, &Interaction{UID: uid, PostID: r.PostId}); err != nil {
					return err
				}
			}
			var interaction Interaction
			err := p.Lock(tx).Where(p.Fields{"uid": uid, "post_id": r.PostId}).Take(&interaction).Error
			liked, saved := interaction.Liked, interaction.SavedAt
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			if err != nil {
				return err
			}
			if favorite {
				if (saved != 0) == r.Enabled {
					return nil
				}
				saved = 0
				if r.Enabled {
					saved = p.Now()
				}
			} else {
				if liked == r.Enabled {
					return nil
				}
				liked = r.Enabled
				delta := int64(-1)
				if liked {
					delta = 1
					if err = s.notify(ctx, tx, r.PostId, "", map[string]string{x.AuthorId: "like"}); err != nil {
						return err
					}
				}
				if err = tx.Model(&Post{}).Where(p.Fields{"post_id": r.PostId}).Update("like_count", field.NewInt64("", "like_count").Add(delta)).Error; err != nil {
					return err
				}
			}
			if !liked && saved == 0 {
				err = tx.Delete(&interaction).Error
			} else {
				err = tx.Model(&interaction).Updates(p.Fields{"liked": liked, "saved_at": saved}).Error
			}
			if err != nil {
				return err
			}
			if err = projectInteraction(ctx, tx, r.PostId, favorite, liked, saved != 0); err != nil {
				return err
			}
			return p.Emit(ctx, tx, p.Event{Kind: "space.changed", Key: r.PostId, Users: []string{uid}})
		})
	})
	if err != nil {
		return nil, err
	}
	if x == nil {
		return &spacepb.Post{PostId: r.PostId, Unavailable: true}, nil
	}
	return s.GetPost(ctx, &spacepb.PostID{PostId: r.PostId})
}
