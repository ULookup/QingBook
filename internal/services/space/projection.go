package space

import (
	"context"
	"errors"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
)

// The content version advances on edits, the projection revision also orders
// interactions. Separate tables allow existing Space databases to migrate
// without altering the posts table or the meaning of Post.version.
type PostProjection struct {
	PostID      string `gorm:"column:post_id;type:varchar(80);primaryKey;uniqueIndex:ux_space_pending,priority:3"`
	CreatedAt   int64  `gorm:"column:created_at;type:bigint;not null;autoCreateTime:false;uniqueIndex:ux_space_pending,priority:2"`
	Version     int64  `gorm:"column:version;type:bigint;not null"`
	Revision    int64  `gorm:"column:revision;type:bigint;not null"`
	PublicSince int64  `gorm:"column:public_since;type:bigint;not null"`
	Pending     bool   `gorm:"column:pending;type:boolean;not null;uniqueIndex:ux_space_pending,priority:1"`
}

func (PostProjection) TableName() string { return "space_post_projections" }

// Only actions made during the current public period contribute to affinity.
// A false/false row also survives removal from post_interactions so a rebuild
// can repair a missed cancellation without copying private interactions.
type PublicInteraction struct {
	PostID      string `gorm:"column:post_id;type:varchar(80);primaryKey"`
	UID         string `gorm:"column:uid;type:varchar(80);primaryKey"`
	PublicSince int64  `gorm:"column:public_since;type:bigint;not null"`
	Liked       bool   `gorm:"column:liked;type:boolean;not null"`
	Favorited   bool   `gorm:"column:favorited;type:boolean;not null"`
}

func (PublicInteraction) TableName() string { return "space_public_interactions" }

func publicOriginal(row *Post) bool {
	return !row.Deleted && row.Visibility == "public" && row.ParentID == ""
}

// Every writer holds the post lock before touching the projection head. This
// also serializes an online rebuild with concurrent moderation or edits.
func snapshot(tx *gorm.DB, id string, content bool) (p.Event, error) {
	var row Post
	if err := p.Lock(tx).Select("post_id", "author", "created_at", "version", "deleted", "visibility", "parent_id", "like_count", "comment_count").
		Where(p.Fields{"post_id": id}).Take(&row).Error; err != nil {
		return p.Event{}, err
	}
	var head PostProjection
	err := p.Lock(tx).Where(p.Fields{"post_id": id}).Take(&head).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return p.Event{}, err
	}
	head.PostID, head.CreatedAt, head.Version = id, row.CreatedAt, row.Version
	head.Revision++
	kind := "post.engaged"
	if content {
		kind = "post.changed"
		head.Pending = true
	}
	f := &p.PostFeatures{Active: publicOriginal(&row)}
	if f.Active {
		if head.PublicSince == 0 {
			head.PublicSince = head.Revision
		}
		f.Author, f.CreatedAt, f.PublicSince = row.Author, row.CreatedAt, head.PublicSince
		f.LikeCount, f.CommentCount = row.LikeCount, row.CommentCount
	} else {
		head.PublicSince = 0
	}
	if err := tx.Clauses(clause.OnConflict{UpdateAll: true}).Create(&head).Error; err != nil {
		return p.Event{}, err
	}
	return p.Event{Kind: kind, Key: id, Version: row.Version, Revision: head.Revision, Post: f}, nil
}

func projectPost(ctx context.Context, tx *gorm.DB, id string, content bool) error {
	e, err := snapshot(tx, id, content)
	if err != nil || !content && !e.Post.Active {
		return err
	}
	return p.Emit(ctx, tx, e)
}

func projectInteraction(ctx context.Context, tx *gorm.DB, id string, favorite, liked, saved bool) error {
	e, err := snapshot(tx, id, false)
	if err != nil || !e.Post.Active {
		return err
	}
	head, err := lockRank(tx, p.UID(ctx))
	if err != nil {
		return err
	}
	uid := p.RankingActor(p.UID(ctx), head.Generation)
	actor := PublicInteraction{UID: uid, PostID: id, PublicSince: e.Post.PublicSince}
	// Version one has always been public. On an edited post only the
	// action just taken can be newly attributed to this public period.
	if e.Version == 1 && head.Generation == 0 {
		actor.Liked, actor.Favorited = liked, saved
	} else {
		var prev PublicInteraction
		if err := tx.Where(p.Fields{"post_id": id, "uid": uid, "public_since": actor.PublicSince}).Take(&prev).Error; err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		actor.Liked, actor.Favorited = prev.Liked, prev.Favorited
		if favorite {
			actor.Favorited = saved
		} else {
			actor.Liked = liked
		}
	}
	if err := tx.Clauses(clause.OnConflict{UpdateAll: true}).Create(&actor).Error; err != nil {
		return err
	}
	e.Change, e.Actor = "interaction", uid
	e.Post.Liked, e.Post.Favorited = actor.Liked, actor.Favorited
	return p.Emit(ctx, tx, e)
}
