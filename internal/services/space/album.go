package space

import (
	"context"
	"slices"
	"time"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	cal "qingbook/internal/services/calendar/proto"
	pb "qingbook/internal/services/space/proto"
)

// No bytes or other users' album metadata are copied into a draft.
type AlbumExport struct {
	DraftID                                    string `gorm:"type:varchar(80);primaryKey"`
	Owner, ConversationID, ActivityID, PhotoID string `gorm:"type:varchar(80)"`
	Epoch, ExpiresAt                           int64
	PostID                                     string `gorm:"type:varchar(80);index"`
}

func init() { Models = append(Models, &AlbumExport{}) }

func (d AlbumExport) target() *cal.AlbumTarget {
	return &cal.AlbumTarget{ConversationId: d.ConversationID, MembershipEpoch: d.Epoch, ActivityId: d.ActivityID, PhotoId: d.PhotoID, Variant: "full"}
}

func (s *Service) PrepareAlbumPost(ctx context.Context, r *pb.AlbumDraftRequest) (*pb.AlbumDraft, error) {
	if !r.RightsConfirmed {
		return nil, p.Forbidden
	}
	d := AlbumExport{DraftID: p.ID("draft"), Owner: p.UID(ctx), ConversationID: r.ConversationId, ActivityID: r.ActivityId, Epoch: r.MembershipEpoch, PhotoID: r.PhotoId, ExpiresAt: p.Now() + (15 * time.Minute).Milliseconds()}
	x, err := s.Calendar.GetAlbumSource(ctx, d.target())
	if err != nil {
		return nil, err
	}
	if x.AuthorId != d.Owner {
		return nil, p.Forbidden
	}
	ref := new(pb.AlbumDraft)
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "album_draft", r.OperationId, r, ref, func() error {
			ref.DraftId, ref.Version, ref.ExpiresAt = d.DraftID, 1, d.ExpiresAt
			return tx.Create(&d).Error
		})
	})
	return ref, err
}

func (s *Service) PublishAlbumPost(ctx context.Context, r *pb.AlbumPublish) (*pb.Post, error) {
	if !p.ValidID(r.DraftId) || !p.ValidID(r.OperationId) || r.ExpectedVersion != 1 || !slices.Contains([]string{"public", "friends", "private"}, r.Visibility) || r.Text != "" && !p.ValidText(r.Text, 4096) {
		return nil, p.Invalid
	}
	key := p.Fields{"owner": p.UID(ctx), "draft_id": r.DraftId}
	var d AlbumExport
	if err := s.DB.WithContext(ctx).Where(key).Limit(1).Find(&d).Error; err != nil {
		return nil, err
	}
	if d.DraftID == "" {
		return nil, p.Missing
	}
	var image string
	if d.PostID == "" {
		if d.ExpiresAt <= p.Now() {
			return nil, p.Conflict
		}
		photo, err := s.Calendar.GetAlbumSource(ctx, d.target())
		if err != nil {
			return nil, err
		}
		if photo.AuthorId != d.Owner {
			return nil, p.Forbidden
		}
		data, err := s.Calendar.GetAlbumImage(ctx, d.target())
		if err != nil {
			return nil, err
		}
		// The source is the bounded, metadata-free server JPEG, not a client URL.
		if data.ContentType != "image/jpeg" || len(data.Data) == 0 || len(data.Data) > 1<<20 {
			return nil, p.Invalid
		}
		image, err = s.Objects.Put(ctx, data.Data)
		if err != nil {
			return nil, err
		}
	}
	ref := new(pb.PostID)
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "album_publish", r.OperationId, r, ref, func() error {
			var current AlbumExport
			if e := p.Lock(tx).Where(key).Take(&current).Error; e != nil {
				return e
			}
			if current.PostID != "" || current.ExpiresAt <= p.Now() || image == "" {
				return p.Conflict
			}
			if e := p.TakeQuota(tx, "posts:"+d.Owner, time.Minute, 60); e != nil {
				return e
			}
			now := p.Now()
			ref.PostId = p.ID("post")
			post := &Post{PostID: ref.PostId, Author: d.Owner, BodyText: r.Text, Visibility: r.Visibility, ImageKey: image, CreatedAt: now, UpdatedAt: now, Version: 1}
			if e := tx.Create(post).Error; e != nil {
				return e
			}
			if e := tx.Model(&current).Update("post_id", ref.PostId).Error; e != nil {
				return e
			}
			if e := projectPost(ctx, tx, ref.PostId, true); e != nil {
				return e
			}
			return p.Emit(ctx, tx, p.Event{Kind: "space.changed", Key: ref.PostId, Version: 1, Users: []string{d.Owner}})
		})
	})
	if err != nil {
		return nil, err
	}
	return s.GetPost(ctx, ref)
}
