package calendar

import (
	"context"
	"strconv"
	"strings"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	pb "qingbook/internal/services/calendar/proto"
	msg "qingbook/internal/services/message/proto"
)

type AlbumItem struct {
	PhotoID        string `gorm:"type:varchar(80);primaryKey"`
	ActivityID     string `gorm:"type:varchar(80);uniqueIndex:ux_album_source;index:ix_album_page"`
	MID            string `gorm:"column:mid;type:varchar(80);uniqueIndex:ux_album_source"`
	Author         string `gorm:"type:varchar(80)"`
	Epoch, Version int64
	AddedAt        int64 `gorm:"index:ix_album_page"`
	Removed        bool
}

func init() { Models = append(Models, &AlbumItem{}) }

func albumActivity(ctx context.Context, db *gorm.DB, cid, id string) (*entry, error) {
	x, e := get(ctx, db, id)
	if e != nil {
		return nil, e
	}
	if x.ConversationId != cid || x.Status != "active" {
		return nil, p.Missing
	}
	return x, nil
}

func (s *Service) albumMembers(ctx context.Context, cid string, epoch int64) (map[string]int64, error) {
	roster, err := s.Group.ListMembers(ctx, &commonpb.Scope{ConversationId: cid, MembershipEpoch: epoch})
	if err != nil {
		return nil, err
	}
	live := make(map[string]int64, len(roster.Members))
	for _, m := range roster.Members {
		live[m.UserId] = m.MembershipEpoch
	}
	if live[p.UID(ctx)] != epoch || epoch < 1 {
		return nil, p.Stale
	}
	return live, nil
}

func (s *Service) albumView(ctx context.Context, cid string, epoch int64, row AlbumItem) (*pb.AlbumPhoto, error) {
	v, err := s.Message.CheckVisible(ctx, &msg.Targets{ConversationId: cid, MembershipEpoch: epoch, MessageIds: []string{row.MID}})
	if err != nil {
		return nil, err
	}
	if len(v.Messages) != 1 || v.Messages[0].SenderId != row.Author || v.Messages[0].Type != "image" {
		return nil, p.Missing
	}
	return &pb.AlbumPhoto{PhotoId: row.PhotoID, MessageId: row.MID, AuthorId: row.Author, AddedAt: row.AddedAt, Version: row.Version}, nil
}

func (s *Service) AddAlbumPhoto(ctx context.Context, r *pb.AlbumTarget) (*pb.AlbumPhoto, error) {
	if r.PhotoId != "" || !p.ValidID(r.MessageId) || r.ExpectedVersion != 0 || r.Variant != "" {
		return nil, p.Invalid
	}
	if _, e := s.access(ctx, r.ConversationId, r.MembershipEpoch, "send"); e != nil {
		return nil, e
	}
	item := AlbumItem{ActivityID: r.ActivityId, MID: r.MessageId, Epoch: r.MembershipEpoch, Author: p.UID(ctx)}
	if _, e := s.albumView(ctx, r.ConversationId, r.MembershipEpoch, item); e != nil {
		return nil, e
	}
	ref := new(pb.AlbumPhoto)
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "album_add", r.OperationId, r, ref, func() error {
			if _, e := albumActivity(ctx, p.Lock(tx), r.ConversationId, r.ActivityId); e != nil {
				return e
			}
			var old AlbumItem
			if e := p.Lock(tx).Where(p.Fields{"activity_id": r.ActivityId, "mid": r.MessageId}).Limit(1).Find(&old).Error; e != nil {
				return e
			}
			if old.Version > 0 {
				if old.Removed || old.Epoch != r.MembershipEpoch {
					return p.Conflict
				}
				ref.PhotoId = old.PhotoID
				return nil
			}
			item.PhotoID, item.AddedAt, item.Version = p.ID("photo"), p.Now(), 1
			ref.PhotoId = item.PhotoID
			if e := tx.Create(&item).Error; e != nil {
				return e
			}
			return p.Emit(ctx, tx, p.Event{Kind: "album.changed", CID: r.ConversationId, Key: r.ActivityId, Version: 1})
		})
	})
	if err != nil {
		return nil, err
	}
	return s.GetAlbumSource(ctx, &pb.AlbumTarget{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, ActivityId: r.ActivityId, PhotoId: ref.PhotoId})
}

func (s *Service) GetAlbumSource(ctx context.Context, r *pb.AlbumTarget) (*pb.AlbumPhoto, error) {
	if !p.ValidID(r.PhotoId) {
		return nil, p.Invalid
	}
	live, err := s.albumMembers(ctx, r.ConversationId, r.MembershipEpoch)
	if err != nil {
		return nil, err
	}
	db := s.DB.WithContext(ctx)
	if _, err = albumActivity(ctx, db, r.ConversationId, r.ActivityId); err != nil {
		return nil, err
	}
	var item AlbumItem
	if err = db.Where(p.Fields{"photo_id": r.PhotoId, "activity_id": r.ActivityId, "removed": false}).Limit(1).Find(&item).Error; err != nil {
		return nil, err
	}
	if item.Version == 0 || live[item.Author] != item.Epoch {
		return nil, p.Missing
	}
	return s.albumView(ctx, r.ConversationId, r.MembershipEpoch, item)
}

func (s *Service) GetAlbumImage(ctx context.Context, r *pb.AlbumTarget) (*commonpb.Avatar, error) {
	v, err := s.GetAlbumSource(ctx, r)
	if err != nil {
		return nil, err
	}
	data, err := s.Message.GetChatImage(ctx, &msg.ChatImageQuery{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, MessageId: v.MessageId, Variant: r.Variant})
	if err != nil {
		return nil, err
	}
	if _, err = s.GetAlbumSource(ctx, r); err != nil {
		return nil, err
	}
	return data, nil
}

func (s *Service) RemoveAlbumPhoto(ctx context.Context, r *pb.AlbumTarget) (*commonpb.Empty, error) {
	if !p.ValidID(r.PhotoId) || r.ExpectedVersion < 1 {
		return nil, p.Invalid
	}
	if _, err := s.access(ctx, r.ConversationId, r.MembershipEpoch, "read"); err != nil {
		return nil, err
	}
	return &commonpb.Empty{}, s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "album_remove", r.OperationId, r, &commonpb.Empty{}, func() error {
			x, e := albumActivity(ctx, p.Lock(tx), r.ConversationId, r.ActivityId)
			if e != nil {
				return e
			}
			var row AlbumItem
			if e = p.Lock(tx).Where(p.Fields{"photo_id": r.PhotoId, "activity_id": r.ActivityId}).Limit(1).Find(&row).Error; e != nil {
				return e
			}
			if row.Version == 0 {
				return p.Missing
			}
			if (row.Author != p.UID(ctx) || row.Epoch != r.MembershipEpoch) && (x.OrganizerId != p.UID(ctx) || x.organizerEpoch != r.MembershipEpoch) {
				return p.Forbidden
			}
			if row.Version != r.ExpectedVersion || row.Removed {
				return p.Conflict
			}
			if e = tx.Model(&row).Updates(p.Fields{"removed": true, "version": row.Version + 1}).Error; e != nil {
				return e
			}
			return p.Emit(ctx, tx, p.Event{Kind: "album.changed", CID: r.ConversationId, Key: r.ActivityId, Version: row.Version + 1})
		})
	})
}

func (s *Service) ListAlbumPhotos(ctx context.Context, r *pb.AlbumQuery) (*pb.AlbumPhotos, error) {
	if r.Limit < 0 {
		return nil, p.Invalid
	}
	live, err := s.albumMembers(ctx, r.ConversationId, r.MembershipEpoch)
	if err != nil {
		return nil, err
	}
	db := s.DB.WithContext(ctx)
	if _, err = albumActivity(ctx, db, r.ConversationId, r.ActivityId); err != nil {
		return nil, err
	}
	prefix := p.CommandKey(p.UID(ctx), r.ActivityId, strconv.FormatInt(r.MembershipEpoch, 10)) + "."
	raw := strings.TrimPrefix(r.Cursor, prefix)
	if r.Cursor != "" && (raw == r.Cursor || raw == "") {
		return nil, p.Invalid
	}
	at, id, err := p.ParseCursor(raw)
	if err != nil {
		return nil, err
	}
	q := db.Where(p.Fields{"activity_id": r.ActivityId, "removed": false})
	if at != 0 {
		q = q.Where(p.Before("added_at", at, "photo_id", id))
	}
	limit := p.Limit(r.Limit)
	var rows []AlbumItem
	if err = q.Order(p.Desc("added_at")).Order(p.Desc("photo_id")).Limit(limit + 1).Find(&rows).Error; err != nil {
		return nil, err
	}
	out := new(pb.AlbumPhotos)
	if len(rows) > limit {
		out.Next = prefix + p.Cursor(rows[limit-1].AddedAt, rows[limit-1].PhotoID)
		rows = rows[:limit]
	}
	// Validate the whole page in one RPC. One target per decision keeps a
	// single recalled or hidden source from suppressing unrelated photos.
	query := &msg.ViewerBatch{ConversationId: r.ConversationId}
	eligible := rows[:0]
	for _, row := range rows {
		if live[row.Author] != row.Epoch {
			continue
		}
		eligible = append(eligible, row)
		query.Viewers = append(query.Viewers, &msg.Viewer{UserId: p.UID(ctx), MembershipEpoch: r.MembershipEpoch, MessageIds: []string{row.MID}})
	}
	if len(eligible) == 0 {
		return out, nil
	}
	checked, err := s.Message.BatchCheckVisible(ctx, query)
	if err != nil {
		return nil, err
	}
	if len(checked.GetDecisions()) != len(eligible) {
		return nil, p.Unavailable
	}
	for i, row := range eligible {
		switch checked.Decisions[i].GetResult() {
		case msg.ViewDecision_VISIBLE:
			out.Photos = append(out.Photos, &pb.AlbumPhoto{PhotoId: row.PhotoID, MessageId: row.MID, AuthorId: row.Author, AddedAt: row.AddedAt, Version: row.Version})
		case msg.ViewDecision_NOT_FOUND:
			if row.Author == p.UID(ctx) {
				out.Photos = append(out.Photos, &pb.AlbumPhoto{PhotoId: row.PhotoID, Version: row.Version, Unavailable: true})
			}
		case msg.ViewDecision_NOT_MEMBER, msg.ViewDecision_EPOCH_STALE:
			return nil, p.Stale
		default:
			return nil, p.Unavailable
		}
	}
	return out, nil
}
