package messagestore

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	"qingbook/internal/platform/media"
	commonpb "qingbook/internal/rpc/proto"
	pb "qingbook/internal/services/message/proto"
)

const (
	partSize    = 512 << 10
	maxFile     = 8 << 20
	uploadTTL   = time.Hour
	partTimeout = 15 * time.Second
	// Work in progress is bounded even when a client never finishes.
	perSenderBytes = 64 << 20
	perChatBytes   = 512 << 20
)

// Bound decoded pixels, reassembled documents and transient object buffers
// separately per process. Never queue requests holding their payloads.
type mediaBudget struct {
	decoding  atomic.Int32
	scanning  atomic.Int32
	transfers atomic.Int32
}

func acquireMedia(counter *atomic.Int32, limit int32) bool {
	if counter.Add(1) > limit {
		counter.Add(-1)
		p.Count("media_busy")
		return false
	}
	return true
}

func (u ChatUpload) stateAt(now int64) string {
	if u.ExpiresAt > 0 && u.ExpiresAt <= now && (u.State == "uploading" || u.State == "scanning" || u.State == "ready") {
		return "expired"
	}
	return u.State
}

func (u ChatUpload) partCount() int32 { return int32((u.Size + partSize - 1) / partSize) }

func (u ChatUpload) status() *pb.UploadStatus {
	out := &pb.UploadStatus{UploadId: u.ID, State: u.stateAt(p.Now()), ExpiresAt: u.ExpiresAt, Width: u.Width, Height: u.Height}
	if u.Kind == "pdf" {
		out.ChunkSize = partSize
	}
	return out
}

// The head serializes quota checks with concurrent allocations and commits.
// The reservation is the idempotency record across devices and replicas.
func (s *Service) reserveUpload(ctx context.Context, u ChatUpload) (*ChatUpload, error) {
	if !p.ValidID(u.CID) || !p.ValidID(u.ClientID) || !p.ValidID(u.Owner) {
		return nil, p.Invalid
	}
	sh := s.Route(u.CID)
	err := sh.write(ctx, "reserve_upload", func(tx *gorm.DB) error {
		if _, err := sh.lockHead(tx, u.CID); err != nil {
			return err
		}
		var prev ChatUpload
		err := sh.On(tx, ChatUpload{}).Where(p.Fields{"cid": u.CID, "owner": u.Owner, "client_id": u.ClientID}).Take(&prev).Error
		if err == nil {
			if prev.Kind != u.Kind || prev.Epoch != u.Epoch || prev.Command != u.Command {
				return p.Duplicate
			}
			u = prev
			return nil
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		now := p.Now()
		var occupied []ChatUpload
		// A cancelled or rejected upload still occupies storage until the
		// collector has confirmed deletion of all of its objects.
		if err = sh.On(tx, ChatUpload{}).Select("owner", "byte_size").Where(p.Fields{"cid": u.CID}).
			Where(clause.Or(p.Eq("state", "bound"), p.Gt("expires_at", 0))).Limit(4096).Find(&occupied).Error; err != nil {
			return err
		}
		chat, personal := u.Size, u.Size
		for _, x := range occupied {
			chat += x.Size
			if x.Owner == u.Owner {
				personal += x.Size
			}
		}
		if chat > perChatBytes || personal > perSenderBytes || len(occupied) == 4096 {
			return p.Limited
		}
		u.ID, u.ExpiresAt, u.State = p.ID("upload"), now+uploadTTL.Milliseconds(), "uploading"
		return sh.On(tx, ChatUpload{}).Create(&u).Error
	})
	return &u, err
}

type uploadScope interface {
	GetConversationId() string
	GetMembershipEpoch() int64
	GetUploadId() string
}

func (sh Shard) loadUpload(tx *gorm.DB, uid string, r uploadScope, kind string) (*ChatUpload, error) {
	if !p.ValidID(r.GetUploadId()) {
		return nil, p.Invalid
	}
	var u ChatUpload
	err := sh.On(tx, ChatUpload{}).Where(p.Fields{"cid": r.GetConversationId(), "upload_id": r.GetUploadId(), "owner": uid, "epoch": r.GetMembershipEpoch(), "kind": kind}).Take(&u).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, p.Missing
	}
	return &u, err
}

// A part claim is recorded before the object write, so a failed or lost
// write can safely be retried or collected. Storage I/O stays outside SQL.
func (s *Service) savePart(ctx context.Context, u *ChatUpload, index int32, data []byte) error {
	if !acquireMedia(&s.mediaCalls.transfers, 8) {
		return p.Limited
	}
	defer s.mediaCalls.transfers.Add(-1)
	ctx, cancel := context.WithTimeout(ctx, partTimeout)
	defer cancel()
	sh := s.Route(u.CID)
	wrapped := media.WrapPart(u.ID, index, data)
	key := p.Hash(wrapped)
	where := p.Fields{"upload_id": u.ID, "part_index": index}
	var part ChatPart
	err := sh.write(ctx, "reserve_part", func(tx *gorm.DB) error {
		var current ChatUpload
		if err := p.Lock(sh.On(tx, ChatUpload{})).Where(p.Fields{"upload_id": u.ID}).Take(&current).Error; err != nil {
			return err
		}
		if !slices.Contains([]string{"uploading", "ready", "bound", "scanning"}, current.stateAt(p.Now())) {
			return p.Conflict
		}
		err := sh.On(tx, ChatPart{}).Where(where).Take(&part).Error
		if err == nil {
			if part.ObjectKey != key {
				return p.Duplicate
			}
			return nil
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if current.stateAt(p.Now()) != "uploading" {
			return p.Conflict
		}
		return sh.On(tx, ChatPart{}).Create(&ChatPart{ID: u.ID, CID: u.CID, Index: index, ObjectKey: key}).Error
	})
	if err != nil || part.Ready {
		return err
	}
	saved, err := s.Objects.Put(ctx, wrapped)
	if err != nil || saved != key {
		return p.Unavailable
	}
	return sh.write(ctx, "save_part", func(tx *gorm.DB) error {
		var current ChatUpload
		if err := p.Lock(sh.On(tx, ChatUpload{})).Where(p.Fields{"upload_id": u.ID}).Take(&current).Error; err != nil {
			return err
		}
		if state := current.stateAt(p.Now()); state != "uploading" {
			if state == "ready" || state == "bound" || state == "scanning" {
				return nil
			}
			return p.Conflict
		}
		return sh.On(tx, ChatPart{}).Where(where).Update("ready", true).Error
	})
}

func (s *Service) StoreUploadChatImage(ctx context.Context, r *pb.ImageUpload) (*pb.UploadStatus, error) {
	if !acquireMedia(&s.mediaCalls.decoding, 1) {
		return nil, p.Limited
	}
	defer s.mediaCalls.decoding.Add(-1)
	full, thumb, w, h, err := media.ChatJPEG(r.Image)
	if err != nil {
		return nil, err
	}
	u, err := s.reserveUpload(ctx, ChatUpload{CID: r.ConversationId, Owner: p.UID(ctx), Epoch: r.MembershipEpoch, ClientID: r.ClientMsgId, Kind: "image", Command: p.Digest(r), Size: int64(len(full) + len(thumb)), Width: w, Height: h})
	if err != nil {
		return nil, err
	}
	if u.stateAt(p.Now()) != "uploading" {
		return u.status(), nil
	}
	for i, b := range [][]byte{full, thumb} {
		if err = s.savePart(ctx, u, int32(i), b); err != nil {
			return nil, err
		}
	}
	sh := s.Route(u.CID)
	err = sh.write(ctx, "finish_image", func(tx *gorm.DB) error {
		if e := sh.On(tx, ChatUpload{}).Where(p.Fields{"upload_id": u.ID, "state": "uploading"}).Where(p.Gt("expires_at", p.Now())).Update("state", "ready").Error; e != nil {
			return e
		}
		return sh.On(tx, ChatUpload{}).Where(p.Fields{"upload_id": u.ID}).Take(u).Error
	})
	if err != nil {
		return nil, err
	}
	return u.status(), nil
}

func (sh Shard) bindUpload(tx *gorm.DB, call *appendCall, row *Message) error {
	r := call.req
	u, err := sh.loadUpload(p.Lock(tx), row.Sender, r, r.Type)
	if err != nil {
		return err
	}
	if u.ClientID != row.ClientID {
		return p.Duplicate
	}
	if u.stateAt(p.Now()) != "ready" {
		return p.Conflict
	}
	item := &pb.Item{Text: r.Text, Width: u.Width, Height: u.Height}
	if u.Kind == "pdf" {
		item.FileName, item.FileSize = u.Name, u.Size
	}
	row.Body, err = proto.Marshal(item)
	if err != nil {
		return err
	}
	return sh.On(tx, ChatUpload{}).Where(p.Fields{"upload_id": u.ID}).Updates(p.Fields{"mid": row.MID, "seq": row.Seq, "sent_at": row.CreatedAt, "state": "bound", "expires_at": 0}).Error
}

func (s *Service) readPart(ctx context.Context, cid, mid, kind string, index int32) ([]byte, bool, error) {
	if !acquireMedia(&s.mediaCalls.transfers, 8) {
		return nil, false, p.Limited
	}
	defer s.mediaCalls.transfers.Add(-1)
	sh := s.Route(cid)
	q := sh.DB.WithContext(ctx)
	var u ChatUpload
	err := sh.On(q, ChatUpload{}).Where(p.Fields{"cid": cid, "mid": mid, "kind": kind, "state": "bound"}).Take(&u).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, false, p.Missing
	}
	if err != nil {
		return nil, false, err
	}
	if index < 0 || kind == "pdf" && index >= u.partCount() {
		return nil, false, p.Invalid
	}
	var part ChatPart
	if err = sh.On(q, ChatPart{}).Where(p.Fields{"upload_id": u.ID, "part_index": index, "ready": true}).Take(&part).Error; err != nil {
		return nil, false, p.Unavailable
	}
	data, err := media.GetPart(ctx, s.Objects, u.ID, index, part.ObjectKey)
	if err != nil {
		return nil, false, p.Unavailable
	}
	return data, index+1 < u.partCount(), nil
}

func (s *Service) StoreGetChatImage(ctx context.Context, r *pb.ChatImageQuery) (*commonpb.Avatar, error) {
	var index int32
	switch r.Variant {
	case "thumb":
		index = 1
	case "full":
	default:
		return nil, p.Invalid
	}
	data, _, err := s.readPart(ctx, r.ConversationId, r.MessageId, "image", index)
	if err != nil {
		return nil, err
	}
	return &commonpb.Avatar{ContentType: "image/jpeg", Data: data}, nil
}

// Bound and revoked messages have no expiry. A recalled source immediately
// loses read authority. Its private objects await the evidence retention policy.
func (s *Service) CleanupUploads(ctx context.Context) error {
	// A cancellation can race a previously claimed Put. Give outstanding
	// writes two full object timeouts before removing claims and objects.
	now := p.Now() - (2 * partTimeout).Milliseconds()
	for _, sh := range s.all() {
		var rows []ChatUpload
		err := sh.On(sh.DB.WithContext(ctx), ChatUpload{}).Where(p.Gt("expires_at", 0)).Where(p.Lte("expires_at", now)).
			Order(p.Asc("expires_at")).Limit(64).Find(&rows).Error
		if err != nil {
			return err
		}
		for _, u := range rows {
			if err = s.collectUpload(ctx, sh, u.ID, now); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Service) collectUpload(ctx context.Context, sh Shard, id string, now int64) error {
	var parts []ChatPart
	where := p.Fields{"upload_id": id}
	err := sh.write(ctx, "expire_upload", func(tx *gorm.DB) error {
		var u ChatUpload
		if err := p.Lock(sh.On(tx, ChatUpload{})).Where(where).Take(&u).Error; err != nil {
			return err
		}
		if u.ExpiresAt <= 0 || u.ExpiresAt > now || !slices.Contains([]string{"cancelled", "rejected", "expired"}, u.stateAt(now)) {
			return nil
		}
		if err := sh.On(tx, ChatUpload{}).Where(where).Updates(p.Fields{"state": u.stateAt(now), "file_name": ""}).Error; err != nil {
			return err
		}
		return sh.On(tx, ChatPart{}).Where(where).Find(&parts).Error
	})
	if err != nil {
		return err
	}
	for _, part := range parts {
		if err = media.DeletePart(ctx, s.Objects, part.ObjectKey); err != nil {
			return err
		}
	}
	return sh.write(ctx, "forget_parts", func(tx *gorm.DB) error {
		res := sh.On(tx, ChatUpload{}).Where(where).Where(p.Fields{"state": []string{"expired", "rejected", "cancelled"}}).
			Where(p.Gt("expires_at", 0)).Where(p.Lte("expires_at", now)).Update("expires_at", 0)
		if res.Error != nil || res.RowsAffected == 0 {
			return res.Error
		}
		return sh.On(tx, ChatPart{}).Where(where).Delete(&ChatPart{}).Error
	})
}
