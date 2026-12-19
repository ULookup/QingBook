package receipt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gen/field"
	"gorm.io/gorm"

	"qingbook/internal/cache"
	p "qingbook/internal/platform"
	"qingbook/internal/rpc/access"
	commonpb "qingbook/internal/rpc/proto"
	messagepb "qingbook/internal/services/message/proto"
	receiptpb "qingbook/internal/services/receipt/proto"
)

var changed = status.Error(codes.FailedPrecondition, "READERS_CHANGED")

func (s *Service) snapshot(ctx context.Context, r *receiptpb.ReaderQuery, seq int64, author string, g *commonpb.Grant) ([]string, int64, error) {
	members := map[string]int64{}
	ver := g.MemberVersion
	if g.PeerId != "" {
		members[p.UID(ctx)] = 0
		members[g.PeerId] = 0
	} else {
		current, e := s.Group.ListMembers(ctx, &commonpb.Scope{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch})
		if e != nil {
			return nil, 0, e
		}
		ver = current.MemberVersion
		for _, m := range current.Members {
			members[m.UserId] = m.MembershipEpoch
		}
	}
	delete(members, author)
	var rows []ReadRange
	err := s.DB.WithContext(ctx).Select("uid", "epoch").Where(p.Fields{"cid": r.ConversationId}).
		Where(p.Lte("start_seq", seq)).Where(p.Gte("end_seq", seq)).Order(p.Asc("uid")).Find(&rows).Error
	if err != nil {
		return nil, 0, err
	}
	var ids []string
	for _, row := range rows {
		if active, ok := members[row.UID]; ok && row.Epoch == active {
			ids = append(ids, row.UID)
			delete(members, row.UID)
		}
	}
	return ids, ver, nil
}

// Read heads only increase and are never deleted, including on departure.
// Their sum changes on every successful report that changes any range. This
// small aggregate avoids a global write lock on one revision per large group.
func (s *Service) currentReaders(ctx context.Context, r *receiptpb.ReaderQuery, item *messagepb.Item, g *commonpb.Grant) ([]string, int64, error) {
	if s.Cache == nil || g.PeerId != "" {
		return s.snapshot(ctx, r, item.Seq, item.SenderId, g)
	}
	var version struct{ Revision int64 }
	err := s.DB.WithContext(ctx).Model(&ReadHead{}).Clauses(p.Project(field.NewInt64("", "version").Sum().As("revision"))).
		Where(p.Eq("cid", r.ConversationId)).Find(&version).Error
	if err != nil {
		return nil, 0, err
	}
	key := "qs:readers:v1:" + p.CommandKey(r.ConversationId, r.MessageId, fmt.Sprintf("%d:%d", g.MemberVersion, version.Revision))
	var ids []string
	if data := cache.Get(ctx, s.Cache, key); len(data) > 0 && json.Unmarshal(data, &ids) == nil {
		p.Count("readers_cache_hit")
		return ids, g.MemberVersion, nil
	}
	ids, ver, err := s.snapshot(ctx, r, item.Seq, item.SenderId, g)
	if err == nil && ver == g.MemberVersion {
		data, _ := json.Marshal(ids)
		cache.Set(ctx, s.Cache, key, data, s.SnapshotTTL)
	}
	return ids, ver, err
}

type cachedPage struct {
	Expires int64
	IDs     []string
}

func pageKey(uid, key string, r *receiptpb.ReaderQuery, version int64) string {
	target := p.CommandKey(r.ConversationId, r.MessageId, fmt.Sprintf("%d:%d", r.MembershipEpoch, version))
	return "qs:reader-page:v1:" + p.CommandKey(uid, key, target)
}

type snapshotRef struct {
	Key     string
	Expires int64
}

// Reopening the same reader list should not write thousands of IDs to SQL
// on each hit. Only a just-created snapshot with exactly the same owner,
// scope, membership and ordered list is reusable. SQL remains the durable
// fallback for every issued cursor if the entire cache disappears.
func (s *Service) savePage(ctx context.Context, r *receiptpb.ReaderQuery, version int64, ids []string) (string, error) {
	uid := p.UID(ctx)
	data, err := json.Marshal(ids)
	if err != nil {
		return "", err
	}
	refKey := "qs:reader-ref:v1:" + p.Hash([]byte(pageKey(uid, p.Hash(data), r, version)))
	reuse := min(10*time.Second, s.SnapshotTTL/10)
	result := s.snapshots.DoChan(refKey, func() (any, error) {
		limit := s.Timeout
		if limit <= 0 {
			limit = 5 * time.Second
		}
		load, cancel := context.WithTimeout(context.WithoutCancel(ctx), limit)
		defer cancel()
		var ref snapshotRef
		if value := cache.Get(load, s.Cache, refKey); len(value) > 0 && json.Unmarshal(value, &ref) == nil &&
			p.ValidID(ref.Key) && ref.Expires > p.Now()+(s.SnapshotTTL-reuse).Milliseconds() {
			p.Count("reader_snapshot_reused")
			return ref.Key, nil
		}
		key, expires := p.ID("read"), p.Now()+s.SnapshotTTL.Milliseconds()
		snapshot := ReaderSnapshot{SnapshotID: key, UID: uid, MID: r.MessageId, CID: r.ConversationId,
			Epoch: r.MembershipEpoch, MemberVersion: version, ExpiresAt: expires, Readers: data}
		if err := s.DB.WithContext(load).Create(&snapshot).Error; err != nil {
			return nil, err
		}
		if s.Cache != nil {
			view, _ := json.Marshal(cachedPage{Expires: expires, IDs: ids})
			refData, _ := json.Marshal(snapshotRef{Key: key, Expires: expires})
			cache.Set(load, s.Cache, pageKey(uid, key, r, version), view, s.SnapshotTTL)
			cache.Set(load, s.Cache, refKey, refData, reuse)
		}
		return key, nil
	})
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case r := <-result:
		if r.Err != nil {
			return "", r.Err
		}
		return r.Val.(string), nil
	}
}

func (s *Service) readPage(ctx context.Context, key string, r *receiptpb.ReaderQuery, version int64) ([]string, error) {
	uid := p.UID(ctx)
	var page cachedPage
	if b := cache.Get(ctx, s.Cache, pageKey(uid, key, r, version)); len(b) > 0 && json.Unmarshal(b, &page) == nil && page.Expires > p.Now() {
		return page.IDs, nil
	}
	var snapshot ReaderSnapshot
	err := s.DB.WithContext(ctx).Select("readers").
		Where(p.Fields{"snapshot_id": key, "uid": uid, "mid": r.MessageId, "cid": r.ConversationId, "epoch": r.MembershipEpoch, "member_version": version}).
		Where(p.Gt("expires_at", p.Now())).Take(&snapshot).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		p.Count("readers_changed")
		return nil, changed
	}
	if err != nil {
		return nil, err
	}
	var ids []string
	if json.Unmarshal(snapshot.Readers, &ids) != nil {
		return nil, p.Unavailable
	}
	return ids, nil
}

func (s *Service) GetReaders(ctx context.Context, r *receiptpb.ReaderQuery) (*receiptpb.Readers, error) {
	if !p.ValidID(r.MessageId) || r.Limit < 0 {
		return nil, p.Invalid
	}
	target, e := s.Message.CheckVisible(ctx, &messagepb.Targets{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, MessageIds: []string{r.MessageId}})
	if e != nil {
		return nil, e
	}
	item := target.Messages[0]
	g, e := access.Check(ctx, s.Friend, s.Group, r.ConversationId, r.MembershipEpoch, "read")
	if e != nil {
		return nil, e
	}
	limit := p.Limit(r.Limit)
	var ids []string
	var key string
	offset := 0
	version := g.MemberVersion
	if r.Cursor == "" {
		ids, version, e = s.currentReaders(ctx, r, item, g)
		if e != nil {
			return nil, e
		}
		if len(ids) > limit {
			key, e = s.savePage(ctx, r, version, ids)
			if e != nil {
				return nil, e
			}
		}
	} else {
		var index string
		var ok bool
		key, index, ok = strings.Cut(r.Cursor, ":")
		if !ok || !p.ValidID(key) {
			return nil, p.Invalid
		}
		offset, e = strconv.Atoi(index)
		if e != nil || offset < 1 {
			return nil, p.Invalid
		}
		ids, e = s.readPage(ctx, key, r, version)
		if e != nil {
			return nil, e
		}
		if offset >= len(ids) {
			return nil, p.Invalid
		}
	}
	end := min(len(ids), offset+limit)
	result := &receiptpb.Readers{Seq: item.Seq, MemberVersion: version, Count: int32(len(ids)), Readers: ids[offset:end]}
	if end < len(ids) {
		result.Next = key + ":" + strconv.Itoa(end)
	}
	return result, nil
}
