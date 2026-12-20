package user

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	"qingbook/internal/platform/media"
	commonpb "qingbook/internal/rpc/proto"
	authpb "qingbook/internal/services/auth/proto"
	friendpb "qingbook/internal/services/friend/proto"
	userpb "qingbook/internal/services/user/proto"
)

type Service struct {
	userpb.UnimplementedUserServer
	DB      *p.DB
	Auth    authpb.AuthClient
	Friend  friendpb.FriendClient
	Objects media.Objects
	Cache   *redis.Client
	origins singleflight.Group
}

// GetBusinessCapabilities advertises the protocol, never a user's permissions.
// The gateway adds the sharing restrictions of the current deployment.
func (s *Service) GetBusinessCapabilities(context.Context, *commonpb.Empty) (*userpb.BusinessCapabilities, error) {
	return &userpb.BusinessCapabilities{Revision: 1, Supported: []string{
		"QB04", "QB05", "QB06", "QB07", "QB08", "QB09", "QB10", "QB11", "QB12",
		"QB13", "QB14", "QB15", "QB16", "QB17", "QB18", "QB19", "QB20",
	}}, nil
}

func (s *Service) GetProfile(ctx context.Context, r *userpb.ProfileQuery) (*userpb.Profile, error) {
	if r.UserId == "" {
		r.UserId = p.UID(ctx)
	}
	if r.PreviewAs != "" && (r.UserId != p.UID(ctx) || r.PreviewAs != "friends" && r.PreviewAs != "public") {
		return nil, p.Invalid
	}
	out, err := s.profiles(ctx, []string{r.UserId}, r.PreviewAs)
	if err != nil {
		return nil, err
	}
	if len(out.Profiles) == 0 {
		return nil, p.Missing
	}
	return out.Profiles[0], nil
}

func (s *Service) BatchProfiles(ctx context.Context, r *commonpb.IDs) (*userpb.Profiles, error) {
	if len(r.UserIds) == 0 || len(r.UserIds) > 200 {
		return nil, p.Invalid
	}
	return s.profiles(ctx, r.UserIds, "")
}

func (s *Service) profiles(ctx context.Context, ids []string, preview string) (*userpb.Profiles, error) {
	for _, id := range ids {
		if !p.ValidID(id) {
			return nil, p.Invalid
		}
	}
	existing, err := s.Auth.ExistingUsers(ctx, &authpb.UserLookup{UserIds: ids})
	if err != nil {
		return nil, err
	}
	byID := map[string]*userpb.Profile{}
	var others []string
	for _, id := range existing.UserIds {
		byID[id] = &userpb.Profile{UserId: id, Nickname: "青书用户" + id[max(0, len(id)-6):]}
		if id != p.UID(ctx) {
			others = append(others, id)
		}
	}
	friends := []string{}
	if len(others) > 0 {
		rel, err := s.Friend.BatchRelations(ctx, &commonpb.IDs{UserIds: others})
		if err != nil {
			return nil, err
		}
		friends = rel.Friends
	}
	// Load disclosures and privacy policy from the authoritative store.
	// Redis contains only immutable avatar metadata.
	var rows []Profile
	if err := s.DB.WithContext(ctx).Select("uid", "payload").Where(p.Fields{"uid": ids}).Find(&rows).Error; err != nil {
		return nil, err
	}
	for _, row := range rows {
		if v := byID[row.UID]; v != nil {
			if err := proto.Unmarshal(row.Payload, v); err != nil {
				return nil, err
			}
		}
	}
	out := new(userpb.Profiles)
	for _, id := range ids {
		v := byID[id]
		if v == nil {
			continue
		}
		delete(byID, id)
		if id != p.UID(ctx) || preview != "" {
			friend := preview == "friends" || slices.Contains(friends, id)
			for name := range v.Fields {
				scope := v.Visibility[name]
				if scope != "public" && !(scope == "friends" && friend) {
					delete(v.Fields, name)
				}
			}
			v.Visibility = nil
		}
		out.Profiles = append(out.Profiles, v)
	}
	return out, nil
}

func (s *Service) UpdateProfile(ctx context.Context, r *userpb.Profile) (*userpb.Profile, error) {
	uid := p.UID(ctx)
	if r.UserId != "" && r.UserId != uid || !p.ValidText(r.Nickname, 40) || r.Version < 0 {
		return nil, p.Invalid
	}
	r.UserId = uid
	valid := []string{"gender", "birthday", "zodiac", "location", "school", "company"}
	for k, v := range r.Fields {
		if !slices.Contains(valid, k) || len(v) > 400 {
			return nil, p.Invalid
		}
		if k == "birthday" && v != "" {
			if _, e := time.Parse(time.DateOnly, v); e != nil {
				return nil, p.Invalid
			}
		}
	}
	for k, v := range r.Visibility {
		if !slices.Contains(valid, k) || !slices.Contains([]string{"public", "friends", "private"}, v) {
			return nil, p.Invalid
		}
	}
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		if r.AvatarId != "" {
			var n int64
			if e := tx.Model(&Avatar{}).Where(p.Fields{"uid": uid, "avatar_id": r.AvatarId}).Count(&n).Error; e != nil {
				return e
			}
			if n == 0 {
				return p.Invalid
			}
		}
		r.Version++
		data, e := proto.Marshal(r)
		if e != nil {
			return e
		}
		if r.Version == 1 {
			e = tx.Create(&Profile{UID: uid, Version: r.Version, Payload: data}).Error
			if p.Unique(e) {
				return p.Conflict
			}
		} else {
			res := tx.Model(&Profile{}).Where(p.Fields{"uid": uid, "version": r.Version - 1}).Updates(p.Fields{"version": r.Version, "payload": data})
			e = res.Error
			if e == nil && res.RowsAffected != 1 {
				return p.Conflict
			}
		}
		if e != nil {
			return e
		}
		return p.Emit(ctx, tx, p.Event{Kind: "profile.changed", Key: uid, Users: []string{uid}, Version: r.Version})
	})
	return r, err
}

func (s *Service) UploadAvatar(ctx context.Context, r *commonpb.Avatar) (*userpb.AvatarID, error) {
	key, err := media.PutImage(ctx, s.Objects, r)
	if err != nil {
		return nil, err
	}
	id := avatarID(p.UID(ctx), key)
	err = p.InsertOnce(s.DB.WithContext(ctx), &Avatar{UID: p.UID(ctx), AvatarID: id, ObjectKey: key})
	return &userpb.AvatarID{AvatarId: id}, err
}

func avatarID(uid, object string) string { return "av-" + p.Hash([]byte(uid+":"+object)) }

func (s *Service) GetAvatar(ctx context.Context, r *commonpb.UserID) (*commonpb.Avatar, error) {
	v, err := s.GetProfile(ctx, &userpb.ProfileQuery{UserId: r.UserId})
	if err != nil {
		return nil, err
	}
	if v.AvatarId == "" {
		return nil, p.Missing
	}
	key := "qs:avatar:" + v.AvatarId
	var obj string
	if s.Cache != nil {
		short, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
		obj, err = s.Cache.Get(short, key).Result()
		cancel()
		if err != nil && !errors.Is(err, redis.Nil) {
			p.Count("cache_failure")
		}
		// A stale or damaged cache entry must never select an unrelated
		// private object. Only the current profile can authorize this ID.
		if obj != "" && avatarID(v.UserId, obj) != v.AvatarId {
			p.Count("cache_invalid")
			obj = ""
		}
	}
	if obj == "" {
		lookup := s.origins.DoChan(key, func() (any, error) {
			// One disconnected waiter should not cancel the shared query.
			query, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			defer stop()
			p.Count("cache_origin")
			var avatar Avatar
			if err := s.DB.WithContext(query).Select("object_key").Where(p.Fields{"uid": v.UserId, "avatar_id": v.AvatarId}).Take(&avatar).Error; err != nil {
				return nil, err
			}
			object := avatar.ObjectKey
			if s.Cache != nil && avatarID(v.UserId, object) == v.AvatarId {
				short, cancel := context.WithTimeout(query, 40*time.Millisecond)
				defer cancel()
				if s.Cache.Set(short, key, object, time.Minute*10).Err() != nil {
					p.Count("cache_failure")
				}
			}
			return object, nil
		})
		select {
		case result := <-lookup:
			if result.Err != nil {
				return nil, result.Err
			}
			obj = result.Val.(string)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	} else {
		p.Count("cache_hit")
	}
	data, err := s.Objects.Get(ctx, obj)
	if err != nil {
		return nil, err
	}
	return &commonpb.Avatar{Data: data, ContentType: "image/jpeg"}, nil
}
