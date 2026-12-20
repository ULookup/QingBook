package space

import (
	"context"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	"qingbook/internal/rpc/account"
	commonpb "qingbook/internal/rpc/proto"
	authpb "qingbook/internal/services/auth/proto"
	pb "qingbook/internal/services/space/proto"
)

// A block permanently invalidates the edge, even if an unblock races the projection.
type FollowEdge struct {
	Follower            string `gorm:"type:varchar(80);primaryKey"`
	Author              string `gorm:"type:varchar(80);primaryKey;index:ix_follow_author"`
	State               string `gorm:"type:varchar(16)"`
	Version, Generation int64
}

type FollowHead struct {
	Owner    string `gorm:"type:varchar(80);primaryKey"`
	Revision int64
}

func (s *Service) SetAuthorFollow(ctx context.Context, r *pb.FollowWrite) (*pb.Follow, error) {
	desired := "unfollowed"
	if r.Enabled {
		desired = "following"
	}
	return s.changeFollow(ctx, p.UID(ctx), r.AuthorId, r.OperationId, r.ExpectedVersion, desired, r)
}

func (s *Service) ManageFollower(ctx context.Context, r *pb.FollowerAction) (*pb.Follow, error) {
	if r.Action != "remove" && r.Action != "allow" {
		return nil, p.Invalid
	}
	return s.changeFollow(ctx, r.FollowerId, p.UID(ctx), r.OperationId, r.ExpectedVersion, r.Action, r)
}

func (s *Service) changeFollow(ctx context.Context, follower, author, op string, version int64, action string, req proto.Message) (*pb.Follow, error) {
	if !p.ValidID(follower) || !p.ValidID(author) || follower == author {
		return nil, p.Invalid
	}
	peer := author
	if p.UID(ctx) == author {
		peer = follower
	}
	rel, err := s.Friend.BatchRelations(ctx, &commonpb.IDs{UserIds: []string{peer}})
	if err != nil {
		return nil, err
	}
	if action == "following" {
		if len(rel.Restricted) > 0 {
			return nil, p.Restricted
		}
		if err := account.Contactable(ctx, s.Auth, peer); err != nil {
			return nil, err
		}
	}
	key := p.Fields{"author": author, "follower": follower}
	var row FollowEdge
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		if err := p.InsertOnce(tx, &FollowHead{Owner: follower}); err != nil {
			return err
		}
		var head FollowHead
		if err := p.Lock(tx).Where(p.Fields{"owner": follower}).Take(&head).Error; err != nil {
			return err
		}
		if err := p.Lock(tx).Where(key).Limit(1).Find(&row).Error; err != nil {
			return err
		}
		return s.DB.Command(ctx, tx, "follow", op, req, &commonpb.Empty{}, func() error {
			if row.Version != version {
				return p.Conflict
			}
			active := row.State == "following" && row.Generation == rel.BlockGenerations[peer]
			switch action {
			case "following":
				if row.State == "removed" {
					return p.Restricted
				}
				if active {
					return nil
				}
				var count int64
				if err := tx.Model(&FollowEdge{}).Where(p.Fields{"follower": follower, "state": "following"}).Count(&count).Error; err != nil {
					return err
				}
				if count >= 1000 && row.State != "following" {
					return p.Limited
				}
			case "remove":
				if !active {
					return p.Missing
				}
				action = "removed"
			case "allow":
				if row.State != "removed" {
					return p.Missing
				}
				action = "unfollowed"
			case "unfollowed":
				if row.State != "following" {
					return nil
				}
			}
			row = FollowEdge{Follower: follower, Author: author, Version: row.Version + 1, State: action, Generation: rel.BlockGenerations[peer]}
			if err := tx.Save(&row).Error; err != nil {
				return err
			}
			if err := tx.Model(&head).Update("revision", head.Revision+1).Error; err != nil {
				return err
			}
			return p.Emit(ctx, tx, p.Event{Kind: "follow.changed", Key: follower, Users: []string{author, follower}, Version: head.Revision + 1})
		})
	})
	if err != nil {
		return nil, err
	}
	return followResult(peer, row, rel.BlockGenerations[peer], peer == author), nil
}

func followResult(peer string, row FollowEdge, gen int64, reader bool) *pb.Follow {
	state := row.State
	if state == "" || state == "following" && row.Generation != gen {
		state = "none"
	}
	if reader && state == "removed" {
		state = "unavailable"
	}
	return &pb.Follow{UserId: peer, State: state, Version: row.Version}
}

func (s *Service) GetAuthorFollow(ctx context.Context, r *commonpb.UserID) (*pb.Follow, error) {
	if r.UserId == p.UID(ctx) || !p.ValidID(r.UserId) {
		return nil, p.Invalid
	}
	rel, err := s.Friend.BatchRelations(ctx, &commonpb.IDs{UserIds: []string{r.UserId}})
	if err != nil {
		return nil, err
	}
	if len(rel.Restricted) > 0 {
		return nil, p.Restricted
	}
	var row FollowEdge
	if err = s.DB.WithContext(ctx).Where(p.Fields{"follower": p.UID(ctx), "author": r.UserId}).Limit(1).Find(&row).Error; err != nil {
		return nil, err
	}
	return followResult(r.UserId, row, rel.BlockGenerations[r.UserId], true), nil
}

func (s *Service) ListFollows(ctx context.Context, r *pb.FollowQuery) (*pb.Follows, error) {
	if r.Limit < 0 || r.Cursor != "" && !p.ValidID(r.Cursor) {
		return nil, p.Invalid
	}
	owner, other, state := "follower", "author", "following"
	switch r.Direction {
	case "following", "":
	case "followers", "removed":
		owner, other = "author", "follower"
		if r.Direction == "removed" {
			state = "removed"
		}
	default:
		return nil, p.Invalid
	}
	var rows []FollowEdge
	limit := p.Limit(r.Limit)
	err := s.DB.WithContext(ctx).Where(p.Fields{owner: p.UID(ctx), "state": state}).Where(p.Gt(other, r.Cursor)).Order(p.Asc(other)).Limit(limit + 1).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	out := new(pb.Follows)
	if len(rows) == 0 {
		return out, nil
	}
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		peer := row.Author
		if other == "follower" {
			peer = row.Follower
		}
		ids = append(ids, peer)
	}
	if len(rows) > limit {
		out.Next = ids[limit-1]
		rows = rows[:limit]
	}
	rel, err := s.Friend.BatchRelations(ctx, &commonpb.IDs{UserIds: ids})
	if err != nil {
		return nil, err
	}
	users, err := s.Auth.ExistingUsers(ctx, &authpb.UserLookup{UserIds: ids})
	if err != nil {
		return nil, err
	}
	for i, row := range rows {
		peer := ids[i]
		if !slices.Contains(users.UserIds, peer) || slices.Contains(rel.Restricted, peer) {
			continue
		}
		item := followResult(peer, row, rel.BlockGenerations[peer], other == "author")
		if item.State == state {
			out.Items = append(out.Items, item)
		}
	}
	return out, nil
}

func (s *Service) followingFeed(ctx context.Context, r *pb.FeedQuery) (*pb.Posts, error) {
	uid := p.UID(ctx)
	if r.AuthorId != "" || r.Limit < 0 {
		return nil, p.Invalid
	}
	var head FollowHead
	var rows []FollowEdge
	if err := s.DB.Snapshot(ctx, func(tx *gorm.DB) error {
		if e := tx.Where(p.Fields{"owner": uid}).Limit(1).Find(&head).Error; e != nil {
			return e
		}
		return tx.Where(p.Fields{"follower": uid, "state": "following"}).Order(p.Asc("author")).Limit(1000).Find(&rows).Error
	}); err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.Author)
	}
	if len(ids) > 0 {
		rel, err := s.Friend.BatchRelations(ctx, &commonpb.IDs{UserIds: ids})
		if err != nil {
			return nil, err
		}
		ids = ids[:0]
		for _, row := range rows {
			if row.Generation == rel.BlockGenerations[row.Author] && !slices.Contains(rel.Restricted, row.Author) {
				ids = append(ids, row.Author)
			}
		}
	}
	scope := p.Hash([]byte(uid+"|"+strconv.FormatInt(head.Revision, 10)+"|"+strings.Join(ids, "|"))) + "."
	cursor := strings.TrimPrefix(r.Cursor, scope)
	if r.Cursor != "" && (cursor == r.Cursor || cursor == "") {
		return nil, p.Invalid
	}
	at, id, err := p.ParseCursor(cursor)
	if err != nil {
		return nil, err
	}
	out := new(pb.Posts)
	if len(ids) == 0 {
		return out, nil
	}
	limit := p.Limit(r.Limit)
	for range 8 {
		page, e := s.candidates(ctx, r, key{at, id}, 101, ids)
		if e != nil {
			return nil, e
		}
		var posts []string
		for _, k := range page[:min(100, len(page))] {
			posts = append(posts, k.ID)
		}
		visible, _, e := s.visible(ctx, posts)
		if e != nil {
			return nil, e
		}
		for i, mid := range posts {
			at, id = page[i].At, mid
			if x := visible[mid]; x != nil && x.Visibility == "public" && x.RepostId == "" {
				out.Posts = append(out.Posts, x.Post)
			}
			if len(out.Posts) == limit {
				if i+1 < len(page) {
					out.Next = scope + p.Cursor(at, id)
				}
				return out, nil
			}
		}
		if len(page) <= 100 {
			return out, nil
		}
	}
	out.Next = scope + p.Cursor(at, id)
	return out, nil
}
