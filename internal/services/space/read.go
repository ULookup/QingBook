// Package space owns posts, conversations under posts, the notification inbox
// and scoped abuse reviews. No feed or favorite grants access by itself.
package space

import (
	"context"
	"strings"

	"gorm.io/gen/field"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	"qingbook/internal/platform/media"
	commonpb "qingbook/internal/rpc/proto"
	authpb "qingbook/internal/services/auth/proto"
	calendarpb "qingbook/internal/services/calendar/proto"
	conversationpb "qingbook/internal/services/conversation/proto"
	friendpb "qingbook/internal/services/friend/proto"
	grouppb "qingbook/internal/services/group/proto"
	recommendationpb "qingbook/internal/services/recommendation/proto"
	searchpb "qingbook/internal/services/search/proto"
	spacepb "qingbook/internal/services/space/proto"
)

type Service struct {
	spacepb.UnimplementedSpaceServer
	Group          grouppb.GroupClient
	Conversation   conversationpb.ConversationClient
	DB             *p.DB
	Auth           authpb.AuthClient
	Friend         friendpb.FriendClient
	Calendar       calendarpb.CalendarClient
	Objects        media.Objects
	Recommendation recommendationpb.RecommendationClient
	Search         searchpb.SearchClient
	IndexToken     string
}

const maxDepth = 8

type record struct {
	*spacepb.Post
	image   string
	deleted bool
}

type relations struct{ friends, restricted map[string]bool }

func (s *Service) relations(ctx context.Context, ids []string) (relations, error) {
	out := relations{map[string]bool{}, map[string]bool{}}
	if len(ids) == 0 {
		return out, nil
	}
	r, err := s.Friend.BatchRelations(ctx, &commonpb.IDs{UserIds: ids})
	if err != nil {
		return out, err
	}
	for _, id := range r.Friends {
		out.friends[id] = true
	}
	for _, id := range r.Restricted {
		out.restricted[id] = true
	}
	return out, nil
}

func splitIDs(value string) []string {
	if value == "" {
		return nil
	}
	return strings.Split(value, ",")
}

type chain map[string]*record

func (s *Service) loadLevel(ctx context.Context, all chain, ids []string) ([]string, error) {
	var rows []Post
	q := s.DB.WithContext(ctx)
	err := q.Joins("Viewer", q.Where(p.Fields{"uid": p.UID(ctx)})).Where(p.Eq(p.Col("posts", "post_id"), ids)).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	var next []string
	for _, row := range rows {
		x := &record{image: row.ImageKey, deleted: row.Deleted, Post: &spacepb.Post{
			// Only the recruitment publisher can allocate these IDs. No extra
			// joins on the general feed and no contact or group identifiers.
			Recruitment: row.Visibility == "public" && row.Version == 1 && strings.HasPrefix(row.PostID, "post-recruit-"),
			PostId:      row.PostID, AuthorId: row.Author, Text: row.BodyText, Visibility: row.Visibility, RepostId: row.ParentID,
			MentionIds: splitIDs(row.Mentions), HasImage: row.ImageKey != "", CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt,
			Version: row.Version, LikeCount: row.LikeCount, CommentCount: row.CommentCount,
		}}
		if row.Viewer != nil {
			x.Liked, x.Favorited = row.Viewer.Liked, row.Viewer.SavedAt != 0
		}
		all[x.PostId] = x
		if x.RepostId != "" && all[x.RepostId] == nil {
			next = append(next, x.RepostId)
		}
	}
	return next, nil
}

// Resolve all ancestors in batches. The root's text and image availability
// are attached only after every intermediate author's current ACL passes.
func (s *Service) visible(ctx context.Context, ids []string) (chain, relations, error) {
	all := chain{}
	todo := ids
	for depth := 0; len(todo) > 0 && depth <= maxDepth; depth++ {
		var err error
		if todo, err = s.loadLevel(ctx, all, todo); err != nil {
			return nil, relations{}, err
		}
	}
	authors := make([]string, 0, len(all))
	for _, x := range all {
		authors = append(authors, x.AuthorId)
	}
	rel, err := s.relations(ctx, authors)
	if err != nil {
		return nil, rel, err
	}
	active := map[string]bool{}
	if len(authors) > 0 {
		accounts, err := s.Auth.ExistingUsers(ctx, &authpb.UserLookup{UserIds: authors})
		if err != nil {
			return nil, rel, err
		}
		for _, uid := range accounts.UserIds {
			active[uid] = true
		}
	}
	for id, x := range all {
		if x.deleted || !active[x.AuthorId] || rel.restricted[x.AuthorId] ||
			x.AuthorId != p.UID(ctx) && x.Visibility != "public" && !(x.Visibility == "friends" && rel.friends[x.AuthorId]) {
			delete(all, id)
		}
	}
	for id, x := range all {
		cur := x
		for n := 0; cur.RepostId != ""; n++ {
			cur = all[cur.RepostId]
			if cur == nil || n >= maxDepth {
				delete(all, id)
				break
			}
			if cur.RepostId == "" {
				x.Original = cur.Post
			}
		}
	}
	return all, rel, nil
}

func (s *Service) resolve(ctx context.Context, id string) (*record, chain, error) {
	if !p.ValidID(id) {
		return nil, nil, p.Invalid
	}
	all, _, err := s.visible(ctx, []string{id})
	if err != nil {
		return nil, nil, err
	}
	if all[id] == nil {
		return nil, nil, p.Missing
	}
	return all[id], all, nil
}

// Recheck mutable post versions under the writer lock. No cross-service
// call runs inside a transaction.
func lockChain(tx *gorm.DB, all chain) error {
	if len(all) == 0 {
		return nil
	}
	ids := make([]string, 0, len(all))
	for id := range all {
		ids = append(ids, id)
	}
	var rows []Post
	err := p.Lock(tx).Select("post_id", "version").Where(p.Fields{"deleted": false, "post_id": ids}).
		Order(p.Asc("post_id")).Find(&rows).Error
	if err != nil {
		return err
	}
	for _, row := range rows {
		if all[row.PostID].Version != row.Version {
			return p.Conflict
		}
	}
	if len(rows) != len(ids) {
		return p.Missing
	}
	return nil
}

func (s *Service) GetPost(ctx context.Context, r *spacepb.PostID) (*spacepb.Post, error) {
	x, _, err := s.resolve(ctx, r.PostId)
	if err != nil {
		return nil, err
	}
	return x.Post, nil
}

func (s *Service) GetPostImage(ctx context.Context, r *spacepb.PostID) (*commonpb.Avatar, error) {
	x, _, err := s.resolve(ctx, r.PostId)
	if err != nil {
		return nil, err
	}
	if x.image == "" {
		return nil, p.Missing
	}
	data, err := s.Objects.Get(ctx, x.image)
	if err != nil {
		return nil, err
	}
	latest, _, err := s.resolve(ctx, r.PostId)
	if err != nil {
		return nil, err
	}
	if latest.image != x.image {
		return nil, p.Missing
	}
	return &commonpb.Avatar{Data: data, ContentType: "image/jpeg"}, nil
}

type key struct {
	At int64
	ID string
}

func (s *Service) candidates(ctx context.Context, r *spacepb.FeedQuery, pos key, limit int, friends []string) ([]key, error) {
	db := s.DB.WithContext(ctx)
	t := "created_at"
	q := db.Model(&Post{}).Where(p.Fields{"deleted": false})
	switch r.Feed {
	case "public", "":
		q = q.Where(p.Fields{"visibility": "public"})
	case "following":
		q = q.Where(p.Fields{"author": friends, "visibility": "public", "parent_id": ""})
	case "friends":
		q = q.Where(clause.Or(p.Ne("visibility", "private"), p.Eq("author", p.UID(ctx))))
		if len(friends) <= 2000 {
			q = q.Where(p.Fields{"author": friends})
		}
	case "author":
		if !p.ValidID(r.AuthorId) {
			return nil, p.Invalid
		}
		q = q.Where(p.Fields{"author": r.AuthorId})
	case "favorites":
		t = "saved_at"
		q = db.Model(&Interaction{}).Where(p.Gt(t, 0)).Where(p.Fields{"uid": p.UID(ctx)})
	default:
		return nil, p.Invalid
	}
	if pos.At > 0 {
		q = q.Where(p.Before(t, pos.At, "post_id", pos.ID))
	}
	var result []key
	err := q.Clauses(p.Project(field.NewInt64("", t).As("at"), field.NewString("", "post_id").As("id"))).
		Order(p.Desc(t)).Order(p.Desc("post_id")).Limit(limit).Find(&result).Error
	return result, err
}

func (s *Service) ListPosts(ctx context.Context, r *spacepb.FeedQuery) (*spacepb.Posts, error) {
	if r.Feed == "following" {
		return s.followingFeed(ctx, r)
	}
	if r.Feed == "recommended" {
		return s.recommended(ctx, r)
	}
	at, id, err := p.ParseCursor(r.Cursor)
	if err != nil || r.Limit < 0 || r.Feed != "author" && r.AuthorId != "" {
		return nil, p.Invalid
	}
	var friends []string
	if r.Feed == "friends" {
		active, err := s.Friend.ListFriendIDs(ctx, &commonpb.Empty{})
		if err != nil {
			return nil, err
		}
		friends = append(active.UserIds, p.UID(ctx))
	}
	pos := key{at, id}
	limit, out := p.Limit(r.Limit), new(spacepb.Posts)
	// Bound scan work even for sparse friend feeds. A nonempty next cursor
	// always advances past scanned rows and never discards a visible result.
	for pass := 0; pass < 8; pass++ {
		page, err := s.candidates(ctx, r, pos, 101, friends)
		if err != nil {
			return nil, err
		}
		ids := make([]string, 0, 100)
		for _, k := range page[:min(len(page), 100)] {
			ids = append(ids, k.ID)
		}
		all, rel, err := s.visible(ctx, ids)
		if err != nil {
			return nil, err
		}
		for i, id := range ids {
			pos = page[i]
			x := all[id]
			if r.Feed == "favorites" && x == nil {
				out.Posts = append(out.Posts, &spacepb.Post{PostId: id, Unavailable: true, Favorited: true})
			} else if x != nil && (r.Feed != "friends" || rel.friends[x.AuthorId] || x.AuthorId == p.UID(ctx)) &&
				((r.Feed != "public" && r.Feed != "") || x.Visibility == "public") {
				out.Posts = append(out.Posts, x.Post)
			}
			if len(out.Posts) == limit {
				if i+1 < len(page) {
					out.Next = p.Cursor(pos.At, pos.ID)
				}
				return out, nil
			}
		}
		if len(page) <= 100 {
			return out, nil
		}
	}
	out.Next = p.Cursor(pos.At, pos.ID)
	return out, nil
}
