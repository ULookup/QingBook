package space

import (
	"context"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	searchpb "qingbook/internal/services/search/proto"
	spacepb "qingbook/internal/services/space/proto"
)

const postBatch = 100

type postHit struct {
	key
	version int64
}

type postPage struct {
	hits []postHit
	last key
	more bool
}

func postRange(q *gorm.DB, r *spacepb.PostSearch, pos key) *gorm.DB {
	if r.FromTime > 0 {
		q = q.Where(p.Gte("created_at", r.FromTime))
	}
	if r.ToTime > 0 {
		q = q.Where(p.Lte("created_at", r.ToTime))
	}
	if pos.At != 0 {
		q = q.Where(p.Before("created_at", pos.At, "post_id", pos.ID))
	}
	return q.Order(p.Desc("created_at")).Order(p.Desc("post_id")).Limit(postBatch + 1)
}

// Bound work for sparse terms. Scan in the existing time index order, and
// preserve literal Unicode substring semantics even for '%' and '_'.
func (s *Service) scanPosts(ctx context.Context, r *spacepb.PostSearch, pos key) (postPage, error) {
	var rows []Post
	q := s.DB.WithContext(ctx).Select("post_id", "created_at", "version", "body_text").
		Where(p.Fields{"visibility": "public", "deleted": false, "parent_id": ""})
	err := postRange(q, r, pos).Find(&rows).Error
	if err != nil {
		return postPage{}, err
	}
	page := postPage{more: len(rows) > postBatch}
	for _, row := range rows[:min(postBatch, len(rows))] {
		page.last = key{row.CreatedAt, row.PostID}
		if strings.Contains(row.BodyText, r.Query) {
			page.hits = append(page.hits, postHit{page.last, row.Version})
		}
	}
	return page, nil
}

func older(a, b key) bool {
	return a.At < b.At || a.At == b.At && a.ID < b.ID
}

func (s *Service) pendingPosts(ctx context.Context, r *spacepb.PostSearch, pos key) ([]PostProjection, error) {
	// Read pending first. An acknowledgement arriving between these two reads
	// can produce a duplicate but cannot open a gap. One extra pending row
	// is enough to detect a continuation, even if all ES hits overlap.
	var pending []PostProjection
	q := s.DB.WithContext(ctx).Where(p.Fields{"pending": true}).Where(p.Gt("public_since", 0))
	err := postRange(q, r, pos).Find(&pending).Error
	return pending, err
}

func (s *Service) indexedPosts(ctx context.Context, r *spacepb.PostSearch, pos key, pending []PostProjection) (postPage, error) {
	res, err := s.Search.FindPosts(ctx, &searchpb.Query{
		Query: r.Query, FromTime: r.FromTime, ToTime: r.ToTime, BeforeTime: pos.At, BeforeId: pos.ID, Limit: postBatch,
	})
	if err != nil {
		return postPage{}, err
	}
	if res == nil || len(res.Hits) > postBatch || res.HasMore && len(res.Hits) != postBatch {
		return postPage{}, p.Unavailable
	}
	byID := make(map[string]postHit, len(res.Hits)+len(pending))
	for _, hit := range res.Hits {
		if hit == nil || !p.ValidID(hit.Id) || hit.Version < 1 || hit.CreatedAt < 1 || hit.CreatedAt < r.FromTime ||
			r.ToTime > 0 && hit.CreatedAt > r.ToTime {
			return postPage{}, p.Unavailable
		}
		k := key{hit.CreatedAt, hit.Id}
		if _, dup := byID[hit.Id]; dup || pos.At != 0 && !older(k, pos) {
			return postPage{}, p.Unavailable
		}
		byID[hit.Id] = postHit{k, hit.Version}
		pos = k
	}
	for _, h := range pending {
		byID[h.PostID] = postHit{key{h.CreatedAt, h.PostID}, h.Version}
	}
	page := postPage{more: res.HasMore || len(byID) > postBatch}
	for _, hit := range byID {
		page.hits = append(page.hits, hit)
	}
	slices.SortFunc(page.hits, func(a, b postHit) int {
		if older(a.key, b.key) {
			return 1
		}
		if older(b.key, a.key) {
			return -1
		}
		return 0
	})
	page.hits = page.hits[:min(postBatch, len(page.hits))]
	if len(page.hits) > 0 {
		page.last = page.hits[len(page.hits)-1].key
	}
	return page, nil
}

func (s *Service) SearchPosts(ctx context.Context, r *spacepb.PostSearch) (*spacepb.Posts, error) {
	at, id, err := p.ParseCursor(r.Cursor)
	if err != nil || !p.ValidText(r.Query, 128) || r.Limit < 0 || r.FromTime < 0 || r.ToTime < 0 || r.ToTime > 0 && r.FromTime > r.ToTime {
		return nil, p.Invalid
	}
	limit, out := p.Limit(r.Limit), new(spacepb.Posts)
	budget := 350 * time.Millisecond
	if d, ok := ctx.Deadline(); ok {
		budget = min(budget, time.Until(d)/3)
	}
	useIndex := s.Search != nil
	pos := key{at, id}
	for pass := 0; pass < 8; pass++ {
		var page postPage
		if useIndex {
			pending, e := s.pendingPosts(ctx, r, pos)
			if e != nil {
				return nil, e
			}
			// Only charge Search RPCs against the index budget, not time
			// spent rechecking visibility or fetching pending updates.
			start := time.Now()
			indexCtx, cancel := context.WithTimeout(ctx, budget)
			page, err = s.indexedPosts(indexCtx, r, pos, pending)
			cancel()
			budget -= time.Since(start)
			if err != nil {
				if !p.RPCUnavailable(ctx, err) {
					return nil, err
				}
				p.Count("search_posts_fallback")
				useIndex = false
			} else {
				p.Count("search_posts_indexed")
			}
		}
		if !useIndex {
			page, err = s.scanPosts(ctx, r, pos)
			if err != nil {
				return nil, err
			}
		}
		ids := make([]string, len(page.hits))
		for i, h := range page.hits {
			ids[i] = h.ID
		}
		all, _, err := s.visible(ctx, ids)
		if err != nil {
			return nil, err
		}
		for i, h := range page.hits {
			x := all[h.ID]
			if x == nil || x.Visibility != "public" || x.RepostId != "" || x.Version != h.version ||
				x.CreatedAt != h.At || !strings.Contains(x.Text, r.Query) {
				continue
			}
			out.Posts = append(out.Posts, x.Post)
			if len(out.Posts) == limit {
				if i+1 < len(page.hits) || page.more {
					out.Next = p.Cursor(h.At, h.ID)
				}
				return out, nil
			}
		}
		if !page.more {
			return out, nil
		}
		pos = page.last
		if useIndex && budget <= 0 {
			break
		}
	}
	out.Next = p.Cursor(pos.At, pos.ID)
	return out, nil
}
