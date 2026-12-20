package recommendation

import (
	"context"
	"errors"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	recommendationpb "qingbook/internal/services/recommendation/proto"
)

const (
	poolSize        = 400
	snapshotTTL     = 15 * time.Minute
	cursorPrefix    = "rec."
	strategyVersion = "space-v1"
)

func (s *Service) firstPage(ctx context.Context, limit int, policy *recommendationpb.CandidateQuery) (*recommendationpb.Candidates, string, error) {
	uid, db := p.UID(ctx), s.DB.WithContext(ctx)
	var pool []Feature
	err := db.Where(p.Fields{"active": true}).Where(p.Ne("author", uid)).
		Order(p.Desc("created_at")).Order(p.Desc("post_id")).Limit(poolSize).Find(&pool).Error
	if err != nil {
		return nil, "", err
	}
	// Keep the tracing ID independent of the private snapshot lookup key.
	all := &recommendationpb.Candidates{RequestId: p.ID("rec"), StrategyVersion: strategyVersion, PolicyVersion: policy.PolicyVersion}
	if len(pool) == 0 {
		all.ColdStart = true
		return all, "", nil
	}
	ids := make([]string, 0, len(pool))
	for _, post := range pool {
		ids = append(ids, post.PostID)
	}
	var prefs []Preference
	if err := db.Where(p.Fields{"uid": p.RankingActor(uid, policy.Generation), "post_id": ids}).Find(&prefs).Error; err != nil {
		return nil, "", err
	}
	if policy.Generation > 0 {
		var hidden []string
		if err := db.Model(&Preference{}).Where(p.Fields{"uid": uid, "post_id": ids, "hidden": true}).Pluck("post_id", &hidden).Error; err != nil {
			return nil, "", err
		}
		for _, id := range hidden {
			prefs = append(prefs, Preference{PostID: id, Hidden: true})
		}
	}
	now := p.Now()
	all.Candidates = rank(pool, prefs, now)
	if len(policy.ReducedAuthors) > 0 {
		authors := map[string]string{}
		for _, post := range pool {
			authors[post.PostID] = post.Author
		}
		reduced := map[string]bool{}
		for _, id := range policy.ReducedAuthors {
			reduced[id] = true
		}
		var tail []*recommendationpb.Candidate
		kept := all.Candidates[:0]
		for _, c := range all.Candidates {
			id := authors[c.PostId]
			if first, ok := reduced[id]; ok {
				if first {
					tail = append(tail, c)
					reduced[id] = false
				}
			} else {
				kept = append(kept, c)
			}
		}
		all.Candidates = append(kept, tail...)
	}
	if len(all.Candidates) <= limit {
		return all, "", nil
	}
	data, err := proto.Marshal(all)
	if err != nil {
		return nil, "", err
	}
	key := p.ID("rank")
	err = db.Create(&Snapshot{SnapshotID: key, UID: uid, ExpiresAt: now + snapshotTTL.Milliseconds(), Candidates: data}).Error
	return all, key, err
}

func (s *Service) resume(ctx context.Context, cursor string) (*recommendationpb.Candidates, string, int, error) {
	raw, ok := strings.CutPrefix(cursor, cursorPrefix)
	offset, key, err := p.ParseCursor(raw)
	if !ok || err != nil || offset < 1 || offset >= poolSize {
		return nil, "", 0, p.Invalid
	}
	var snapshot Snapshot
	err = s.DB.WithContext(ctx).Select("candidates").Where(p.Fields{"snapshot_id": key, "uid": p.UID(ctx)}).
		Where(p.Gt("expires_at", p.Now())).Take(&snapshot).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, "", 0, p.Invalid
	}
	if err != nil {
		return nil, "", 0, err
	}
	all := new(recommendationpb.Candidates)
	if err := proto.Unmarshal(snapshot.Candidates, all); err != nil {
		return nil, "", 0, p.Unavailable
	}
	if offset >= int64(len(all.Candidates)) {
		return nil, "", 0, p.Invalid
	}
	return all, key, int(offset), nil
}

func (s *Service) GetCandidates(ctx context.Context, r *recommendationpb.CandidateQuery) (*recommendationpb.Candidates, error) {
	if !p.ValidID(p.UID(ctx)) {
		return nil, p.Unauthorized
	}
	if r.Limit < 0 || r.Scene != "" && r.Scene != "space" {
		return nil, p.Invalid
	}
	limit := p.Limit(r.Limit)
	var all *recommendationpb.Candidates
	var start int
	var key string
	var err error
	if r.Cursor == "" {
		all, key, err = s.firstPage(ctx, limit, r)
	} else {
		all, key, start, err = s.resume(ctx, r.Cursor)
	}
	if err == nil && all.PolicyVersion != r.PolicyVersion {
		return nil, p.Invalid
	}
	if err != nil || key == "" {
		return all, err
	}
	end := min(start+limit, len(all.Candidates))
	rows := all.Candidates[start:end]
	for i, row := range rows {
		if next := start + i + 1; next < len(all.Candidates) {
			row.Cursor = cursorPrefix + p.Cursor(int64(next), key)
		}
	}
	all.Candidates, all.Next = rows, rows[len(rows)-1].Cursor
	return all, nil
}

func (s *Service) Cleanup(ctx context.Context) error {
	return s.DB.WithContext(ctx).Where(p.Lte("expires_at", p.Now())).Delete(&Snapshot{}).Error
}
