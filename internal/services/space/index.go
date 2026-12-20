package space

import (
	"context"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	searchpb "qingbook/internal/services/search/proto"
)

// ReadPostIndex is a private source API. Ineligible documents always travel
// as full replacements containing just the stable ID and deletion fence.
func (s *Service) ReadPostIndex(ctx context.Context, r *searchpb.IndexRead) (*searchpb.IndexBatch, error) {
	if err := p.RequireIndexReader(ctx, s.IndexToken); err != nil {
		return nil, err
	}
	if r == nil || r.ConversationId != "" || r.AfterSeq != 0 || r.ThroughSeq != 0 || r.Limit < 0 || r.Limit > 100 ||
		len(r.Ids) > 100 || r.Cursor != "" && (!p.ValidID(r.Cursor) || len(r.Ids) > 0) {
		return nil, p.Invalid
	}
	q := s.DB.WithContext(ctx).Select("post_id", "version", "deleted", "visibility", "parent_id", "body_text", "created_at")
	limit := p.Limit(r.Limit)
	if len(r.Ids) > 0 {
		for _, id := range r.Ids {
			if !p.ValidID(id) {
				return nil, p.Invalid
			}
		}
		q = q.Where(p.Fields{"post_id": r.Ids})
	} else {
		if r.Cursor != "" {
			q = q.Where(p.Gt("post_id", r.Cursor))
		}
		q = q.Limit(limit + 1)
	}
	var rows []Post
	if err := q.Order(p.Asc("post_id")).Find(&rows).Error; err != nil {
		return nil, err
	}
	out := new(searchpb.IndexBatch)
	if len(r.Ids) == 0 && len(rows) > limit {
		rows = rows[:limit]
		out.Next = rows[limit-1].PostID
	}
	for _, row := range rows {
		doc := &searchpb.Document{Id: row.PostID, Version: row.Version}
		if publicOriginal(&row) && row.BodyText != "" {
			doc.Active, doc.Text, doc.CreatedAt = true, row.BodyText, row.CreatedAt
		}
		out.Documents = append(out.Documents, doc)
	}
	return out, nil
}

// ConfirmPostIndex runs only after ES confirms search visibility. A response
// for an older version cannot clear a concurrently edited post's pending flag.
func (s *Service) ConfirmPostIndex(ctx context.Context, r *searchpb.IndexBatch) (*commonpb.Empty, error) {
	if err := p.RequireIndexReader(ctx, s.IndexToken); err != nil {
		return nil, err
	}
	if r == nil || r.Next != "" || r.ThroughSeq != 0 || len(r.Documents) == 0 || len(r.Documents) > 100 {
		return nil, p.Invalid
	}
	matches := make([]clause.Expression, 0, len(r.Documents))
	for _, d := range r.Documents {
		if d == nil || !p.ValidID(d.Id) || d.Version <= 0 || d.Text != "" || d.ConversationId != "" || d.Seq != 0 || d.CreatedAt != 0 || d.Active {
			return nil, p.Invalid
		}
		matches = append(matches, clause.And(p.Eq("post_id", d.Id), p.Eq("version", d.Version)))
	}
	return &commonpb.Empty{}, s.DB.Write(ctx, func(tx *gorm.DB) error {
		return tx.Model(&PostProjection{}).Where(p.Fields{"pending": true}).Where(clause.Or(matches...)).Update("pending", false).Error
	})
}
