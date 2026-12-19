package conversation

import (
	"context"

	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	conversationpb "qingbook/internal/services/conversation/proto"
)

// BatchViewerHidden is for Message's internal receipt checks only. A target
// is private to its viewer, including when a user has multiple reports in a
// single batch. Keep the exact (uid, mid) pairs in the SQL and the response.
func (s *Service) BatchViewerHidden(ctx context.Context, r *conversationpb.ViewerTargets) (*conversationpb.ViewerMask, error) {
	if !p.ValidID(r.GetConversationId()) || len(r.Viewers) == 0 || len(r.Viewers) > 128 {
		return nil, p.Invalid
	}
	type target struct{ uid, mid string }
	indexes := map[target][]int{}
	var filters []clause.Expression
	total := 0
	for i, v := range r.Viewers {
		if !p.ValidID(v.GetUserId()) || len(v.MessageIds) == 0 || len(v.MessageIds) > 100 {
			return nil, p.Invalid
		}
		total += len(v.MessageIds)
		if total > 1024 {
			return nil, p.Invalid
		}
		for _, mid := range v.MessageIds {
			if !p.ValidID(mid) {
				return nil, p.Invalid
			}
			k := target{v.UserId, mid}
			indexes[k] = append(indexes[k], i)
		}
		filters = append(filters, clause.And(p.Eq("uid", v.UserId), p.Eq("mid", v.MessageIds)))
	}
	var rows []HiddenMessage
	err := s.DB.WithContext(ctx).Select("uid", "mid").Where(p.Eq("cid", r.ConversationId)).Where(clause.Or(filters...)).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	out := &conversationpb.ViewerMask{Hidden: make([]bool, len(r.Viewers))}
	for _, row := range rows {
		for _, i := range indexes[target{row.UID, row.MID}] {
			out.Hidden[i] = true
		}
	}
	return out, nil
}
