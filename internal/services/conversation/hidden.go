package conversation

import (
	"context"
	"slices"

	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	storepb "qingbook/internal/services/message-store/proto"
)

const hiddenWindow = 32_768

// Read one page across all missing summaries. Both cid and seq descend so
// the index can be scanned backwards. The extra row identifies the first
// untouched conversation, or the next older hidden position within one.
// The returned suffix of active is ready to summarize.
func (s *Service) loadHidden(ctx context.Context, active []*description) (int, error) {
	var clauses []clause.Expression
	index := make(map[string]int, len(active))
	for i, d := range active {
		d.query.HiddenSeq, d.olderHidden = nil, 0
		if d.hiddenVersion > 0 {
			cid := d.scope.ConversationId
			index[cid] = i
			clauses = append(clauses, clause.And(p.Eq("cid", cid), p.Lte("revision", d.hiddenVersion)))
		}
	}
	if len(clauses) == 0 {
		return 0, nil
	}
	rows, err := s.DB.WithContext(ctx).Model(&HiddenMessage{}).Select("cid", "seq").
		Where(p.Eq("uid", p.UID(ctx))).Where(clause.Or(clauses...)).
		Order(p.Desc("cid")).Order(p.Desc("seq")).Limit(hiddenWindow + 1).Rows()
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	from := 0
	for n := 0; rows.Next(); n++ {
		var cid string
		var seq int64
		if err := rows.Scan(&cid, &seq); err != nil {
			return 0, err
		}
		i, ok := index[cid]
		if !ok || seq < 1 {
			return 0, p.Unavailable
		}
		d := active[i]
		if n == hiddenWindow {
			from = i
			if len(d.query.HiddenSeq) == 0 {
				from++ // Entirely on the next page.
			} else {
				d.olderHidden = seq
			}
			break
		}
		d.query.HiddenSeq = append(d.query.HiddenSeq, seq)
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if from >= len(active) {
		return 0, p.Unavailable
	}
	for _, d := range active[from:] {
		if d.hiddenVersion > 0 && len(d.query.HiddenSeq) == 0 {
			return 0, p.Unavailable
		}
		slices.Reverse(d.query.HiddenSeq)
	}
	return from, nil
}

// A read-range prefix may end well before the newest hidden window. Seek
// directly to its upper bound, using the same append-only revision snapshot.
func (s *Service) olderHidden(ctx context.Context, d *description, end int64, expected bool) ([]int64, int64, error) {
	var positions []int64
	err := s.DB.WithContext(ctx).Model(&HiddenMessage{}).
		Where(p.Fields{"uid": p.UID(ctx), "cid": d.scope.ConversationId}).
		Where(p.Lte("revision", d.hiddenVersion)).Where(p.Lte("seq", end)).
		Order(p.Desc("seq")).Limit(hiddenWindow+1).Pluck("seq", &positions).Error
	if err != nil {
		return nil, 0, err
	}
	if expected && (len(positions) == 0 || positions[0] != end) {
		return nil, 0, p.Unavailable
	}
	var lower int64
	if len(positions) > hiddenWindow {
		lower, positions = positions[hiddenWindow], positions[:hiddenWindow]
		if lower < 1 || lower >= end {
			return nil, 0, p.Unavailable
		}
	}
	slices.Reverse(positions)
	return positions, lower, nil
}

// Seek newest first. Older windows only count unread rows after the first
// visible preview has been located. Release the SQL connection before RPC.
func (s *Service) summaryWindows(ctx context.Context, req *storepb.SummaryQueries, d *description) (*storepb.Summaries, error) {
	if d.olderHidden == 0 {
		return s.Store.BatchSummarize(ctx, req)
	}
	q := req.Queries[0]
	end, lower, positions := q.ThroughSeq, d.olderHidden, q.HiddenSeq
	aggregate := new(storepb.Summary)
	for end > 0 {
		countOnly := q.CountOnly || aggregate.Last != nil
		if countOnly && q.AfterSeq >= end {
			break
		}
		if lower >= end {
			var err error
			positions, lower, err = s.olderHidden(ctx, d, end, lower == end)
			if err != nil {
				return nil, err
			}
		}
		window := &storepb.SummaryQuery{
			ConversationId: q.ConversationId, AfterSeq: max(lower, q.AfterSeq), ThroughSeq: end,
			HiddenSeq: positions, Viewed: q.Viewed, PreviewAfterSeq: lower, CountOnly: countOnly, RecentSince: q.RecentSince,
		}
		page, err := s.Store.BatchSummarize(ctx, &storepb.SummaryQueries{Queries: []*storepb.SummaryQuery{window}})
		if err != nil {
			return nil, err
		}
		if len(page.GetSummaries()) != 1 || page.Summaries[0] == nil {
			return nil, p.Unavailable
		}
		item := page.Summaries[0]
		aggregate.Unread += item.Unread
		aggregate.RecentIds = newestIDs(aggregate.RecentIds, item.RecentIds)
		if item.Last != nil && aggregate.Last == nil {
			aggregate.Last, aggregate.PreviewRetryable = item.Last, item.PreviewRetryable
		}
		end = lower
	}
	return &storepb.Summaries{Summaries: []*storepb.Summary{aggregate}}, nil
}
