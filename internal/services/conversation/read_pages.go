package conversation

import (
	"context"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	storepb "qingbook/internal/services/message-store/proto"
	receiptpb "qingbook/internal/services/receipt/proto"
)

// The normal path is one receipt page and one summary batch. Release each
// page before fetching the next. A new report during a multi-page read
// invalidates that conversation's partial totals. Restart once, then fail
// the request rather than mixing two versions or retrying indefinitely.
func (s *Service) summarize(ctx context.Context, active []*description) error {
	retried := false
	for len(active) > 0 {
		n := 0
		for n < len(active) && !active[n].pending {
			n++
		}
		if n == 0 {
			return p.Unavailable
		}
		if err := s.summarizePage(ctx, active[:n]); err != nil {
			if retried || p.Code(err) != "VERSION_CONFLICT" {
				return err
			}
			retried = true
		} else {
			for _, d := range active[:n] {
				d.query.Viewed = nil
			}
			active = active[n:]
		}
		if len(active) > 0 {
			if err := s.readStates(ctx, active, false); err != nil {
				return err
			}
		}
	}
	return nil
}

// The last conversation on a receipt page can itself span many RPCs. Count
// disjoint prefix windows without loading a preview. Keep the original cache
// key and only cache the combined count with the final, full-history preview.
func (s *Service) fetchSummaries(ctx context.Context, request *storepb.SummaryQueries, chunk []*description) (*storepb.Summaries, error) {
	var prefix int64
	index := -1
	for i, d := range chunk {
		if d.nextStart == 0 {
			continue
		}
		index = i
		tail, count, err := s.countPrefix(ctx, d)
		if err != nil {
			return nil, err
		}
		request.Queries[i], prefix = tail, count
	}
	if chunk[0].olderHidden > 0 {
		index = 0
	}
	out, err := s.summaryWindows(ctx, request, chunk[0])
	if err != nil || index < 0 {
		return out, err
	}
	if len(out.GetSummaries()) != len(chunk) || out.Summaries[index] == nil {
		return nil, p.Unavailable
	}
	if err := s.verifyPaged(ctx, chunk[index]); err != nil {
		return nil, err
	}
	out.Summaries[index].Unread += prefix
	out.Summaries[index].RecentIds = newestIDs(out.Summaries[index].RecentIds, chunk[index].prefixIDs)
	return out, nil
}

// Only a split conversation needs this final check. New appends are above
// the fixed upper bound. Mutations can change previously counted rows. Also
// recheck the viewer's grant and both private versions before publication.
func (s *Service) verifyPaged(ctx context.Context, d *description) error {
	cid := d.scope.ConversationId
	heads, err := s.Store.GetHeads(ctx, &storepb.Conversations{ConversationIds: []string{cid}})
	if err != nil {
		return err
	}
	if len(heads.GetHeads()) != 1 || heads.Heads[0].GetConversationId() != cid ||
		heads.Heads[0].Seq < d.query.ThroughSeq || len(heads.LastMutationSeq) != 1 || heads.LastMutationSeq[0] != d.mutation {
		return p.Unavailable
	}
	var latest HiddenMessage
	err = s.DB.WithContext(ctx).Select("revision").Where(p.Fields{"uid": p.UID(ctx), "cid": cid}).
		Order(p.Desc("revision")).Limit(1).Find(&latest).Error
	if err != nil {
		return err
	}
	if latest.Revision != d.hiddenVersion {
		return p.Unavailable
	}
	states, err := s.Receipt.BatchGetReadState(ctx, &receiptpb.ReadScopes{Scopes: []*commonpb.Scope{d.scope}, VersionsOnly: true})
	if err != nil {
		return err
	}
	if len(states.GetStates()) != 1 || states.States[0] == nil {
		return p.Unavailable
	}
	if states.States[0].Version != d.readVersion {
		return p.Conflict
	}
	return nil
}

func (s *Service) countPrefix(ctx context.Context, d *description) (*storepb.SummaryQuery, int64, error) {
	original := d.query
	d.prefixIDs = nil
	q := &storepb.SummaryQuery{ConversationId: original.ConversationId, HiddenSeq: original.HiddenSeq,
		AfterSeq: original.AfterSeq, Viewed: original.Viewed, CountOnly: true, RecentSince: original.RecentSince}
	var unread int64
	for next := d.nextStart; next != 0; {
		if len(q.Viewed) == 0 || d.readVersion < 1 || q.Viewed[len(q.Viewed)-1].GetStart() != next {
			return nil, 0, p.Unavailable
		}
		q.ThroughSeq = min(q.Viewed[len(q.Viewed)-1].End, original.ThroughSeq)
		if q.ThroughSeq > q.AfterSeq {
			part, err := s.summaryWindows(ctx, &storepb.SummaryQueries{Queries: []*storepb.SummaryQuery{q}}, d)
			if err != nil {
				return nil, 0, err
			}
			if len(part.GetSummaries()) != 1 || part.Summaries[0] == nil {
				return nil, 0, p.Unavailable
			}
			unread += part.Summaries[0].Unread
			d.prefixIDs = newestIDs(part.Summaries[0].RecentIds, d.prefixIDs)
			q.AfterSeq = q.ThroughSeq
		}
		if q.AfterSeq >= original.ThroughSeq {
			q.Viewed = nil
			break
		}
		page, err := s.Receipt.BatchGetReadState(ctx, &receiptpb.ReadScopes{
			Scopes: []*commonpb.Scope{d.scope}, AfterStartSeq: next, Version: d.readVersion,
		})
		if err != nil {
			return nil, 0, err
		}
		if len(page.GetStates()) != 1 || page.States[0].GetVersion() != d.readVersion {
			return nil, 0, p.Unavailable
		}
		state := page.States[0]
		if len(state.Ranges) == 0 || state.Ranges[0].GetStart() <= q.ThroughSeq {
			return nil, 0, p.Unavailable
		}
		if state.NextStartSeq == 0 && page.MoreFrom != "" ||
			state.NextStartSeq != 0 && (page.MoreFrom != q.ConversationId || state.NextStartSeq <= next) {
			return nil, 0, p.Unavailable
		}
		q.Viewed, next = state.Ranges, state.NextStartSeq
	}
	q.ThroughSeq, q.CountOnly = original.ThroughSeq, original.CountOnly
	return q, unread, nil
}
