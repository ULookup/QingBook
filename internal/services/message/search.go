package message

import (
	"context"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	p "qingbook/internal/platform"
	storepb "qingbook/internal/services/message-store/proto"
	messagepb "qingbook/internal/services/message/proto"
	searchpb "qingbook/internal/services/search/proto"
)

// searchHistory is called after the conversation grant. Freeze the upper
// bound before consulting the index and keep it even when reverting to the
// original SQL page. A cursor is always an exclusive original message seq.
func (s *Service) searchHistory(ctx context.Context, r *messagepb.Page) (*messagepb.Timeline, error) {
	if r.BeforeSeq < 0 || r.ThroughSeq < 0 {
		return nil, p.Invalid
	}
	heads, err := s.Store.GetHeads(ctx, &storepb.Conversations{ConversationIds: []string{r.ConversationId}})
	if err != nil {
		return nil, err
	}
	if len(heads.GetHeads()) != 1 || heads.Heads[0].GetConversationId() != r.ConversationId {
		return nil, p.Unavailable
	}
	head := heads.Heads[0].Seq
	if r.ThroughSeq > head {
		return nil, p.Invalid
	}
	window := proto.CloneOf(r)
	if window.ThroughSeq == 0 {
		window.ThroughSeq = head
	}
	upper := window.ThroughSeq
	if r.BeforeSeq > 0 {
		upper = min(upper, r.BeforeSeq-1)
	}
	if upper == 0 {
		return &messagepb.Timeline{ThroughSeq: window.ThroughSeq, MembershipEpoch: r.MembershipEpoch}, nil
	}

	// Reserve time for the source scan, visibility checks and quote lookups
	// if search is unavailable or its response cannot be trusted.
	budget := 350 * time.Millisecond
	if deadline, ok := ctx.Deadline(); ok {
		budget = min(budget, time.Until(deadline)/3)
	}
	searchCtx, cancel := context.WithTimeout(ctx, budget)
	hits, err := s.Search.FindMessages(searchCtx, &searchpb.Query{
		ConversationId: r.ConversationId, Query: r.Query, Limit: int32(p.Limit(r.Limit)),
		ThroughSeq: window.ThroughSeq, BeforeSeq: r.BeforeSeq, FromTime: r.FromTime, ToTime: r.ToTime,
	})
	cancel()
	if err != nil && !p.RPCUnavailable(ctx, err) {
		return nil, err
	}
	if err == nil && validHits(window, hits, upper) {
		page, err := s.mergeHistory(ctx, window, hits, upper)
		if err != nil {
			return nil, err
		}
		if page != nil {
			p.Count("search_history_indexed")
			return page, nil
		}
	}
	p.Count("search_history_fallback")
	return s.Store.ReadRange(ctx, &storepb.RangeRequest{Page: window, Backwards: true})
}

func validHits(r *messagepb.Page, hits *searchpb.Hits, upper int64) bool {
	limit := p.Limit(r.Limit)
	// A new conversation can have a valid, empty indexed prefix. Only the
	// unindexed tail must be read, using the same bounded page as any lag.
	if hits == nil || hits.IndexedThrough < 0 || len(hits.Hits) > limit || (hits.HasMore && len(hits.Hits) != limit) {
		return false
	}
	upper = min(upper, hits.IndexedThrough)
	seen := make(map[string]bool, len(hits.Hits))
	for _, hit := range hits.Hits {
		if !p.ValidID(hit.GetId()) || seen[hit.Id] || hit.Seq < 1 || hit.Seq > upper ||
			hit.Version < hit.Seq || hit.CreatedAt <= 0 || hit.CreatedAt < r.FromTime ||
			(r.ToTime > 0 && hit.CreatedAt > r.ToTime) {
			return false
		}
		seen[hit.Id] = true
		upper = hit.Seq - 1
	}
	return true
}

// Count unindexed rows and indexed candidates against the same page budget.
// A long tail can therefore span several ordinary pages. An empty filtered
// page still advances the cursor, even as index coverage changes mid-search.
func (s *Service) mergeHistory(ctx context.Context, r *messagepb.Page, hits *searchpb.Hits, upper int64) (*messagepb.Timeline, error) {
	page := &messagepb.Timeline{ThroughSeq: r.ThroughSeq, MembershipEpoch: r.MembershipEpoch}
	if hits.IndexedThrough < upper {
		tail := proto.CloneOf(r)
		tail.AfterSeq = hits.IndexedThrough
		var err error
		page, err = s.Store.ReadRange(ctx, &storepb.RangeRequest{Page: tail, Backwards: true})
		if err != nil || page == nil || page.HasMore {
			return page, err
		}
		// During a rolling upgrade an old MessageStore can ignore the
		// lower bound. Its response is already a complete SQL page.
		if len(page.Messages) > 0 && page.Messages[0].Seq <= hits.IndexedThrough {
			return page, nil
		}
	}
	n := min(len(hits.Hits), p.Limit(r.Limit)-len(page.Messages))
	if n > 0 {
		ids := make([]string, n)
		for i, hit := range hits.Hits[:n] {
			ids[i] = hit.Id
		}
		source, err := s.Store.ReadTargets(ctx, &messagepb.Targets{ConversationId: r.ConversationId, MessageIds: ids})
		if err != nil {
			return nil, err
		}
		if len(source.GetMessages()) != n {
			return nil, nil
		}
		// A reaction or recall can advance state_seq before ES catches up.
		// Keep the position for pagination. page removes recalled messages.
		for i, it := range source.Messages {
			hit := hits.Hits[n-i-1]
			if it.GetMessageId() != hit.Id || it.Seq != hit.Seq || it.ServerTime != hit.CreatedAt ||
				it.StateSeq < hit.Version || !it.Recalled && !strings.Contains(it.Text, r.Query) {
				return nil, nil
			}
		}
		page.Messages = append(source.Messages, page.Messages...)
	}
	if hits.HasMore || n < len(hits.Hits) {
		page.HasMore = true
		page.NextBefore = page.Messages[0].Seq
	}
	return page, nil
}
