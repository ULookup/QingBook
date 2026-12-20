package conversation

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"
	"gorm.io/gen/field"

	"qingbook/internal/cache"
	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	conversationpb "qingbook/internal/services/conversation/proto"
	storepb "qingbook/internal/services/message-store/proto"
	receiptpb "qingbook/internal/services/receipt/proto"
)

// The scan cursor is a stable conversation ID. Pages are displayed by pin
// and activity. Clients merging multiple pages sort by the same keys.
func (s *Service) SyncOverview(ctx context.Context, r *commonpb.Cursor) (*conversationpb.Overview, error) {
	if r.Limit < 0 || r.Cursor != "" && !p.ValidID(r.Cursor) {
		return nil, p.Invalid
	}
	// Capture the revision first. Replaying changes since this boundary covers
	// membership changes and personal operations racing the overview scan.
	uid := p.UID(ctx)
	rev, err := revision(s.DB.WithContext(ctx), uid)
	if err != nil {
		return nil, err
	}
	var directs, groups *commonpb.Grants
	lookups, sub := errgroup.WithContext(ctx)
	lookups.Go(func() error {
		var err error
		directs, err = s.Friend.ListDirects(sub, &commonpb.Empty{})
		return err
	})
	lookups.Go(func() error {
		var err error
		groups, err = s.Group.ListMemberships(sub, &commonpb.Empty{})
		return err
	})
	if err = lookups.Wait(); err != nil {
		return nil, err
	}
	if directs == nil || groups == nil {
		return nil, p.Unavailable
	}
	all := append(directs.Grants, groups.Grants...)
	sort.Slice(all, func(i, j int) bool { return all[i].ConversationId < all[j].ConversationId })
	start := sort.Search(len(all), func(i int) bool { return all[i].ConversationId > r.Cursor })
	grants := all[start:]
	out := &conversationpb.Overview{Revision: rev}
	if len(grants) == 0 {
		return out, nil
	}
	if limit := p.Limit(r.Limit); len(grants) > limit {
		grants = grants[:limit]
		out.Next = grants[limit-1].ConversationId
	}
	ids := make([]string, len(grants))
	items := make(map[string]*conversationpb.OverviewItem, len(grants))
	for i, g := range grants {
		cid := g.ConversationId
		ids[i] = cid
		items[cid] = &conversationpb.OverviewItem{Grant: g}
		out.Conversations = append(out.Conversations, items[cid])
	}
	var heads *storepb.Heads
	var settings []Setting
	lookups, sub = errgroup.WithContext(ctx)
	lookups.Go(func() error {
		var err error
		heads, err = s.Store.GetHeads(sub, &storepb.Conversations{ConversationIds: ids})
		return err
	})
	lookups.Go(func() error {
		return s.DB.WithContext(sub).Where(p.Fields{"uid": uid, "cid": ids}).Find(&settings).Error
	})
	if err = lookups.Wait(); err != nil {
		return nil, err
	}
	if len(heads.GetHeads()) != len(ids) || len(heads.ArchivedThrough) != len(ids) || len(heads.LastMutationSeq) != len(ids) {
		return nil, p.Unavailable
	}
	for _, v := range settings {
		if item := items[v.CID]; item != nil && item.Grant.MembershipEpoch == v.Epoch {
			item.ClearedThrough, item.Pinned, item.Muted, item.Hidden = v.Cleared, v.Pinned, v.Muted, v.Hidden
		}
	}
	var active []*description
	for i, item := range out.Conversations {
		h := heads.Heads[i]
		if h == nil || h.ConversationId != ids[i] || heads.LastMutationSeq[i] < 0 || heads.LastMutationSeq[i] > h.Seq {
			return nil, p.Unavailable
		}
		item.Head = h
		if h.Seq == 0 {
			continue
		}
		active = append(active, &description{
			item: item, archived: heads.ArchivedThrough[i], mutation: heads.LastMutationSeq[i],
			scope: &commonpb.Scope{ConversationId: ids[i], MembershipEpoch: item.Grant.MembershipEpoch},
			query: &storepb.SummaryQuery{ConversationId: ids[i], AfterSeq: max(item.Grant.JoinedAtSeq, item.ClearedThrough), ThroughSeq: h.Seq},
		})
	}
	p.Add("overview_nonempty", len(active))
	if len(active) > 0 {
		if err = s.describe(ctx, active); err != nil {
			return nil, err
		}
	}
	sort.SliceStable(out.Conversations, func(i, j int) bool {
		a, b := out.Conversations[i], out.Conversations[j]
		if a.Pinned != b.Pinned {
			return a.Pinned
		}
		return a.Last.GetServerTime() > b.Last.GetServerTime()
	})
	return out, nil
}

type description struct {
	item                                           *conversationpb.OverviewItem
	scope                                          *commonpb.Scope
	query                                          *storepb.SummaryQuery
	archived, mutation, readVersion, hiddenVersion int64
	nextStart, olderHidden                         int64
	pending                                        bool
	key                                            string
	recent, prefixIDs                              []string
}

func (d *description) apply(summary *storepb.Summary) {
	d.item.Unread, d.item.Last, d.item.PreviewRetryable = summary.Unread, summary.Last, summary.PreviewRetryable
	d.recent = summary.RecentIds
}

func (d *description) cacheable(summary *storepb.Summary) bool {
	// An archived object can be unavailable even when the head is unchanged.
	// It must be checked on each request, including a retry after recovery.
	return !summary.PreviewRetryable && (summary.Last == nil || summary.Last.Recalled || summary.Last.Seq > d.archived)
}

// Cache just the private summary. Authoritative grants, heads, deletion revisions,
// settings and receipt versions are read on every request. The account-wide
// revision alone can lag independently committed receipt and message changes.
func (d *description) cacheKey(uid string) string {
	q := d.query
	boundary := p.Digest(&storepb.SummaryQuery{ConversationId: q.ConversationId, AfterSeq: q.AfterSeq, ThroughSeq: q.ThroughSeq})
	return "qs:overview:v2:" + p.CommandKey(uid, boundary, fmt.Sprintf("%d:%d:%d:%d", d.scope.MembershipEpoch, d.readVersion, d.archived, d.hiddenVersion))
}

func (s *Service) readStates(ctx context.Context, active []*description, versionsOnly bool) error {
	scopes := &receiptpb.ReadScopes{VersionsOnly: versionsOnly}
	for _, d := range active {
		scopes.Scopes = append(scopes.Scopes, d.scope)
	}
	states, err := s.Receipt.BatchGetReadState(ctx, scopes)
	if err != nil {
		return err
	}
	if len(states.GetStates()) != len(active) || versionsOnly && states.MoreFrom != "" {
		return p.Unavailable
	}
	found := states.MoreFrom == ""
	for i, row := range states.States {
		d := active[i]
		if row == nil || row.Version < 0 || row.NextStartSeq < 0 || row.NextStartSeq > 0 && d.scope.ConversationId != states.MoreFrom {
			return p.Unavailable
		}
		found = found || d.scope.ConversationId == states.MoreFrom
		d.pending = states.MoreFrom != "" && d.scope.ConversationId >= states.MoreFrom && row.NextStartSeq == 0
		d.readVersion, d.nextStart = row.Version, row.NextStartSeq
		d.query.Viewed = row.Ranges
		if d.key != "" {
			// Never publish under an earlier version if a report committed
			// between version lookup and the actual range query.
			d.key = d.cacheKey(p.UID(ctx))
		}
	}
	if !found {
		return p.Unavailable
	}
	return nil
}

func (s *Service) describe(ctx context.Context, active []*description) error {
	uid := p.UID(ctx)
	ids := make([]string, len(active))
	byID := make(map[string]*description, len(active))
	for i, d := range active {
		ids[i] = d.query.ConversationId
		byID[ids[i]] = d
	}
	// Hidden markers are append-only. A cache hit needs only the greatest
	// committed revision per conversation, even after a long delete history.
	var hidden []HiddenMessage
	lookups, sub := errgroup.WithContext(ctx)
	lookups.Go(func() error {
		return s.DB.WithContext(sub).Model(&HiddenMessage{}).
			Clauses(p.Project(field.NewString("", "cid"), field.NewInt64("", "revision").Max().As("revision"))).
			Where(p.Fields{"uid": uid, "cid": ids}).Group("cid").Find(&hidden).Error
	})
	cacheable := s.Cache != nil && active[0].query.RecentSince == 0
	lookups.Go(func() error { return s.readStates(sub, active, cacheable) })
	if err := lookups.Wait(); err != nil {
		return err
	}
	for _, h := range hidden {
		d := byID[h.CID]
		if d == nil || h.Revision <= 0 {
			return p.Unavailable
		}
		d.hiddenVersion = h.Revision
	}
	if !cacheable {
		return s.summarize(ctx, active)
	}
	keys := make([]string, len(active))
	for i, d := range active {
		d.key = d.cacheKey(uid)
		keys[i] = d.key
	}
	hits := cache.GetMany(ctx, s.Cache, keys)
	var missing, withReads []*description
	for _, d := range active {
		if data, ok := hits[d.key]; ok {
			summary := new(storepb.Summary)
			if proto.Unmarshal(data, summary) == nil && d.cacheable(summary) {
				d.apply(summary)
				continue
			}
		}
		missing = append(missing, d)
		if d.readVersion > 0 {
			withReads = append(withReads, d)
		}
	}
	p.Add("overview_summary_hits", len(active)-len(missing))
	if len(missing) == 0 {
		return nil
	}
	if len(withReads) > 0 {
		if err := s.readStates(ctx, withReads, false); err != nil {
			return err
		}
	}
	return s.summarize(ctx, missing)
}

// Both the receipt page and the combined hidden positions are bounded.
// An overflow within a single conversation needs its own sequence windows.
func (s *Service) summarizePage(ctx context.Context, active []*description) error {
	for len(active) > 0 {
		from, err := s.loadHidden(ctx, active)
		if err != nil {
			return err
		}
		chunk := active[from:]
		if chunk[0].olderHidden != 0 {
			if err = s.summarizeChunk(ctx, chunk[:1]); err != nil {
				return err
			}
			chunk = chunk[1:]
		}
		if len(chunk) > 0 {
			if err = s.summarizeChunk(ctx, chunk); err != nil {
				return err
			}
		}
		for _, d := range active[from:] {
			d.query.HiddenSeq = nil
		}
		active = active[:from]
	}
	return nil
}

func (s *Service) summarizeChunk(ctx context.Context, chunk []*description) error {
	request := new(storepb.SummaryQueries)
	for _, d := range chunk {
		request.Queries = append(request.Queries, d.query)
	}
	result, err := s.loadSummaries(ctx, request, chunk)
	if err != nil {
		return err
	}
	if len(result.GetSummaries()) != len(chunk) {
		return p.Unavailable
	}
	for i, row := range result.Summaries {
		if row == nil {
			return p.Unavailable
		}
		chunk[i].apply(row)
	}
	return nil
}

func (s *Service) loadSummaries(ctx context.Context, request *storepb.SummaryQueries, chunk []*description) (*storepb.Summaries, error) {
	if s.Cache == nil || chunk[0].query.RecentSince != 0 {
		return s.fetchSummaries(ctx, request, chunk)
	}
	var key strings.Builder
	for _, d := range chunk {
		key.WriteString(d.key)
	}
	flight := s.loads.DoChan(key.String(), func() (any, error) {
		load, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		result, err := s.fetchSummaries(load, request, chunk)
		if err != nil {
			return nil, err
		}
		if len(result.GetSummaries()) != len(chunk) {
			return nil, p.Unavailable
		}
		values := make(map[string][]byte, len(chunk))
		for i, row := range result.Summaries {
			if row == nil {
				return nil, p.Unavailable
			}
			if chunk[i].cacheable(row) {
				if data, err := proto.Marshal(row); err == nil {
					values[chunk[i].key] = data
				}
			}
		}
		cache.SetMany(load, s.Cache, values, 2*time.Minute)
		return result, nil
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-flight:
		if res.Err != nil {
			return nil, res.Err
		}
		rows := res.Val.(*storepb.Summaries)
		if res.Shared {
			rows = proto.CloneOf(rows)
		}
		return rows, nil
	}
}

// GetGroupUnread shares deletion, membership, receipt and clear-badge rules
// with the overview. A moving time window must never reuse its cached preview.
func (s *Service) GetGroupUnread(ctx context.Context, scope *commonpb.Scope) (*conversationpb.GroupUnread, error) {
	cid := scope.GetConversationId()
	if !strings.HasPrefix(cid, "g-") || !p.ValidID(cid) || scope.MembershipEpoch < 1 {
		return nil, p.Invalid
	}
	grant, err := s.Group.CheckGroupAccess(ctx, &commonpb.AccessQuery{ConversationId: cid, MembershipEpoch: scope.MembershipEpoch, Action: "read"})
	if err != nil {
		return nil, err
	}
	heads, err := s.Store.GetHeads(ctx, &storepb.Conversations{ConversationIds: []string{cid}})
	if err != nil {
		return nil, err
	}
	if len(heads.GetHeads()) != 1 || heads.Heads[0].GetConversationId() != cid || len(heads.LastMutationSeq) != 1 {
		return nil, p.Unavailable
	}
	var setting Setting
	if err = s.DB.WithContext(ctx).Select("cleared").Where(p.Fields{"uid": p.UID(ctx), "cid": cid, "epoch": scope.MembershipEpoch}).Limit(1).Find(&setting).Error; err != nil {
		return nil, err
	}
	out := &conversationpb.GroupUnread{Since: p.Now() - (24 * time.Hour).Milliseconds()}
	d := &description{scope: scope, item: &conversationpb.OverviewItem{Grant: grant}, mutation: heads.LastMutationSeq[0],
		query: &storepb.SummaryQuery{ConversationId: cid, AfterSeq: max(grant.JoinedAtSeq, setting.Cleared), ThroughSeq: heads.Heads[0].Seq, CountOnly: true, RecentSince: out.Since}}
	if d.query.ThroughSeq <= d.query.AfterSeq {
		return out, nil
	}
	if err = s.describe(ctx, []*description{d}); err != nil {
		return nil, err
	}
	out.Unread, out.MessageIds = d.item.Unread, d.recent
	return out, nil
}

func newestIDs(newer, older []string) []string {
	return append(newer, older[:min(len(older), 100-len(newer))]...)
}
