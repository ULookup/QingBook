package messagestore

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"golang.org/x/sync/errgroup"
	"gorm.io/gen/field"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/hints"

	p "qingbook/internal/platform"
	storepb "qingbook/internal/services/message-store/proto"
)

// Summaries count rows, not event sequence numbers. A recall or reaction can
// advance through_seq even if the latest visible message has not changed.
type summaryPlan struct {
	query   *storepb.SummaryQuery
	out     *storepb.Summary
	hidden  []interval
	preview []interval
	unread  []interval
	last    *record
}

type interval struct{ start, end int64 }

// complement accepts overlapping exclusions in any order. The remaining
// disjoint ranges are in ascending sequence order, clipped to (after, through].
func complement(after, through int64, excluded []interval) []interval {
	if after >= through {
		return nil
	}
	slices.SortFunc(excluded, func(a, b interval) int { return cmp.Compare(a.start, b.start) })
	var ranges []interval
	start := after + 1
	for _, v := range excluded {
		if v.end < start {
			continue
		}
		if v.start > through {
			break
		}
		if v.start > start {
			ranges = append(ranges, interval{start, v.start - 1})
		}
		if v.end >= through {
			return ranges
		}
		start = v.end + 1
	}
	return append(ranges, interval{start, through})
}

// Keep both the number of OR predicates and the number of bound arguments
// bounded. A fragmented window is counted in disjoint batches in SQL, so
// even a long unread tail never needs to be streamed to the application.
const summaryWindow = 64

func (plan *summaryPlan) prepare() {
	q := plan.query
	if !q.CountOnly {
		plan.preview = complement(q.PreviewAfterSeq, q.ThroughSeq, plan.hidden)
	}
	excluded := plan.hidden
	for _, r := range q.Viewed {
		excluded = append(excluded, interval{r.Start, r.End})
	}
	plan.unread = complement(q.AfterSeq, q.ThroughSeq, excluded)
	p.Add("summary_unread_ranges", len(plan.unread))
	if len(plan.unread) > summaryWindow {
		p.Count("summary_segmented")
	}
}

// Put the widest candidate first. Batching uses contiguous slices
// of the ordered ranges before sorting so each query has a tight index bound.
func window(ranges []interval) clause.Expression {
	lo, hi := ranges[0].start, ranges[len(ranges)-1].end
	if len(ranges) == 1 {
		if lo == hi {
			return p.Eq("seq", lo)
		}
		return clause.And(p.Gte("seq", lo), p.Lte("seq", hi))
	}
	slices.SortStableFunc(ranges, func(a, b interval) int { return cmp.Compare(b.end-b.start, a.end-a.start) })
	var parts []clause.Expression
	var points []int64
	for _, r := range ranges {
		if r.start == r.end {
			points = append(points, r.start)
		} else {
			parts = append(parts, clause.And(p.Gte("seq", r.start), p.Lte("seq", r.end)))
		}
	}
	if len(points) > 0 {
		parts = append(parts, p.Eq("seq", points))
	}
	if len(parts) == 1 {
		return parts[0]
	}
	return clause.And(p.Gte("seq", lo), p.Lte("seq", hi), clause.Or(parts...))
}

func (s *Service) BatchSummarize(ctx context.Context, batch *storepb.SummaryQueries) (*storepb.Summaries, error) {
	if len(batch.GetQueries()) == 0 || len(batch.Queries) > 100 {
		return nil, p.Invalid
	}
	shards := map[Shard][]*summaryPlan{}
	byID := map[string]*summaryPlan{}
	out := &storepb.Summaries{}
	for _, q := range batch.Queries {
		if q == nil || !p.ValidID(q.ConversationId) || q.AfterSeq < 0 || q.RecentSince < 0 || q.ThroughSeq < 0 || q.PreviewAfterSeq < 0 || q.PreviewAfterSeq > q.ThroughSeq || byID[q.ConversationId] != nil {
			return nil, p.Invalid
		}
		for _, r := range q.Viewed {
			if r == nil || r.Start < 1 || r.End < r.Start {
				return nil, p.Invalid
			}
		}
		plan := &summaryPlan{query: q, out: &storepb.Summary{}}
		for _, seq := range q.HiddenSeq {
			if seq < 1 {
				return nil, p.Invalid
			}
			plan.hidden = append(plan.hidden, interval{seq, seq})
		}
		sh := s.Route(q.ConversationId)
		byID[q.ConversationId] = plan
		shards[sh] = append(shards[sh], plan)
		out.Summaries = append(out.Summaries, plan.out)
	}
	group, sub := errgroup.WithContext(ctx)
	group.SetLimit(8)
	for sh, plans := range shards {
		group.Go(func() error {
			// A concurrent recall must not produce a pre-recall body
			// paired with a post-recall count in the same summary.
			err := sh.DB.Snapshot(sub, func(tx *gorm.DB) error {
				return sh.loadSummaries(tx, plans, byID)
			})
			sh.observe("summary", err)
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	// Cold previews run only after the SQL queries release their connections.
	group, sub = errgroup.WithContext(ctx)
	group.SetLimit(6)
	for cid, plan := range byID {
		if plan.last != nil {
			group.Go(func() error { return s.preview(sub, cid, plan) })
		}
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Service) preview(ctx context.Context, cid string, plan *summaryPlan) error {
	// Overview never renders reactions, mentions or the viewer's reaction
	// version. Skip those queries instead of fetching and discarding them.
	_, err := s.hydrateBodies(ctx, cid, []record{*plan.last})
	if errors.Is(err, p.ArchiveUnavailable) {
		plan.out.PreviewRetryable = true
	} else if err != nil {
		return err
	}
	last := plan.last.item
	if text := []rune(last.Text); len(text) > 100 {
		last.Text = string(text[:100])
	}
	last.MentionIds = nil
	plan.out.Last = last
	return nil
}

func (sh Shard) loadSummaries(tx *gorm.DB, plans []*summaryPlan, byID map[string]*summaryPlan) error {
	for _, plan := range plans {
		plan.prepare()
		if plan.query.RecentSince > 0 {
			if err := sh.recentUnread(tx, plan); err != nil {
				return err
			}
		}
	}
	if err := sh.latestBatch(tx, plans, byID); err != nil {
		return err
	}
	return sh.unreadBatch(tx, plans, byID)
}

// Usually the last non-hidden sequence is an append. A point lookup on
// (cid,seq) avoids the range scan MySQL can otherwise choose for a large OR
// of scalar subqueries. An event such as a reaction needs a descending seek.
func (sh Shard) latestBatch(tx *gorm.DB, plans []*summaryPlan, byID map[string]*summaryPlan) error {
	for chunk := range slices.Chunk(plans, summaryWindow) {
		var filters []clause.Expression
		for _, plan := range chunk {
			if n := len(plan.preview); n > 0 {
				filters = append(filters, clause.And(p.Eq("cid", plan.query.ConversationId), p.Eq("seq", plan.preview[n-1].end)))
			}
		}
		if err := sh.selectLatest(tx, filters, byID); err != nil {
			return err
		}
	}
	// Continue into older windows only when no visible row was found.
	for {
		var filters []clause.Expression
		left := summaryWindow
		for _, plan := range plans {
			if plan.last != nil || len(plan.preview) == 0 {
				continue
			}
			cid := plan.query.ConversationId
			n := min(left, len(plan.preview))
			at := len(plan.preview) - n
			latest := sh.On(tx, Message{}).Model(&Message{}).Select("seq").
				Where(p.Eq("cid", cid)).Where(window(plan.preview[at:])).Order(p.Desc("seq")).Limit(1)
			plan.preview = plan.preview[:at]
			filters = append(filters, clause.And(p.Eq("cid", cid), p.Eq("seq", gorm.Expr("(?)", latest))))
			left -= n
			if left == 0 {
				break
			}
		}
		if len(filters) == 0 {
			return nil
		}
		if err := sh.selectLatest(tx, filters, byID); err != nil {
			return err
		}
	}
}

func (sh Shard) selectLatest(tx *gorm.DB, filters []clause.Expression, byID map[string]*summaryPlan) error {
	if len(filters) == 0 {
		return nil
	}
	var rows []Message
	if err := sh.On(tx, Message{}).Omit("digest").Where(clause.Or(filters...)).Find(&rows).Error; err != nil {
		return err
	}
	for _, row := range rows {
		r := makeRecord(tx.Statement.Context, row)
		byID[row.CID].last = &r
	}
	return nil
}

func (sh Shard) unreadBatch(tx *gorm.DB, plans []*summaryPlan, byID map[string]*summaryPlan) error {
	for {
		var filters []clause.Expression
		windows := map[interval][]string{}
		left := summaryWindow
		for _, plan := range plans {
			if len(plan.unread) == 0 {
				continue
			}
			n := min(left, len(plan.unread))
			// A long run of singletons becomes one IN predicate. Let it
			// consume an entire batch instead of making one trip per 64
			// points, and keep the common large trailing range separate.
			if left == summaryWindow && n == summaryWindow {
				points := 0
				for _, r := range plan.unread[:min(len(plan.unread), 512)] {
					if r.start != r.end {
						break
					}
					points++
				}
				n = max(n, points)
			}
			if n == 1 {
				span := plan.unread[0]
				windows[span] = append(windows[span], plan.query.ConversationId)
			} else {
				filters = append(filters, clause.And(p.Eq("cid", plan.query.ConversationId), window(plan.unread[:n])))
			}
			plan.unread = plan.unread[n:]
			left -= n
			if left <= 0 {
				break
			}
		}
		for span, ids := range windows {
			filters = append(filters, clause.And(p.Eq("cid", ids), window([]interval{span})))
		}
		if len(filters) == 0 {
			return nil
		}
		var rows []struct {
			CID    string `gorm:"column:cid"`
			Unread int64
		}
		query := sh.On(tx, Message{}).Model(&Message{})
		if tx.Dialector.Name() == "mysql" {
			// Every window constrains (cid, seq). On a skewed table MySQL
			// can choose (cid, created_at, seq) and fetch the clustered
			// row for each candidate just to test sender and recalled.
			query = query.Clauses(hints.ForceIndex("PRIMARY"))
		}
		err := query.Clauses(p.Project(
			field.NewString("", "cid"), field.NewInt64("", "seq").Count().As("unread"),
		)).Where(p.Ne("sender", p.UID(tx.Statement.Context))).Where(p.Eq("recalled", false)).
			Where(clause.Or(filters...)).Group("cid").Find(&rows).Error
		if err != nil {
			return err
		}
		for _, row := range rows {
			byID[row.CID].out.Unread += row.Unread
		}
	}
}

// Seek within the same unread intervals as the badge count. Reading only
// message IDs keeps hidden, already read and unrelated archived bodies cold.
func (sh Shard) recentUnread(tx *gorm.DB, plan *summaryPlan) error {
	for end := len(plan.unread); end > 0 && len(plan.out.RecentIds) < 100; {
		start := max(0, end-summaryWindow)
		var ids []string
		err := sh.On(tx, Message{}).Model(&Message{}).
			Where(p.Fields{"cid": plan.query.ConversationId, "recalled": false}).
			Where(p.Ne("sender", p.UID(tx.Statement.Context))).
			Where(p.Gte("created_at", plan.query.RecentSince)).
			Where(p.Eq("msg_type", []string{"text", "activity"})).
			Where(window(slices.Clone(plan.unread[start:end]))).
			Order(p.Desc("seq")).Limit(100-len(plan.out.RecentIds)).Pluck("mid", &ids).Error
		if err != nil {
			return err
		}
		plan.out.RecentIds = append(plan.out.RecentIds, ids...)
		end = start
	}
	return nil
}
