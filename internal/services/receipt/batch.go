package receipt

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	messagepb "qingbook/internal/services/message/proto"
	receiptpb "qingbook/internal/services/receipt/proto"
)

// A batch is owned by its first RPC, without a goroutine per conversation.
// Closing the window before authorization prevents new calls from borrowing
// an earlier visibility decision. Pending includes work already executing.
type viewQueue struct {
	sync.Mutex
	open    map[string]*viewWindow
	pending int
}
type viewWindow struct {
	full  chan struct{}
	done  chan struct{}
	ids   int
	calls []*viewCall
}
type viewCall struct {
	committed bool
	ctx       context.Context
	req       *messagepb.Targets
	result    *receiptpb.Viewed
	err       error
}

func (q *viewQueue) enter(call *viewCall, limit int) (*viewWindow, bool) {
	q.Lock()
	defer q.Unlock()
	if q.pending >= 4096 {
		return nil, false
	}
	q.pending++
	cid, n := call.req.ConversationId, len(call.req.MessageIds)
	if q.open == nil {
		q.open = make(map[string]*viewWindow)
	}
	w := q.open[cid]
	if w != nil && w.ids+n > 1024 {
		close(w.full)
		w = nil
	}
	leader := w == nil
	if leader {
		w = &viewWindow{full: make(chan struct{}), done: make(chan struct{})}
		q.open[cid] = w
	}
	w.calls = append(w.calls, call)
	w.ids += n
	if len(w.calls) >= limit || w.ids >= 1024 {
		delete(q.open, cid)
		close(w.full)
	}
	return w, leader
}

func (q *viewQueue) seal(cid string, w *viewWindow, delay time.Duration) {
	t := time.NewTimer(delay)
	defer t.Stop()
	select {
	case <-w.full:
	case <-t.C:
	}
	q.Lock()
	if q.open[cid] == w {
		delete(q.open, cid)
	}
	q.Unlock()
}

func (q *viewQueue) finish(w *viewWindow) {
	q.Lock()
	q.pending -= len(w.calls)
	q.Unlock()
	close(w.done)
}

func (s *Service) ReportViewed(ctx context.Context, r *messagepb.Targets) (*receiptpb.Viewed, error) {
	if !p.ValidID(r.GetConversationId()) || !p.ValidID(p.UID(ctx)) || len(r.MessageIds) == 0 || len(r.MessageIds) > 100 {
		return nil, p.Invalid
	}
	for _, id := range r.MessageIds {
		if !p.ValidID(id) {
			return nil, p.Invalid
		}
	}
	slices.Sort(r.MessageIds)
	r.MessageIds = slices.Compact(r.MessageIds)
	call := &viewCall{ctx: ctx, req: r}
	limit := min(max(s.BatchSize, 1), 128)
	// Independent direct chats have at most two readers, so skip waiting.
	if !strings.HasPrefix(r.ConversationId, "g-") || s.Window <= 0 {
		limit = 1
	}
	w, leader := s.views.enter(call, limit)
	if w == nil {
		p.Count("view_backpressure")
		return nil, p.Unavailable
	}
	if leader {
		s.views.seal(r.ConversationId, w, s.Window)
		defer s.views.finish(w)
		s.processWindow(w)
	} else {
		select {
		case <-w.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if call.err != nil {
		return nil, call.err
	}
	if !call.committed || call.result == nil {
		return nil, p.Unavailable
	}
	return call.result, nil
}

func (s *Service) processWindow(w *viewWindow) {
	active := make([]*viewCall, 0, len(w.calls))
	for _, c := range w.calls {
		c.err = c.ctx.Err()
		if c.err == nil {
			active = append(active, c)
		}
	}
	if len(active) == 0 {
		return
	}
	limit := s.Timeout
	if limit <= 0 {
		limit = 5 * time.Second
	}
	// A disconnected leader cannot cancel other devices. Every call is
	// checked again before writing; an in-flight commit may outlive a reply.
	ctx, stop := context.WithTimeout(context.WithoutCancel(active[0].ctx), limit)
	defer stop()
	start := time.Now()
	err := s.checkVisible(ctx, active)
	p.Observe("view_validate", time.Since(start))
	if err == nil {
		var accepted []*viewCall
		for _, c := range active {
			if c.err != nil {
				p.Count("view_rejected")
				continue
			}
			if c.err = c.ctx.Err(); c.err == nil {
				accepted = append(accepted, c)
			}
		}
		if len(accepted) > 0 {
			start = time.Now()
			err = s.persist(ctx, accepted)
			p.Observe("view_transaction", time.Since(start))
		}
	}
	if err != nil {
		for _, c := range active {
			if c.err == nil {
				c.err = err
			}
		}
	}
}

func (s *Service) checkVisible(ctx context.Context, calls []*viewCall) error {
	if len(calls) == 1 {
		c := calls[0]
		v, err := s.Message.CheckVisible(ctx, c.req)
		if err != nil {
			c.err = err
			return nil
		}
		seq := make([]int64, len(v.Messages))
		for i, it := range v.Messages {
			seq[i] = it.Seq
		}
		return c.accept(seq)
	}
	batch := &messagepb.ViewerBatch{ConversationId: calls[0].req.ConversationId}
	for _, c := range calls {
		batch.Viewers = append(batch.Viewers, &messagepb.Viewer{UserId: p.UID(c.ctx), MembershipEpoch: c.req.MembershipEpoch, MessageIds: c.req.MessageIds})
	}
	v, err := s.Message.BatchCheckVisible(ctx, batch)
	if err != nil {
		return err
	}
	if len(v.GetDecisions()) != len(calls) {
		return p.Unavailable
	}
	for i, d := range v.Decisions {
		c := calls[i]
		switch d.GetResult() {
		case messagepb.ViewDecision_VISIBLE:
			if err = c.accept(d.Sequences); err != nil {
				return err
			}
		case messagepb.ViewDecision_NOT_MEMBER:
			c.err = p.NotMember
		case messagepb.ViewDecision_EPOCH_STALE:
			c.err = p.Stale
		case messagepb.ViewDecision_NOT_FOUND:
			c.err = p.Missing
		default:
			return p.Unavailable
		}
	}
	return nil
}

func (c *viewCall) accept(seq []int64) error {
	if len(seq) != len(c.req.MessageIds) {
		return p.Unavailable
	}
	var spans []*commonpb.Span
	var prev int64
	for _, n := range seq {
		if n <= prev {
			return p.Unavailable
		}
		if prev > 0 && n == prev+1 {
			spans[len(spans)-1].End = n
		} else {
			spans = append(spans, &commonpb.Span{Start: n, End: n})
		}
		prev = n
	}
	c.result = &receiptpb.Viewed{Ranges: spans}
	return nil
}
