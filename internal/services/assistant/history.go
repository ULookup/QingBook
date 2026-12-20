package assistant

import (
	"context"
	"errors"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	assistantpb "qingbook/internal/services/assistant/proto"
	"qingbook/internal/services/calendar/schedule"
	configcenterpb "qingbook/internal/services/config-center/proto"
)

// A thread lease serializes turns across replicas without holding a database
// transaction open during inference. The pending record never holds text.
type reservation struct {
	uid, thread, operation, lease string
	revision, before              int64
}

func (s *Service) reserve(ctx context.Context, r *assistantpb.AssistantRequest, c *configcenterpb.ModelSettings) (*reservation, bool, error) {
	x := &reservation{uid: p.UID(ctx), thread: r.ThreadId, operation: r.OperationId, lease: p.ID("lease"), revision: -1}
	replay := false
	digest := p.Digest(r)
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		if err := p.InsertOnce(tx, &Thread{UID: x.uid, ThreadID: x.thread}); err != nil {
			return err
		}
		var thread Thread
		if err := p.Lock(tx).Where(p.Fields{"uid": x.uid, "thread_id": x.thread}).Take(&thread).Error; err != nil {
			return err
		}
		now := p.Now()
		var prev Turn
		err := p.Lock(tx).Select("digest", "created_at", "expires_at").
			Where(p.Fields{"uid": x.uid, "operation_id": x.operation}).Take(&prev).Error
		if err == nil {
			if digest != prev.Digest {
				return p.Duplicate
			}
			if prev.CreatedAt != 0 {
				replay = true
				return nil
			}
			if prev.ExpiresAt > now {
				return busy
			}
			if err = tx.Where(p.Fields{"uid": x.uid, "operation_id": x.operation}).Delete(&Turn{}).Error; err != nil {
				return err
			}
		} else if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if thread.LeaseUntil > now {
			return busy
		}
		if err = p.TakeQuota(tx, "ask:"+x.uid, time.Minute, int(c.RequestsPerMinute)); err != nil {
			return err
		}
		if r.UseMemory && c.MemoryLimit > 0 {
			if x.revision, err = memoryRevision(ctx, tx); err != nil {
				return err
			}
		}
		if r.ReanswerOf != "" {
			original, before, err := turnMemories(tx, x.uid, x.thread, r.ReanswerOf)
			if err != nil {
				return err
			}
			if err = validateExclusions(original, r.ExcludedMemories); err != nil {
				return err
			}
			// Reuse only the question. The caller supplies this turn's
			// memory and calendar permissions independently.
			if r.Text == "" {
				r.Text = original.Question
			}
			x.before = before
		}
		until := now + int64(c.TimeoutMs) + 10000
		if err = tx.Model(&thread).Updates(p.Fields{"lease_id": x.lease, "lease_until": until}).Error; err != nil {
			return err
		}
		err = tx.Create(&Turn{UID: x.uid, OperationID: x.operation, ThreadID: x.thread, Digest: digest,
			LeaseID: x.lease, ExpiresAt: until, MemoryRevision: x.revision, CalendarRead: r.AllowCalendarRead}).Error
		if p.Unique(err) {
			return p.Duplicate
		}
		return err
	})
	return x, replay, err
}

func (x *reservation) validate(ctx context.Context, q *gorm.DB, lock bool) (*Thread, error) {
	threads := q
	if lock {
		threads = p.Lock(q)
	}
	var thread Thread
	err := threads.Where(p.Fields{"uid": x.uid, "thread_id": x.thread}).Take(&thread).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, obsolete
	}
	if err != nil {
		return nil, err
	}
	if thread.LeaseID != x.lease || thread.LeaseUntil <= p.Now() {
		return nil, obsolete
	}
	if x.revision >= 0 {
		var current int64
		if lock {
			current, err = lockMemory(ctx, q)
		} else {
			current, err = memoryRevision(ctx, q)
		}
		if err != nil {
			return nil, err
		}
		if current != x.revision {
			return nil, obsolete
		}
	}
	return &thread, nil
}

func (s *Service) abandon(parent context.Context, x *reservation) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 2*time.Second)
	defer cancel()
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		err := tx.Model(&Thread{}).Where(p.Fields{"uid": x.uid, "thread_id": x.thread, "lease_id": x.lease}).
			Updates(p.Fields{"lease_id": "", "lease_until": 0}).Error
		if err != nil {
			return err
		}
		return tx.Where(p.Fields{"uid": x.uid, "operation_id": x.operation, "lease_id": x.lease, "created_at": 0}).Delete(&Turn{}).Error
	})
	if err != nil {
		p.Count("ai_lease_cleanup_failed")
	}
}

func (s *Service) commit(ctx context.Context, x *reservation, t *assistantpb.AssistantTurn, links []memoryLink) error {
	return s.DB.Write(ctx, func(tx *gorm.DB) error {
		thread, err := x.validate(ctx, tx, true)
		if err != nil {
			return err
		}
		t.CreatedAt = max(p.Now(), thread.UpdatedAt+1)
		if err = tx.Create(&TurnMemory{UID: x.uid, OperationID: x.operation, ThreadID: x.thread, Links: links}).Error; err != nil {
			return err
		}
		if t.Action != nil {
			data, err := proto.Marshal(t.Action)
			if err != nil {
				return err
			}
			a := t.Action
			if err = tx.Create(&Action{ActionID: a.ActionId, UID: x.uid, ThreadID: x.thread, ActionKind: a.Kind, ActionStatus: a.Status, Version: a.Version, ExpiresAt: a.ExpiresAt, Draft: data}).Error; err != nil {
				return err
			}
		}
		res := tx.Model(&Turn{}).Where(p.Fields{"uid": x.uid, "operation_id": x.operation, "lease_id": x.lease}).
			Updates(p.Fields{"question": t.Question, "answer": t.Answer, "tools_used": strings.Join(t.Tools, ","), "action_id": t.Action.GetActionId(),
				"created_at": t.CreatedAt, "expires_at": 0, "lease_id": ""})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return obsolete
		}
		if err = tx.Model(thread).Updates(p.Fields{"updated_at": t.CreatedAt, "lease_id": "", "lease_until": 0}).Error; err != nil {
			return err
		}
		return p.Emit(ctx, tx, p.Event{Kind: "assistant.changed", Key: x.uid, Users: []string{x.uid}})
	})
}

// Allocate only an ID. The first successful answer makes the thread visible
// across devices. Opening another thread never mutates the previous one.
func (s *Service) StartAssistantThread(context.Context, *commonpb.Empty) (*assistantpb.AssistantThread, error) {
	return &assistantpb.AssistantThread{ThreadId: p.ID("thread")}, nil
}

func (s *Service) AskAssistant(ctx context.Context, r *assistantpb.AssistantRequest) (*assistantpb.AssistantTurn, error) {
	reuseQuestion := r.GetReanswerOf() != "" && r.GetText() == ""
	if !p.ValidID(r.GetThreadId()) || !p.ValidID(r.OperationId) || !reuseQuestion && !p.ValidText(r.Text, 4096) ||
		r.ReanswerOf != "" && (!p.ValidID(r.ReanswerOf) || r.ReanswerOf == r.OperationId) ||
		len(r.ExcludedMemories) > maxMemories || len(r.ExcludedMemories) > 0 && r.ReanswerOf == "" {
		return nil, p.Invalid
	}
	if r.TimeZone == "" {
		r.TimeZone = "Asia/Shanghai"
	}
	loc, err := schedule.Zone(r.TimeZone)
	if err != nil {
		return nil, err
	}
	if err = s.acquire(); err != nil {
		return nil, err
	}
	defer s.release()
	c, err := s.settings(ctx, false)
	if err != nil {
		return nil, err
	}
	x, replay, err := s.reserve(ctx, r, c.Settings)
	if err != nil {
		return nil, err
	}
	if replay {
		var row Turn
		err := s.turns(ctx).Where(p.Fields{"operation_id": x.operation}).Take(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, p.Missing
		}
		if err != nil {
			return nil, err
		}
		return row.view()
	}
	committed := false
	defer func() {
		if !committed {
			s.abandon(ctx, x)
		}
	}()
	work, stop := context.WithTimeout(ctx, time.Duration(c.Settings.TimeoutMs)*time.Millisecond)
	defer stop()
	frame, err := s.newFrame(work, r, c.Settings, loc, x)
	if err != nil {
		return nil, err
	}
	turn, err := s.converse(work, c, r, loc, frame, func(check context.Context) error {
		_, err := x.validate(check, s.DB.WithContext(check), false)
		return err
	})
	if err != nil {
		return nil, err
	}
	if err = s.commit(ctx, x, turn, frame.links()); err != nil {
		return nil, err
	}
	committed = true
	return turn, nil
}

func (s *Service) turns(ctx context.Context) *gorm.DB {
	return s.DB.WithContext(ctx).Model(&Turn{}).Joins("Proposal").
		Where(p.Eq(p.Col("assistant_turns", "uid"), p.UID(ctx))).
		Where(p.Gt("created_at", 0))
}

func (row Turn) view() (*assistantpb.AssistantTurn, error) {
	t := &assistantpb.AssistantTurn{ThreadId: row.ThreadID, OperationId: row.OperationID,
		Question: row.Question, Answer: row.Answer, CreatedAt: row.CreatedAt}
	if row.ToolsUsed != "" {
		t.Tools = strings.Split(row.ToolsUsed, ",")
	}
	if row.Proposal != nil {
		t.Action = row.Proposal.view()
		if err := fillAction(t.Action, row.Proposal.Draft, row.Proposal.ClaimUntil); err != nil {
			return nil, err
		}
	}
	return t, nil
}

func (s *Service) GetAssistantHistory(ctx context.Context, r *assistantpb.ThreadQuery) (*assistantpb.AssistantHistory, error) {
	at, id, err := p.ParseCursor(r.Cursor)
	if err != nil || !p.ValidID(r.ThreadId) || r.Limit < 0 {
		return nil, p.Invalid
	}
	q := s.turns(ctx).Where(p.Eq(p.Col("assistant_turns", "thread_id"), r.ThreadId))
	if at > 0 {
		q = q.Where(p.Before("created_at", at, "operation_id", id))
	}
	limit := p.Limit(r.Limit)
	var rows []Turn
	err = q.Order(p.Desc("created_at")).Order(p.Desc("operation_id")).Limit(limit + 1).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	out := new(assistantpb.AssistantHistory)
	for _, row := range rows {
		if len(out.Turns) == limit {
			last := out.Turns[limit-1]
			out.Next = p.Cursor(last.CreatedAt, last.OperationId)
			break
		}
		v, err := row.view()
		if err != nil {
			return nil, err
		}
		out.Turns = append(out.Turns, v)
	}
	return out, nil
}

func (s *Service) ListAssistantThreads(ctx context.Context, r *commonpb.Cursor) (*assistantpb.AssistantThreads, error) {
	at, id, err := p.ParseCursor(r.Cursor)
	if err != nil || r.Limit < 0 || r.AfterRevision != 0 {
		return nil, p.Invalid
	}
	// Only committing a turn advances updated_at. Empty and failed first
	// requests stay invisible, and pagination can use the thread index.
	q := s.DB.WithContext(ctx).Where(p.Fields{"uid": p.UID(ctx)}).Where(p.Gt("updated_at", 0))
	if at > 0 {
		q = q.Where(p.Before("updated_at", at, "thread_id", id))
	}
	limit := p.Limit(r.Limit)
	var rows []Thread
	err = q.Order(p.Desc("updated_at")).Order(p.Desc("thread_id")).Limit(limit + 1).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	out := new(assistantpb.AssistantThreads)
	for _, row := range rows {
		if len(out.Threads) == limit {
			last := out.Threads[limit-1]
			out.Next = p.Cursor(last.UpdatedAt, last.ThreadId)
			break
		}
		t := &assistantpb.AssistantThread{ThreadId: row.ThreadID, UpdatedAt: row.UpdatedAt}
		out.Threads = append(out.Threads, t)
	}
	return out, nil
}

func (s *Service) ClearAssistantHistory(ctx context.Context, r *assistantpb.ThreadClear) (*commonpb.Empty, error) {
	if !p.ValidID(r.ThreadId) {
		return nil, p.Invalid
	}
	uid := p.UID(ctx)
	return &commonpb.Empty{}, s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "clear", r.OperationId, r, &commonpb.Empty{}, func() error {
			key := p.Fields{"uid": uid, "thread_id": r.ThreadId}
			if err := tx.Where(key).Delete(&Thread{}).Error; err != nil {
				return err
			}
			if err := tx.Where(key).Delete(&TurnMemory{}).Error; err != nil {
				return err
			}
			if err := tx.Where(key).Delete(&Turn{}).Error; err != nil {
				return err
			}
			// Never erase a live cross-service decision halfway through a commit.
			// Lock/delete the inactive candidates before checking for a live claim.
			if err := tx.Where(key).Where(p.Fields{"action_status": []string{"pending", "confirming"}}).Where(p.Lte("claim_until", p.Now())).Delete(&Action{}).Error; err != nil {
				return err
			}
			err := p.Lock(tx).Select("action_id").Where(key).Where(p.Fields{"action_status": "confirming"}).Take(&Action{}).Error
			if err == nil {
				return busy
			}
			if !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
			return p.Emit(ctx, tx, p.Event{Kind: "assistant.changed", Key: uid, Users: []string{uid}})
		})
	})
}

func (s *Service) Cleanup(ctx context.Context) error {
	now := p.Now()
	q := s.DB.WithContext(ctx)
	// A legacy completed turn may still carry a nonzero expiry. It is
	// permanent history. Only abandoned in-flight reservations expire.
	if err := q.Where(p.Fields{"created_at": 0}).Where(p.Gt("expires_at", 0)).Where(p.Lte("expires_at", now)).Delete(&Turn{}).Error; err != nil {
		return err
	}
	if err := q.Where(p.Gt("lease_until", 0)).Where(p.Lte("lease_until", now)).Delete(&AIResult{}).Error; err != nil {
		return err
	}
	for _, model := range []any{&ExpressionDraft{}, &RequestState{}} {
		if err := q.Where(p.Lte("expires_at", now)).Delete(model).Error; err != nil {
			return err
		}
	}
	err := q.Model(&Action{}).Where(p.Fields{"action_status": []string{"pending", "confirming"}}).
		Where(p.Lte("expires_at", now)).Where(p.Lte("claim_until", now)).
		Updates(p.Fields{"action_status": "expired", "draft": nil}).Error
	if err != nil {
		return err
	}
	if err := q.Where(p.Fields{"updated_at": 0}).Where(p.Lte("lease_until", now)).Delete(&Thread{}).Error; err != nil {
		return err
	}
	return q.Where(p.Lt("updated_at", now-30*24*time.Hour.Milliseconds())).Delete(&CompletionHead{}).Error
}
