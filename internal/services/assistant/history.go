package assistant

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	"qingbook/internal/services/assistant/memory"
	"qingbook/internal/services/assistant/personal"
	assistantpb "qingbook/internal/services/assistant/proto"
	"qingbook/internal/services/calendar/schedule"
	"qingbook/internal/services/config-center/modelconfig"
	configcenterpb "qingbook/internal/services/config-center/proto"
)

// A thread lease serializes turns across replicas without holding a database
// transaction open during inference. The pending record never holds text.
type reservation struct {
	contextState
	uid, thread, operation, lease string
	before, configVersion         int64
	policy                        memory.Policy
	intent                        personal.Intent
	allow, usesHistory            bool
	reused                        []memoryLink
}

func (s *Service) reserve(ctx context.Context, r *assistantpb.AssistantRequest, c *configcenterpb.ModelSettings, intent personal.Intent, loc *time.Location) (*reservation, bool, error) {
	x := &reservation{uid: p.UID(ctx), thread: r.ThreadId, operation: r.OperationId, lease: p.ID("lease"), intent: intent, configVersion: c.Version}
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
		var err error
		x.policy, err = memory.Lock(tx, x.uid)
		if err != nil {
			return err
		}
		now := p.Now()
		var prev Turn
		err = p.Lock(tx).Select("digest", "created_at", "expires_at").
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
		receipt, err := readReceipt(tx, x.uid, x.operation, digest)
		if err != nil {
			return err
		}
		if thread.LeaseUntil > now {
			return busy
		}
		quota := "ask:"
		if isControl(r, intent) {
			quota = "privacy:"
		}
		if err = p.TakeQuota(tx, quota+x.uid, time.Minute, int(c.RequestsPerMinute)); err != nil {
			return err
		}
		if r.ReanswerOf != "" {
			var original Turn
			err = tx.Where(p.Fields{"uid": x.uid, "thread_id": x.thread, "operation_id": r.ReanswerOf}).
				Where(p.Gt("created_at", 0)).Preload("Sources").Take(&original).Error
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return p.Missing
			}
			if err != nil {
				return err
			}
			x.before = original.CreatedAt
			if r.Text == "" || r.Text == original.Question {
				// Do not use a reanswer to resubmit an erased source. Never
				// import the previous assistant answer, tools or permissions.
				x.usesHistory = true
				if original.MemoryRevision != x.policy.PlainRevision() {
					if !x.policy.Enabled || original.MemoryRevision != x.policy.History || c.MemoryLimit == 0 ||
						original.Sources == nil || len(original.Sources.Links) == 0 {
						return obsolete
					}
					x.reused = original.Sources.Links
				}
				r.Text = original.Question
				x.intent = personal.Analyze(r.Text)
			}
			x.intent.Forget = nil
		}
		if err := x.beginContext(tx, r, c, loc, digest, now, prev.ExpiresAt > 0 || receipt.ID != ""); err != nil {
			return err
		}
		x.allow = x.policy.Enabled && c.MemoryLimit > 0 && !x.intent.Skip && !x.lookup()
		if receipt.ID != "" {
			// Retain the first attempt's generation and statement order.
			x.allow = x.allow && x.policy.Version == receipt.Epoch && receipt.Sequence > 0
			x.policy.Sequence = receipt.Sequence
			// Invalidation precedes model configuration. A correction may
			// already have a receipt even while learning is suspended.
			if c.MemoryLimit == 0 && receipt.Sequence > 0 {
				if err = tx.Model(&receipt).Update("sequence_no", 0).Error; err != nil {
					return err
				}
			}
		} else if x.before == 0 && !x.lookup() && (len(x.intent.Facts) > 0 || x.intent.Extract) {
			// A retry must never turn an unapproved input into evidence.
			var seq int64
			if x.allow {
				if err = x.policy.Start(tx, nil); err != nil {
					return err
				}
				seq = x.policy.Sequence
			}
			if err = recordReceipt(tx, x.policy, r, digest, seq); err != nil {
				return err
			}
		}
		until := now + int64(c.TimeoutMs) + 10000
		if err = tx.Model(&thread).Updates(p.Fields{"lease_id": x.lease, "lease_until": until}).Error; err != nil {
			return err
		}
		err = tx.Create(&Turn{UID: x.uid, OperationID: x.operation, ThreadID: x.thread, Digest: digest,
			LeaseID: x.lease, ExpiresAt: until, MemoryRevision: -1, CalendarRead: r.AllowCalendarRead}).Error
		if p.Unique(err) {
			return p.Duplicate
		}
		return err
	})
	return x, replay, err
}

func (x *reservation) validate(q *gorm.DB, lock bool, links []memoryLink) (*Thread, memory.Policy, error) {
	threads := q
	policy := memory.Read
	if lock {
		threads = p.Lock(q)
		policy = memory.Lock
	}
	var thread Thread
	err := threads.Where(p.Fields{"uid": x.uid, "thread_id": x.thread}).Take(&thread).Error
	if errors.Is(err, gorm.ErrRecordNotFound) || err == nil && (thread.LeaseID != x.lease || thread.LeaseUntil <= p.Now()) {
		return nil, memory.Policy{}, obsolete
	}
	if err != nil {
		return nil, memory.Policy{}, err
	}
	state, err := policy(q, x.uid)
	if err != nil {
		return nil, state, err
	}
	if state.Version != x.policy.Version || state.Enabled != x.policy.Enabled || x.usesHistory && state.History != x.policy.History {
		return nil, state, obsolete
	}
	valid, err := state.Current(q, dependencies(links))
	if err != nil {
		return nil, state, err
	}
	if !valid {
		return nil, state, obsolete
	}
	if err = x.checkContext(q, state); err != nil {
		return nil, state, err
	}
	return &thread, state, nil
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
		thread, state, err := x.validate(tx, true, links)
		if err != nil {
			return err
		}
		t.CreatedAt = max(p.Now(), thread.UpdatedAt+1)
		accepted, revision, err := x.saveLearning(ctx, tx, state, t, links)
		if err != nil {
			return err
		}
		if err = tx.Create(&TurnMemory{UID: x.uid, OperationID: x.operation, ThreadID: x.thread, Links: accepted}).Error; err != nil {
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
		answer, err := x.finishContext(tx, t, state, revision, accepted)
		if err != nil {
			return err
		}
		res := tx.Model(&Turn{}).Where(p.Fields{"uid": x.uid, "operation_id": x.operation, "lease_id": x.lease}).
			Updates(p.Fields{"question": t.Question, "answer": answer, "tools_used": strings.Join(t.Tools, ","), "action_id": t.Action.GetActionId(),
				"created_at": t.CreatedAt, "expires_at": 0, "lease_id": "", "memory_revision": revision})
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
	return s.ask(ctx, r, nil)
}

func (s *Service) AskAssistantStream(r *assistantpb.AssistantRequest, stream grpc.ServerStreamingServer[assistantpb.AssistantUpdate]) error {
	t, err := s.ask(stream.Context(), r, stream)
	if err != nil {
		return err
	}
	return stream.Send(&assistantpb.AssistantUpdate{Body: &assistantpb.AssistantUpdate_FinalTurn{FinalTurn: t}})
}

func isControl(r *assistantpb.AssistantRequest, intent personal.Intent) bool {
	return r.ReanswerOf == "" && (intent.Clarify || len(intent.Forget) > 0 && len(intent.Facts) == 0)
}

func (s *Service) ask(ctx context.Context, r *assistantpb.AssistantRequest, stream grpc.ServerStreamingServer[assistantpb.AssistantUpdate]) (*assistantpb.AssistantTurn, error) {
	reuseQuestion := r.GetReanswerOf() != "" && r.GetText() == ""
	if !p.ValidID(r.GetThreadId()) || !p.ValidID(r.OperationId) || !reuseQuestion && !p.ValidText(r.Text, 4096) ||
		r.ReanswerOf != "" && (!p.ValidID(r.ReanswerOf) || r.ReanswerOf == r.OperationId) || len(r.ExcludedMemories) > 0 {
		return nil, p.Invalid
	}
	if r.TimeZone == "" {
		r.TimeZone = "Asia/Shanghai"
	}
	loc, err := schedule.Zone(r.TimeZone)
	if err != nil {
		return nil, err
	}
	if done, err := s.replay(ctx, r); err != nil || done != nil {
		return done, err
	}
	intent := personal.Analyze(r.Text)
	if r.ReanswerOf == "" && len(intent.Forget) > 0 {
		if err := s.invalidate(ctx, r, intent.Forget); err != nil {
			return nil, err
		}
	}
	control := isControl(r, intent)
	c := &configcenterpb.ModelConfig{Settings: modelconfig.Defaults()}
	if !control {
		if err = s.acquire(); err != nil {
			return nil, err
		}
		defer s.release()
		if c, err = s.settings(ctx, false); err != nil {
			return nil, err
		}
	}
	x, replay, err := s.reserve(ctx, r, c.Settings, intent, loc)
	if err != nil {
		return nil, err
	}
	if replay {
		done, err := s.replay(ctx, r)
		if err == nil && done == nil {
			return nil, p.Missing
		}
		return done, err
	}
	committed := false
	defer func() {
		if !committed {
			s.abandon(ctx, x)
		}
	}()
	var emit emitUpdate
	if stream != nil {
		if err = stream.SetHeader(metadata.Pairs("x-qingbook-ai-version", strconv.FormatInt(x.policy.Version, 10))); err != nil {
			return nil, err
		}
		emit = stream.Send
	}
	work, stop := context.WithTimeout(ctx, time.Duration(c.Settings.TimeoutMs)*time.Millisecond)
	defer stop()
	var turn *assistantpb.AssistantTurn
	var links []memoryLink
	if !control && x.search.Notice == "" {
		if err = emit.stage("thinking"); err != nil {
			return nil, err
		}
	}
	if control {
		// A deterministic privacy command is available even with no model.
		answer := "已停止使用对应的长期偏好。历史对话仍可回看。"
		if intent.Clarify {
			answer = "请说明需要忘记或更正的具体偏好。"
		}
		if !x.policy.Enabled {
			answer = "个人 AI 授权已关闭，当前不会使用或保存长期偏好。"
		}
		turn = &assistantpb.AssistantTurn{ThreadId: x.thread, OperationId: x.operation, Question: r.Text, Answer: answer}
	} else if x.lookup() {
		turn, err = s.lookupHistory(work, c, r, loc, x, emit)
		if err != nil {
			return nil, err
		}
	} else {
		frame, err := s.newFrame(work, r, c.Settings, loc, x)
		if err != nil {
			return nil, err
		}
		turn, err = s.converseStream(work, c, r, loc, frame, func(check context.Context) error {
			x.sources = frame.summarySources()
			x.usesHistory = x.usesHistory || frame.usedTurns > 0 || len(x.sources) > 0
			_, _, err := x.validate(s.DB.WithContext(check), false, frame.links())
			return err
		}, emit)
		if err != nil {
			return nil, err
		}
		links = frame.links()
		// Classify only accepted ordinary answers, outside the commit lock.
		x.questionSafe = x.contextEnabled && x.before == 0 && !r.AllowCalendarRead && len(links) == 0 &&
			!x.intent.Extract && len(x.intent.Facts) == 0 && turn.Action == nil && len(turn.Tools) == 0 &&
			historySafe(turn.Question)
		x.answerSafe = x.questionSafe && frame.safeBackground() && historySafe(turn.Answer)
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if err = s.commit(ctx, x, turn, links); err != nil {
		return nil, err
	}
	committed = true
	if x.search.Scope != "" {
		p.Count("ai_history_completed")
		p.Add("ai_history_cited", len(x.card.Use))
	}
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
		for _, name := range strings.Split(row.ToolsUsed, ",") {
			switch name {
			case "current_time", "check_availability", "prepare_schedule":
				t.Tools = append(t.Tools, name)
			}
		}
	}
	if row.Proposal != nil && row.Proposal.ActionKind == "create_schedule" {
		t.Action = row.Proposal.view()
		if err := fillAction(t.Action, row.Proposal.Draft, row.Proposal.ClaimUntil); err != nil {
			return nil, err
		}
	}
	return t, nil
}

func (s *Service) GetAssistantHistory(ctx context.Context, r *assistantpb.ThreadQuery) (*assistantpb.AssistantHistory, error) {
	at, id, err := p.ParseCursor(r.Cursor)
	if err != nil || !p.ValidID(r.ThreadId) || r.Limit < 0 || r.OperationId != "" && (!p.ValidID(r.OperationId) || r.Cursor != "" || r.Limit != 0) {
		return nil, p.Invalid
	}
	q := s.turns(ctx).Where(p.Eq(p.Col("assistant_turns", "thread_id"), r.ThreadId))
	if r.OperationId != "" {
		q = q.Where(p.Eq(p.Col("assistant_turns", "operation_id"), r.OperationId))
	}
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
	if err = restoreHistory(s.DB.WithContext(ctx), p.UID(ctx), rows[:min(limit, len(rows))]); err != nil {
		return nil, err
	}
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
			if err := memory.ClearThread(tx, uid, r.ThreadId); err != nil {
				return err
			}
			if err := clearReceipts(tx, uid, r.ThreadId); err != nil {
				return err
			}
			if err := tx.Where(key).Delete(&turnContext{}).Error; err != nil {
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
