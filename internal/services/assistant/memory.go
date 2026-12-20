package assistant

import (
	"context"
	"time"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	"qingbook/internal/services/assistant/memory"
	"qingbook/internal/services/assistant/personal"
	assistantpb "qingbook/internal/services/assistant/proto"
)

const usageNotice = "开启后，青书可以从你今后与个人助手的对话中记住稳定偏好，整理本次会话的早期内容。新会话可使用相关偏好，只有你明确要求查找时才会查阅符合条件的助手历史。问题、相关偏好和必要原文可能交给 AI 模型服务商提取或用于回答。你可以在对话中纠正或要求忘记。关闭后停止这些用途并清除自动记忆，原问答仍可回看。清空来源会话会使引用它的回答不可用。"

// VectorReader returns only immutable point IDs and similarity. Neither it
// nor the model decides which account or which version a request can use.
type VectorReader interface {
	Query(context.Context, string, int64, string) (map[string]float64, error)
}

type memoryServices struct {
	Vectors VectorReader
}

func (s *Service) GetPersonalAI(ctx context.Context, _ *commonpb.Empty) (*assistantpb.PersonalAI, error) {
	state, err := memory.Read(s.DB.WithContext(ctx), p.UID(ctx))
	if err != nil {
		return nil, err
	}
	out := &assistantpb.PersonalAI{Enabled: state.Enabled, Version: state.Version, UsageNotice: usageNotice, NoticeVersion: memory.NoticeVersion}
	if state.Enabled {
		out.AcceptedNoticeVersion = int32(state.Notice)
	}
	return out, nil
}

func (s *Service) SetPersonalAI(ctx context.Context, r *assistantpb.PersonalAISetting) (*assistantpb.PersonalAI, error) {
	if r == nil || r.ExpectedVersion < 0 || !p.ValidID(r.OperationId) {
		return nil, p.Invalid
	}
	if r.NoticeVersion < 0 || r.NoticeVersion > memory.NoticeVersion {
		return nil, p.Invalid
	}
	uid := p.UID(ctx)
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "personal_ai", r.OperationId, r, &commonpb.Empty{}, func() error {
			state, err := memory.Lock(tx, uid)
			if err != nil {
				return err
			}
			if state.Version != r.ExpectedVersion {
				return p.Conflict
			}
			notice := int(r.NoticeVersion)
			// A fresh enable uses the current usage notice. Resending an
			// unchanged switch must never upgrade a pre-existing grant.
			if state.Enabled == r.Enabled && (!r.Enabled || notice <= state.Notice) {
				return nil
			}
			if err = state.Consent(tx, r.Enabled, notice); err != nil {
				return err
			}
			return p.Emit(ctx, tx, p.Event{Kind: "assistant.authorization", Key: uid, Users: []string{uid}, Revision: state.Version})
		})
	})
	if err != nil {
		return nil, err
	}
	// An old enable receipt must never present an already-revoked grant.
	return s.GetPersonalAI(ctx, nil)
}

func (s *Service) recall(ctx context.Context, x *reservation, text string, limit int) ([]*assistantpb.Memory, error) {
	if !x.allow || !x.intent.Recall || x.intent.Skip || limit <= 0 {
		return nil, nil
	}
	start := time.Now()
	defer func() { p.Observe("ai_recall", time.Since(start)) }()
	// Skip the encoder altogether if this grant has no usable sources.
	// Only these database rows may supply prompt text, even if a vector
	// response contains an unknown point. Recheck chosen IDs before use.
	rows, err := x.policy.Facts(s.DB.WithContext(ctx))
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	var scores map[string]float64
	if s.Vectors != nil {
		work, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
		scores, err = s.Vectors.Query(work, x.uid, x.policy.Version, text)
		cancel()
		if err != nil {
			scores = nil
			p.Count("ai_vector_fallback")
		}
	}
	candidates := make([]personal.Candidate, 0, len(rows))
	byID := make(map[string]memory.Fact, len(rows))
	for _, f := range rows {
		byID[f.ID] = f
		candidates = append(candidates, personal.Candidate{Fact: personal.Fact{Key: f.Field, Topic: f.Topic, Text: f.Text},
			ID: f.ID, UpdatedAt: f.UpdatedAt, Similarity: scores[f.ID]})
	}
	ids := personal.Rank(text, x.intent, candidates, min(limit, 12))
	var out []*assistantpb.Memory
	for _, id := range ids {
		if f, found := byID[id]; found {
			out = append(out, &assistantpb.Memory{MemoryId: id, Version: f.Version, Text: f.Text})
			delete(byID, id)
		}
	}
	return out, nil
}

func dependencies(links []memoryLink) map[string]int64 {
	versions := make(map[string]int64, len(links))
	for _, link := range links {
		versions[link.ID] = link.Version
	}
	return versions
}

// saveLearning runs only inside the transaction for an accepted answer.
// A reanswer is not independent evidence. Failed and canceled turns never
// enqueue work. The source turn inherits the new fact's version for erasure.
func (x *reservation) saveLearning(ctx context.Context, tx *gorm.DB, state memory.Policy, t *assistantpb.AssistantTurn, links []memoryLink) ([]memoryLink, int64, error) {
	if x.lookup() {
		return nil, 0, nil // lookups never become context, evidence or learning jobs
	}
	rev := state.PlainRevision()
	if len(links) > 0 {
		rev = state.History
	}
	if x.intent.Clarify || len(x.intent.Forget) > 0 && len(x.intent.Facts) == 0 {
		return links, 0, nil // do not reintroduce suppressed input via short history
	}
	if !x.allow || x.before != 0 {
		// An edited reanswer or a retry from an earlier grant is never
		// evidence. Do not launder its personal input as ordinary history.
		if (x.before != 0 || state.Enabled) && (len(x.intent.Facts) > 0 || x.intent.Extract) && len(x.reused) == 0 {
			return links, 0, nil
		}
		return links, rev, nil
	}
	if len(x.intent.Facts) > 0 {
		rows, err := state.Save(tx, x.policy.Sequence, x.thread, x.operation, t.CreatedAt, x.intent.Facts)
		if err != nil {
			return nil, 0, err
		}
		if len(rows) != len(x.intent.Facts) {
			return links, 0, nil
		}
		for _, row := range rows {
			links = append(links, memoryLink{ID: row.ID, Version: row.Version})
		}
		return links, state.History, nil
	}
	if x.intent.Extract {
		// Quarantine the input until its evidence has been classified. A job
		// must still see the same completed turn, consent and session.
		if x.policy.Sequence <= state.LearnAfter {
			return links, 0, nil
		}
		return links, 0, memory.QueueLearning(tx, state, x.policy.Sequence, x.configVersion, x.thread, x.operation, p.Who(ctx).Session)
	}
	return links, rev, nil
}
