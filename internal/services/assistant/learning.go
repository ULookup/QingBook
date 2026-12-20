package assistant

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant/memory"
	"qingbook/internal/services/assistant/personal"
	authpb "qingbook/internal/services/auth/proto"
	"qingbook/internal/services/config-center/modelconfig"
)

// Only Assistant may read provider credentials. Its extraction loop has one
// outstanding call per replica and a separate daily account budget. The index
// worker has no model credentials and never receives conversation text.
func (s *Service) LearnOnce(ctx context.Context) error {
	job, err := memory.Claim(ctx, s.DB, memory.Learn)
	if err != nil || job == nil {
		return err
	}
	ctx = p.WithIdentity(ctx, p.Identity{UID: job.UID, Trace: p.Random(16)})
	err = s.learn(ctx, *job)
	if err == nil {
		return nil
	}
	if errors.Is(err, obsolete) || errors.Is(err, modelconfig.Disabled) ||
		errors.Is(err, p.Limited) || errors.Is(err, tooLarge) || p.Code(err) == "UNAUTHENTICATED" {
		p.Count("ai_memory_job_skipped")
		return job.Complete(s.DB.WithContext(ctx))
	}
	if retryErr := job.Retry(s.DB.WithContext(ctx)); retryErr != nil {
		return retryErr
	}
	return err
}

func checkJob(q *gorm.DB, job memory.Job, lock bool) (memory.Policy, error) {
	policy := memory.Read
	if lock {
		policy = memory.Lock
	}
	state, err := policy(q, job.UID)
	if err != nil {
		return state, err
	}
	if !state.Enabled || state.Version != job.Epoch || job.Sequence <= state.LearnAfter {
		return state, obsolete
	}
	if lock {
		q = p.Lock(q)
	}
	ok, err := job.Live(q)
	if err != nil {
		return state, err
	}
	if !ok {
		return state, obsolete
	}
	return state, nil
}

func (s *Service) learn(ctx context.Context, j memory.Job) error {
	work, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	db := s.DB.WithContext(work)
	if _, err := checkJob(db, j, false); err != nil {
		return err
	}
	key := p.Fields{"uid": j.UID, "operation_id": j.Operation, "thread_id": j.Thread}
	var turn Turn
	err := db.Select("question", "created_at").Where(key).Where(p.Fields{"memory_revision": 0}).
		Where(p.Gt("created_at", p.Now()-(24*time.Hour).Milliseconds())).Take(&turn).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return obsolete
	}
	if err != nil {
		return err
	}
	if !personal.Analyze(turn.Question).Extract {
		return obsolete
	}
	cfg, err := s.settings(work, false)
	if err != nil {
		return err
	}
	if cfg.Settings.Version != j.ConfigVersion || cfg.Settings.MemoryLimit == 0 {
		return obsolete
	}
	input, err := jsonRequest(cfg.Settings, personal.ExtractionInstructions(turn.Question), struct {
		Text string `json:"text"`
	}{turn.Question})
	if err != nil {
		return err
	}
	input.MaxTokens = min(input.MaxTokens, 512)
	if !fits(input, cfg.Settings.ContextBytes) {
		return tooLarge
	}
	if err = s.DB.Write(work, func(tx *gorm.DB) error {
		return p.TakeQuota(tx, "personal-extract:"+j.UID, 24*time.Hour, 20)
	}); err != nil {
		return err
	}
	reply, err := s.generateChecked(work, cfg, input, func(check context.Context) error {
		if _, err := s.RPC.Auth.CheckLearningOrigin(check, &authpb.LearningOrigin{Digest: j.Origin}); err != nil {
			return err
		}
		_, err := checkJob(s.DB.WithContext(check), j, false)
		return err
	}, nil)
	if err != nil {
		return err
	}
	var proposed struct {
		Facts []personal.Extraction `json:"facts"`
	}
	if len(reply.Calls) != 0 || p.DecodeJSON(strings.NewReader(reply.Content), &proposed) != nil || len(proposed.Facts) > 3 {
		p.Count("ai_memory_rejected")
		return obsolete
	}
	plain, err := json.Marshal(proposed)
	if err != nil || strings.Contains(string(plain), cfg.ApiKey) {
		return obsolete
	}
	facts := personal.Validate(turn.Question, proposed.Facts)
	if len(facts) == 0 {
		return j.Complete(db)
	}
	return s.DB.Write(work, func(tx *gorm.DB) error {
		state, err := checkJob(tx, j, true)
		if err != nil {
			return err
		}
		var source TurnMemory
		if err = tx.Where(key).Take(&source).Error; err != nil {
			return err
		}
		saved, err := state.Save(tx, j.Sequence, j.Thread, j.Operation, turn.CreatedAt, facts)
		if err != nil {
			return err
		}
		// A partial extraction authorizes individual verified facts, never
		// the rest of the original question or its derived answer.
		whole := strings.Trim(strings.TrimSpace(turn.Question), "。！!；;")
		if len(saved) == 1 && len(facts) == 1 && facts[0].Text == whole {
			for _, row := range saved {
				source.Links = append(source.Links, memoryLink{ID: row.ID, Version: row.Version})
			}
			if err = tx.Model(&source).Select("links").Updates(&source).Error; err != nil {
				return err
			}
			res := tx.Model(&Turn{}).Where(key).Where(p.Fields{"created_at": turn.CreatedAt, "memory_revision": 0}).Update("memory_revision", state.History)
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return obsolete
			}
		}
		return j.Complete(tx)
	})
}
