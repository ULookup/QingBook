package assistant

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
)

const (
	historyCandidates = 128
	historyBodyBytes  = 512 << 10
	historyWorkTime   = 500 * time.Millisecond
)

// Both tool calls work on the same bounded set. Read no old text until a
// complete, authorized search_history call has passed structural checks.
type historyPool struct {
	rows    []Turn
	index   map[string]turnContext
	partial bool
}

func (x *reservation) readHistoryPool(ctx context.Context, db *p.DB) (historyPool, error) {
	q := db.WithContext(ctx)
	if _, _, err := x.validate(q, false, nil); err != nil {
		return historyPool{}, err
	}
	query := q.Select("operation_id", "thread_id", "created_at", "body_bytes").
		Where(p.Fields{"uid": x.uid, "kind": sourceKind, "epoch": x.policy.Version,
			"history_generation": x.policy.History, "notice_version": x.policy.Notice}).
		Where(p.Gte("created_at", x.search.From)).Where(p.Lt("created_at", min(x.asOf, x.search.Until)))
	switch x.search.Scope {
	case "thread":
		query = query.Where(p.Fields{"thread_id": x.thread})
	case "other_threads":
		// Apply this exclusion after LIMIT so even one huge current
		// thread cannot force an unbounded scan of the owner's history.
	default:
		return historyPool{}, toolRejected
	}
	var meta []turnContext
	if err := query.Order(p.Desc("created_at")).Order(p.Desc("operation_id")).Limit(historyCandidates + 1).Find(&meta).Error; err != nil {
		return historyPool{}, err
	}
	pool := historyPool{partial: len(meta) > historyCandidates}
	var ops []string
	remaining := historyBodyBytes
	for _, row := range meta[:min(len(meta), historyCandidates)] {
		if x.search.Scope == "other_threads" && row.ThreadID == x.thread {
			continue
		}
		if row.BodyBytes <= 0 || row.BodyBytes > remaining {
			pool.partial = true
			break
		}
		remaining -= row.BodyBytes
		ops = append(ops, row.OperationID)
	}
	idx, err := x.sourceIndex(q, ops)
	if err != nil {
		return historyPool{}, err
	}
	if len(idx) != len(ops) {
		return historyPool{}, obsolete
	}
	pool.index = idx
	pool.rows, err = sourceBodies(q, x.uid, idx)
	if err != nil {
		return historyPool{}, err
	}
	if len(pool.rows) != len(ops) {
		return historyPool{}, obsolete
	}
	return pool, nil
}

// Select eligible columns only. Retrieval and history rendering share the
// same source validation. A page of 100 lookups has at most 800 references.
func sourceBodies(q *gorm.DB, uid string, idx map[string]turnContext) ([]Turn, error) {
	var questions, answers []string
	for id, src := range idx {
		if src.AnswerSafe {
			answers = append(answers, id)
		} else {
			questions = append(questions, id)
		}
	}
	rows := make([]Turn, 0, len(idx))
	for i, ops := range [][]string{questions, answers} {
		cols := []string{"thread_id", "operation_id", "created_at", "question"}
		if i == 1 {
			cols = append(cols, "answer")
		}
		for batch := range slices.Chunk(ops, historyCandidates) {
			var chunk []Turn
			if err := q.Select(cols).Where(p.Fields{"uid": uid, "operation_id": batch}).Find(&chunk).Error; err != nil {
				return nil, err
			}
			for _, row := range chunk {
				s := idx[row.OperationID]
				if s.ThreadID == row.ThreadID && s.CreatedAt == row.CreatedAt && len(row.Question)+len(row.Answer) == s.BodyBytes {
					rows = append(rows, row)
				}
			}
		}
	}
	return rows, nil
}

// Reconstruct only derived answers. Disabled inference or a new grant must
// not prohibit a user from reading their own retained, completed history.
func restoreHistory(q *gorm.DB, uid string, rows []Turn) error {
	var ops []string
	for _, row := range rows {
		if row.Answer == unavailableHistory && row.MemoryRevision == 0 {
			ops = append(ops, row.OperationID)
		}
	}
	if len(ops) == 0 {
		return nil
	}
	var saved []turnContext
	if err := q.Where(p.Fields{"uid": uid, "operation_id": ops, "kind": lookupKind, "render_version": historyRenderVersion}).Find(&saved).Error; err != nil {
		return err
	}
	cards := make(map[string]historyCard)
	lookups := make(map[string]turnContext)
	required := make(map[string]bool)
	var ids []string
	for _, entry := range saved {
		var card historyCard
		if len(entry.Refs) > 16<<10 || p.Hash(entry.Refs) != entry.Digest ||
			json.Unmarshal(entry.Refs, &card) != nil || len(card.Refs) == 0 || len(card.Refs) > maxHistoryHits {
			continue
		}
		cards[entry.OperationID] = card
		lookups[entry.OperationID] = entry
		for _, ref := range card.Refs {
			if !required[ref.OperationID] {
				ids = append(ids, ref.OperationID)
				required[ref.OperationID] = true
			}
		}
	}
	idx, err := verifiedSources(q, uid, ids)
	if err != nil {
		return err
	}
	originals, err := sourceBodies(q, uid, idx)
	if err != nil {
		return err
	}
	byOp := make(map[string]Turn, len(originals))
	for _, v := range originals {
		byOp[v.OperationID] = v
	}
	for i, row := range rows {
		lookup, ok := lookups[row.OperationID]
		if !ok || lookup.CreatedAt != row.CreatedAt || lookup.ThreadID != row.ThreadID {
			continue
		}
		card := cards[row.OperationID]
		if text, ok := card.restore(lookup, idx, byOp); ok {
			rows[i].Answer = text
		} else {
			p.Count("ai_history_reference_unavailable")
		}
	}
	return nil
}
