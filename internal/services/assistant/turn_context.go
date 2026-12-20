package assistant

import (
	"encoding/json"
	"time"

	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant/memory"
	"qingbook/internal/services/assistant/personal"
	assistantpb "qingbook/internal/services/assistant/proto"
	configcenterpb "qingbook/internal/services/config-center/proto"
)

const (
	attemptKind        = "attempt"
	sourceKind         = "source"
	lookupKind         = "lookup"
	unavailableHistory = "相关历史已不可用。"
)

// This table never owns conversation text. Existing deployments only create
// missing tables. A missing row therefore also excludes pre-consent turns.
type turnContext struct {
	UID           string `gorm:"column:uid;type:varchar(80);primaryKey;index:ix_context_owner,priority:1;index:ix_context_thread,priority:1"`
	OperationID   string `gorm:"column:operation_id;type:varchar(80);primaryKey;index:ix_context_owner,priority:6;index:ix_context_thread,priority:4"`
	ThreadID      string `gorm:"column:thread_id;type:varchar(80);not null;index:ix_context_thread,priority:2"`
	CreatedAt     int64  `gorm:"column:created_at;not null;autoCreateTime:false;index:ix_context_owner,priority:5;index:ix_context_thread,priority:3"`
	Kind          string `gorm:"column:kind;type:varchar(12);not null;index:ix_context_owner,priority:2"`
	Epoch         int64  `gorm:"column:epoch;not null;index:ix_context_owner,priority:3"`
	History       int64  `gorm:"column:history_generation;not null;index:ix_context_owner,priority:4"`
	Notice        int    `gorm:"column:notice_version;not null"`
	AsOf          int64  `gorm:"column:as_of;not null"`
	Digest        string `gorm:"column:digest;type:char(64);not null"`
	Scope         string `gorm:"column:scope;type:varchar(16);not null"`
	ConfigVersion int64  `gorm:"column:config_version;not null"`
	AnswerSafe    bool   `gorm:"column:answer_safe;not null"`
	BodyBytes     int    `gorm:"column:body_bytes;not null"`
	RenderVersion int    `gorm:"column:render_version;not null"`
	Refs          []byte `gorm:"column:refs;type:mediumblob"`
}

func (turnContext) TableName() string { return "assistant_turn_context" }

type contextState struct {
	asOf                                     int64
	pinRecent                                bool
	contextEnabled, questionSafe, answerSafe bool
	search                                   historyIntent
	sources                                  []turnContext // union actually sent, including unselected evidence
	card                                     historyCard
}

func (x *reservation) lookup() bool { return x.search.Scope != "" || x.search.Notice != "" }

// A retry may narrow but cannot expand the first attempt's consent, cut-off,
// or model capabilities. The owner and thread are already locked by reserve.
func (x *reservation) beginContext(tx *gorm.DB, r *assistantpb.AssistantRequest, c *configcenterpb.ModelSettings, loc *time.Location, digest string, now int64, prior bool) error {
	var first turnContext
	if err := tx.Where(p.Fields{"uid": x.uid, "operation_id": x.operation}).Limit(1).Find(&first).Error; err != nil {
		return err
	}
	// Clarification-only controls do not call invalidate. They must not
	// claim the operation ID of an abandoned ordinary turn or lookup.
	if isControl(r, x.intent) {
		if first.OperationID != "" {
			return p.Duplicate
		}
		return nil
	}
	x.asOf = now
	retry := first.OperationID != ""
	if retry {
		if first.ThreadID != x.thread || first.Digest != digest {
			// A failed ordinary call can be retried after granting only
			// calendar access. No other argument or lookup may be changed.
			if first.Scope != "" || !r.AllowCalendarRead || r.ReanswerOf != "" {
				return p.Duplicate
			}
			original := proto.CloneOf(r)
			original.AllowCalendarRead = false
			if first.Digest != p.Digest(original) {
				return p.Duplicate
			}
		}
		if first.Kind != attemptKind || first.AsOf <= 0 {
			return obsolete
		}
		x.asOf = min(now, first.AsOf)
		// A retry may lose access to summaries without losing its original
		// cut-off for ordinary same-thread dialogue.
		x.pinRecent = first.Notice == memory.NoticeVersion
	}
	enabled := c.GetRollingSummary() && c.RecentTurns > 0 || c.GetHistorySearch() && c.ToolRounds > 0
	x.contextEnabled = enabled && x.policy.Enabled && x.policy.Notice == memory.NoticeVersion &&
		c.MemoryLimit > 0 && !personal.OptOut(r.Text) && len(x.intent.Forget) == 0
	if retry {
		x.contextEnabled = x.contextEnabled && first.Notice == memory.NoticeVersion && first.Epoch == x.policy.Version &&
			first.History == x.policy.History && first.ConfigVersion == c.Version
	} else if prior {
		x.contextEnabled = false
	}
	x.search = parseHistoryIntent(r.Text, x.asOf, loc)
	if x.search.Scope != "" {
		if !x.contextEnabled || x.before != 0 || !c.GetHistorySearch() || c.ToolRounds < 1 ||
			(x.search.Scope == "other_threads" && !c.GetHistoryCrossThread()) ||
			(x.search.Scope != "thread" && x.search.Scope != "other_threads") {
			x.search = historyIntent{Notice: "本次无法查找这部分助手历史。可以回到原会话查看，或在这里补充原文。"}
		} else {
			x.search.Plan = x.search.Plan && c.GetHistoryPlanning()
			x.usesHistory = true
		}
	}
	if retry && first.Scope != x.search.Scope {
		return obsolete
	}
	if x.search.Scope != "" {
		if err := p.TakeQuota(tx, "history:"+x.uid, time.Minute, 6); err != nil {
			return err
		}
	}
	if retry {
		return nil
	}
	first = turnContext{UID: x.uid, OperationID: x.operation, ThreadID: x.thread, Kind: attemptKind,
		Epoch: x.policy.Version, History: x.policy.History, AsOf: x.asOf, Digest: digest, ConfigVersion: c.Version, Scope: x.search.Scope}
	if x.contextEnabled {
		first.Notice = x.policy.Notice
	}
	return tx.Create(&first).Error
}

// Only revocable projections are stored for answers based on a lookup.
// The base row deliberately remains safe for old readers and rollbacks.
func (x *reservation) finishContext(tx *gorm.DB, t *assistantpb.AssistantTurn, state memory.Policy, revision int64, links []memoryLink) (string, error) {
	if x.asOf == 0 {
		return t.Answer, nil // deterministic privacy control
	}
	out := turnContext{UID: x.uid, ThreadID: x.thread, OperationID: x.operation, CreatedAt: t.CreatedAt,
		Epoch: x.policy.Version, History: x.policy.History, Notice: x.policy.Notice}
	answer := t.Answer
	pending := tx.Model(&turnContext{}).Where(p.Fields{"uid": x.uid, "operation_id": x.operation, "thread_id": x.thread, "kind": attemptKind})
	switch {
	case x.lookup() && len(x.card.Refs) > 0:
		raw, err := json.Marshal(x.card)
		if err != nil {
			return "", err
		}
		out.Kind, out.RenderVersion, out.Refs, out.Digest = lookupKind, historyRenderVersion, raw, p.Hash(raw)
		out.Scope = x.search.Scope
		answer = unavailableHistory
	case x.questionSafe &&
		state.History == x.policy.History && state.Notice == memory.NoticeVersion && revision == state.PlainRevision() &&
		len(links) == 0:
		out.Kind = sourceKind
		out.AnswerSafe = x.answerSafe
		out.BodyBytes = len(t.Question)
		if out.AnswerSafe {
			out.BodyBytes += len(answer)
		}
	default:
		return answer, pending.Delete(&turnContext{}).Error
	}
	res := pending.Select("*").Updates(&out)
	if res.Error != nil {
		return "", res.Error
	}
	if res.RowsAffected != 1 {
		return "", obsolete
	}
	return answer, nil
}

// Join all three identities. Only metadata crosses this boundary, including
// on the periodic revocation check. No conversation text is read here.
func verifiedSources(q *gorm.DB, uid string, ops []string) (map[string]turnContext, error) {
	if len(ops) == 0 {
		return nil, nil
	}
	a, b, c := turnContext{}.TableName(), Turn{}.TableName(), TurnMemory{}.TableName()
	identity := func(table string) []clause.Expression {
		return []clause.Expression{
			p.Eq(p.Col(a, "uid"), p.Col(table, "uid")),
			p.Eq(p.Col(a, "thread_id"), p.Col(table, "thread_id")),
			p.Eq(p.Col(a, "operation_id"), p.Col(table, "operation_id")),
		}
	}
	joins := []clause.Join{
		p.Join(clause.InnerJoin, Turn{}, append(identity(b), p.Eq(p.Col(a, "created_at"), p.Col(b, "created_at")))...),
		p.Join(clause.InnerJoin, TurnMemory{}, identity(c)...),
	}
	var columns []clause.Column
	for _, name := range []string{"uid", "thread_id", "operation_id", "created_at", "epoch", "history_generation", "notice_version", "answer_safe", "body_bytes"} {
		columns = append(columns, p.Col(a, name))
	}
	columns = append(columns, p.Col(b, "memory_revision"), p.Col(c, "links"))
	type projection struct {
		TurnContext    turnContext `gorm:"embedded"`
		MemoryRevision int64
		Links          []memoryLink `gorm:"serializer:json"`
	}
	var rows []projection
	err := q.Model(&turnContext{}).Clauses(clause.From{Joins: joins}, clause.Select{Columns: columns}).
		Where(p.Eq(p.Col(a, "uid"), uid)).Where(p.Eq(p.Col(a, "operation_id"), ops)).
		Where(p.Eq(p.Col(a, "kind"), sourceKind)).Where(p.Gt(p.Col(a, "created_at"), 0)).
		Where(p.Eq(p.Col(b, "calendar_read"), false)).Where(p.Eq(p.Col(b, "action_id"), "")).
		Where(p.Eq(p.Col(b, "tools_used"), "")).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	found := make(map[string]turnContext, len(rows))
	for _, row := range rows {
		item := row.TurnContext
		if row.MemoryRevision == -1-item.History && item.Epoch > 0 && item.Notice == memory.NoticeVersion && len(row.Links) == 0 {
			found[item.OperationID] = item
		}
	}
	return found, nil
}

func (x *reservation) sourceIndex(q *gorm.DB, operations []string) (map[string]turnContext, error) {
	if !x.contextEnabled {
		return nil, nil
	}
	idx, err := verifiedSources(q, x.uid, operations)
	for op, row := range idx {
		if row.Epoch != x.policy.Version || row.History != x.policy.History {
			delete(idx, op)
		}
	}
	return idx, err
}

func (x *reservation) checkContext(q *gorm.DB, state memory.Policy) error {
	if x.search.Scope == "" && len(x.sources) == 0 {
		return nil
	}
	if !x.contextEnabled || !state.Enabled || state.Notice != memory.NoticeVersion || state.History != x.policy.History {
		return obsolete
	}
	ids := make([]string, len(x.sources))
	for i, row := range x.sources {
		ids[i] = row.OperationID
	}
	idx, err := x.sourceIndex(q, ids)
	if err != nil {
		return err
	}
	for _, row := range x.sources {
		src, ok := idx[row.OperationID]
		if !ok || src.ThreadID != row.ThreadID || src.CreatedAt != row.CreatedAt || row.AnswerSafe && !src.AnswerSafe {
			return obsolete
		}
	}
	return nil
}
