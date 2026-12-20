package assistant

import (
	"context"
	"errors"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant/memory"
	assistantpb "qingbook/internal/services/assistant/proto"
)

// A learning attempt keeps its original position across timeouts. This
// prevents a retry from overwriting a later correction or opting itself into
// a new grant. Clearing a thread leaves only the hashed operation key.
type turnReceipt struct {
	ID       string `gorm:"column:receipt_id;type:char(64);primaryKey"`
	Scope    string `gorm:"column:thread_scope;type:char(64);not null;index:ix_turn_receipt_scope"`
	Digest   string `gorm:"column:digest;type:char(64);not null"`
	Epoch    int64  `gorm:"column:epoch;not null"`
	Sequence int64  `gorm:"column:sequence_no;not null"`
}

func (turnReceipt) TableName() string { return "assistant_turn_receipts" }

func receiptID(uid, op string) string { return p.CommandKey(uid, "turn", op) }

func receiptScope(uid, thread string) string { return p.CommandKey(uid, "thread", thread) }

// Writers hold the same owner lock as revocation, correction and erasure.
func readReceipt(tx *gorm.DB, uid, op, digest string) (turnReceipt, error) {
	var row turnReceipt
	if err := tx.Where(p.Fields{"receipt_id": receiptID(uid, op)}).Limit(1).Find(&row).Error; err != nil || row.ID == "" {
		return row, err
	}
	if row.Scope == "" {
		return row, p.Missing
	}
	if row.Digest != digest {
		return row, p.Duplicate
	}
	return row, nil
}

func recordReceipt(tx *gorm.DB, state memory.Policy, r *assistantpb.AssistantRequest, digest string, seq int64) error {
	return tx.Create(&turnReceipt{
		ID: receiptID(state.UID, r.OperationId), Scope: receiptScope(state.UID, r.ThreadId),
		Digest: digest, Epoch: state.Version, Sequence: seq,
	}).Error
}

// Apply the negative half of a correction before obtaining a model slot,
// fetching provider settings or spending quota. The replacement still has to
// go through a successful answer commit. Replays never erase a newer value.
func (s *Service) invalidate(ctx context.Context, r *assistantpb.AssistantRequest, forget []string) error {
	uid, digest := p.UID(ctx), p.Digest(r)
	return s.DB.Write(ctx, func(tx *gorm.DB) error {
		state, err := memory.Lock(tx, uid)
		if err != nil {
			return err
		}
		row, err := readReceipt(tx, uid, r.OperationId, digest)
		if err != nil || row.ID != "" {
			return err
		}
		var prev Turn
		if err = tx.Select("digest", "operation_id").Where(p.Fields{"uid": uid, "operation_id": r.OperationId}).Limit(1).Find(&prev).Error; err != nil {
			return err
		}
		if prev.OperationID != "" {
			if prev.Digest != digest {
				return p.Duplicate
			}
			return nil
		}
		var pending turnContext
		if err = tx.Select("digest", "operation_id").Where(p.Fields{"uid": uid, "operation_id": r.OperationId}).Limit(1).Find(&pending).Error; err != nil {
			return err
		}
		if pending.OperationID != "" && pending.Digest != digest {
			return p.Duplicate
		}
		if err = state.Start(tx, forget); err != nil {
			return err
		}
		return recordReceipt(tx, state, r, digest, state.Sequence)
	})
}

// A cleared operation cannot be sent back by an offline device as fresh
// input. Pages bound the working set even for very long conversations.
func clearReceipts(tx *gorm.DB, uid, thread string) error {
	if err := tx.Model(&turnReceipt{}).Where(p.Fields{"thread_scope": receiptScope(uid, thread)}).
		Updates(p.Fields{"thread_scope": "", "digest": "", "epoch": 0, "sequence_no": 0}).Error; err != nil {
		return err
	}
	// Abandonment removes the pending turn. Its original context boundary
	// must also become a tombstone before the context rows are removed.
	if err := clearOperationIDs(tx.Model(&turnContext{}).Where(p.Fields{"uid": uid, "thread_id": thread, "kind": attemptKind}), tx, uid); err != nil {
		return err
	}
	return clearOperationIDs(tx.Model(&Turn{}).Where(p.Fields{"uid": uid, "thread_id": thread}), tx, uid)
}

func clearOperationIDs(query, tx *gorm.DB, uid string) error {
	const batch = 256
	after := ""
	for {
		var ops []string
		if err := query.Session(&gorm.Session{}).
			Where(p.Gt("operation_id", after)).Order(p.Asc("operation_id")).Limit(batch).Pluck("operation_id", &ops).Error; err != nil {
			return err
		}
		if len(ops) == 0 {
			return nil
		}
		rows := make([]turnReceipt, len(ops))
		for i, op := range ops {
			rows[i].ID = receiptID(uid, op)
		}
		if err := p.InsertOnce(tx, &rows); err != nil || len(ops) < batch {
			return err
		}
		after = ops[len(ops)-1]
	}
}

// No inference slot or live model is necessary for reading a completed
// answer. Match all three identifiers as well as the original parameters.
func (s *Service) replay(ctx context.Context, r *assistantpb.AssistantRequest) (*assistantpb.AssistantTurn, error) {
	var row Turn
	err := s.turns(ctx).Where(p.Eq(p.Col("assistant_turns", "operation_id"), r.OperationId)).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if row.ThreadID != r.ThreadId || row.Digest != p.Digest(r) {
		return nil, p.Duplicate
	}
	rows := []Turn{row}
	if err = restoreHistory(s.DB.WithContext(ctx), p.UID(ctx), rows); err != nil {
		return nil, err
	}
	return rows[0].view()
}
