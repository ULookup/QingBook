package conversation

import (
	"context"
	"maps"
	"slices"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
)

// ProjectHeads publishes at most one high-water mark per conversation in a
// bounded relay / Kafka batch. All replicas take locks in the same CID order.
func (s *Service) ProjectHeads(ctx context.Context, heads map[string]int64) error {
	if len(heads) == 0 {
		return nil
	}
	ids := slices.Sorted(maps.Keys(heads))
	rows := make([]ConversationIndex, 0, len(ids))
	for _, id := range ids {
		rows = append(rows, ConversationIndex{CID: id, Seq: heads[id]})
	}
	start := time.Now()
	defer func() { p.Observe("conversation_projection_tx", time.Since(start)) }()
	return s.DB.Write(ctx, func(tx *gorm.DB) error {
		// Materialize missing rows before locking. This also acquires the
		// SQLite write lock before the read, where FOR UPDATE is unavailable.
		if err := p.InsertOnce(tx, &rows); err != nil {
			return err
		}
		if len(rows) == 1 {
			// The original two statements suffice for one hot conversation.
			row := rows[0]
			return tx.Model(&ConversationIndex{}).Where(p.Fields{"cid": row.CID}).
				Where(p.Lt("seq", row.Seq)).Update("seq", row.Seq).Error
		}
		var current []ConversationIndex
		if err := p.Lock(tx).Where(p.Fields{"cid": ids}).Order(p.Asc("cid")).Find(&current).Error; err != nil {
			return err
		}
		if len(current) != len(rows) {
			return p.Unavailable
		}
		// A replay can be older than an existing row. Keep these locks
		// through the bulk update to avoid racing another consumer.
		var advances []ConversationIndex
		for _, row := range current {
			if seq := heads[row.CID]; seq > row.Seq {
				advances = append(advances, ConversationIndex{CID: row.CID, Seq: seq})
			}
		}
		if len(advances) == 0 {
			return nil
		}
		return tx.Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "cid"}},
			DoUpdates: clause.AssignmentColumns([]string{"seq"}),
		}).Create(&advances).Error
	})
}
