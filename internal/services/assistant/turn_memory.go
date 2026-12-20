package assistant

import (
	"context"
	"errors"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	assistantpb "qingbook/internal/services/assistant/proto"
)

// One row per completed turn, including empty recall. Missing rows identify
// legacy turns. Only IDs, versions and first transmission times are retained.
type TurnMemory struct {
	UID         string       `gorm:"column:uid;type:varchar(80);primaryKey;index:ix_turn_memory_thread,priority:1"`
	OperationID string       `gorm:"column:operation_id;type:varchar(80);primaryKey"`
	ThreadID    string       `gorm:"column:thread_id;type:varchar(80);not null;index:ix_turn_memory_thread,priority:2"`
	Links       []memoryLink `gorm:"column:links;type:mediumblob;serializer:json"`
}

func (TurnMemory) TableName() string { return "assistant_turn_memories" }

type memoryLink struct {
	ID         string
	Version    int64
	ProvidedAt int64 // zero means inherited through a prior answer, for exclusion only
}

func (s *Service) GetTurnMemories(ctx context.Context, r *assistantpb.TurnQuery) (*assistantpb.TurnMemories, error) {
	if !p.ValidID(r.GetThreadId()) || !p.ValidID(r.OperationId) {
		return nil, p.Invalid
	}
	var out *assistantpb.TurnMemories
	err := s.DB.Snapshot(ctx, func(tx *gorm.DB) error {
		var err error
		out, _, err = turnMemories(tx, p.UID(ctx), r.ThreadId, r.OperationId)
		return err
	})
	return out, err
}

// The same owner, thread and current memory versions govern both viewing
// and exclusion. No source body can be recovered from the association.
func turnMemories(tx *gorm.DB, uid, thread, operation string) (*assistantpb.TurnMemories, int64, error) {
	var row Turn
	err := tx.Select("uid", "operation_id", "question", "memory_revision", "created_at").
		Where(p.Fields{"uid": uid, "thread_id": thread, "operation_id": operation}).
		Where(p.Gt("created_at", 0)).Preload("Sources").Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, 0, p.Missing
	}
	if err != nil {
		return nil, 0, err
	}
	out := &assistantpb.TurnMemories{ThreadId: thread, OperationId: operation, Question: row.Question}
	switch {
	case row.Sources == nil:
		out.Status = "unrecorded"
	case row.MemoryRevision < 0:
		out.Status = "disabled"
	default:
		out.Status = "no_match"
		var ids []string
		for _, link := range row.Sources.Links {
			if link.ProvidedAt > 0 {
				ids = append(ids, link.ID)
			}
		}
		if len(ids) == 0 {
			break
		}
		out.Status = "outdated"
		var rows []Memory
		if err := tx.Where(p.Fields{"uid": uid, "memory_id": ids}).Find(&rows).Error; err != nil {
			return nil, 0, err
		}
		current := make(map[string]Memory, len(rows))
		for _, m := range rows {
			current[m.MemoryID] = m
		}
		for _, link := range row.Sources.Links {
			if m, ok := current[link.ID]; ok && m.Version == link.Version && link.ProvidedAt > 0 {
				out.Status = "provided"
				out.Memories = append(out.Memories, &assistantpb.ProvidedMemory{Memory: m.view(), ProvidedAt: link.ProvidedAt})
			}
		}
	}
	return out, row.CreatedAt, nil
}

func validateExclusions(turn *assistantpb.TurnMemories, refs []*assistantpb.MemoryRef) error {
	versions := make(map[string]int64, len(turn.Memories))
	for _, item := range turn.Memories {
		versions[item.Memory.MemoryId] = item.Memory.Version
	}
	for _, ref := range refs {
		if !p.ValidID(ref.GetMemoryId()) || ref.Version < 1 {
			return p.Invalid
		}
		if versions[ref.MemoryId] != ref.Version {
			return p.Conflict
		}
		delete(versions, ref.MemoryId)
	}
	return nil
}
