package assistant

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
	ProvidedAt int64 // zero denotes an indirect dependency or source evidence
}
