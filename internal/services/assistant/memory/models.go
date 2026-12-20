// Package memory owns the personal consent, facts, evidence and work queues
// in the assistant database. No other business domain consumes these rows.
package memory

import "time"

const (
	Limit         = 200
	Lifetime      = 180 * 24 * time.Hour
	NoticeVersion = 2
)

// Version changes only on consent transitions. Sequence orders user statements
// accepted in distinct threads, independent of model or worker completion time.
type Policy struct {
	UID        string `gorm:"column:uid;type:varchar(80);primaryKey"`
	Enabled    bool   `gorm:"column:enabled;type:boolean;not null"`
	Version    int64  `gorm:"column:version;not null"`
	ChangedAt  int64  `gorm:"column:changed_at;not null"`
	Notice     int    `gorm:"column:notice;not null"`
	Sequence   int64  `gorm:"column:sequence_no;not null"`
	LearnAfter int64  `gorm:"column:learn_after;not null"`
	// History advances on consent changes and explicit forget/correction.
	// Ordinary user turns can mention a preference without becoming facts.
	History int64 `gorm:"column:history_generation;not null"`
	// Hashed category prefixes and sequence fences prevent out-of-order
	// extraction and corrections from resurrecting forgotten values.
	Cutoffs map[string]int64 `gorm:"column:cutoffs;type:mediumblob;serializer:json"`
}

func (Policy) TableName() string { return "assistant_personal_ai" }

// Reuse the existing signed revision column. A positive value identifies
// history with checked dependencies, zero withholds the entire turn and
// negative values denote ordinary, thread-local dialogue in this generation.
func (s Policy) PlainRevision() int64 { return -1 - s.History }

// A content change issues a fresh ID. The prior point and every answer that
// depends on the prior value then fail validation even before index deletion.
type Fact struct {
	ID        string `gorm:"column:fact_id;type:char(32);primaryKey"`
	UID       string `gorm:"column:uid;type:varchar(80);not null;uniqueIndex:ux_personal_field,priority:1"`
	Epoch     int64  `gorm:"column:epoch;not null;uniqueIndex:ux_personal_field,priority:2"`
	Field     string `gorm:"column:field_key;type:varchar(240);not null;uniqueIndex:ux_personal_field,priority:3"`
	Topic     string `gorm:"column:topic;type:varchar(40);not null"`
	Text      string `gorm:"column:body;type:text;not null"`
	Version   int64  `gorm:"column:version;not null"`
	LastSeq   int64  `gorm:"column:last_seq;not null"`
	UpdatedAt int64  `gorm:"column:updated_at;not null;autoUpdateTime:false"`
	ExpiresAt int64  `gorm:"column:expires_at;not null;index:ix_personal_expiry"`
}

func (Fact) TableName() string { return "assistant_memory_facts" }

// SourceTurn is a read-only projection of the existing Assistant table.
// Readers (including the index worker) verify completion without selecting
// conversation text. Only the Assistant Turn model owns schema migration.
type SourceTurn struct {
	UID        string `gorm:"column:uid;type:varchar(80);primaryKey"`
	Operation  string `gorm:"column:operation_id;type:varchar(80);primaryKey"`
	Thread     string `gorm:"column:thread_id;type:varchar(80);not null"`
	RecordedAt int64  `gorm:"column:created_at;not null"`
}

func (SourceTurn) TableName() string { return "assistant_turns" }

// Keep one reference per independent thread. No chat text is duplicated.
type Evidence struct {
	UID        string `gorm:"column:uid;type:varchar(80);primaryKey;index:ix_memory_evidence_thread,priority:1"`
	FactID     string `gorm:"column:fact_id;type:char(32);primaryKey"`
	Thread     string `gorm:"column:thread_id;type:varchar(80);primaryKey;index:ix_memory_evidence_thread,priority:2"`
	Operation  string `gorm:"column:operation_id;type:varchar(80);not null"`
	RecordedAt int64  `gorm:"column:recorded_at;not null;index:ix_memory_evidence_time"`
}

func (Evidence) TableName() string { return "assistant_memory_sources" }

// Jobs contain only opaque references. Each replica must claim a lease before
// external work, then verify it again in the transaction accepting the result.
type Job struct {
	ID            string `gorm:"column:job_id;type:varchar(64);primaryKey"`
	Kind          string `gorm:"column:kind;type:varchar(16);not null;index:ix_memory_due,priority:1"`
	UID           string `gorm:"column:uid;type:varchar(80);not null;index:ix_memory_owner,priority:1"`
	Epoch         int64  `gorm:"column:epoch;not null"`
	Sequence      int64  `gorm:"column:sequence_no;not null"`
	ConfigVersion int64  `gorm:"column:config_version;not null"`
	Thread        string `gorm:"column:thread_id;type:varchar(80);not null;index:ix_memory_owner,priority:2"`
	Operation     string `gorm:"column:operation_id;type:varchar(80);not null"`
	Origin        string `gorm:"column:origin_proof;type:char(64);not null"`
	Lease         string `gorm:"column:lease;type:varchar(64);not null"`
	Due           int64  `gorm:"column:due_at;not null;index:ix_memory_due,priority:2"`
	Attempts      int    `gorm:"column:attempts;not null"`
}

func (Job) TableName() string { return "assistant_memory_jobs" }

const (
	Learn  = "extract"
	Index  = "index"
	Remove = "delete"
)
