package assistant

var Models = []any{
	&Thread{},
	&Turn{},
	&TurnMemory{},
	&ExpressionDraft{},
	&AIResult{},
	&RequestState{},
	&Action{},
	&MemoryHead{},
	&Memory{},
	&CompletionHead{},
}

type Thread struct {
	UID        string `gorm:"column:uid;type:varchar(80);not null;primaryKey;uniqueIndex:ux_assistant_threads_uid_updated_at_thread_id,priority:1"`
	ThreadID   string `gorm:"column:thread_id;type:varchar(80);not null;primaryKey;uniqueIndex:ux_assistant_threads_uid_updated_at_thread_id,priority:3"`
	LeaseID    string `gorm:"column:lease_id;type:varchar(80);not null"`
	LeaseUntil int64  `gorm:"column:lease_until;type:bigint;not null"`
	UpdatedAt  int64  `gorm:"column:updated_at;type:bigint;not null;autoUpdateTime:false;uniqueIndex:ux_assistant_threads_uid_updated_at_thread_id,priority:2"`
}

func (Thread) TableName() string { return "assistant_threads" }

type Turn struct {
	Sources        *TurnMemory `gorm:"belongsTo:Sources;foreignKey:OperationID,UID;references:OperationID,UID;-:migration"`
	Proposal       *Action     `gorm:"belongsTo:Proposal;foreignKey:ActionID,UID;references:ActionID,UID;-:migration"`
	UID            string      `gorm:"column:uid;type:varchar(80);not null;primaryKey;uniqueIndex:ux_assistant_turns_uid_thread_id_created_at_operation_id,priority:1;uniqueIndex:ux_assistant_turns_expires_at_uid_operation_id,priority:2"`
	OperationID    string      `gorm:"column:operation_id;type:varchar(80);not null;primaryKey;uniqueIndex:ux_assistant_turns_uid_thread_id_created_at_operation_id,priority:4;uniqueIndex:ux_assistant_turns_expires_at_uid_operation_id,priority:3"`
	ThreadID       string      `gorm:"column:thread_id;type:varchar(80);not null;uniqueIndex:ux_assistant_turns_uid_thread_id_created_at_operation_id,priority:2"`
	Digest         string      `gorm:"column:digest;type:char(64);not null"`
	LeaseID        string      `gorm:"column:lease_id;type:varchar(80);not null"`
	Question       string      `gorm:"column:question;type:text;not null"`
	Answer         string      `gorm:"column:answer;type:mediumtext;not null"`
	ToolsUsed      string      `gorm:"column:tools_used;type:text;not null"`
	ActionID       string      `gorm:"column:action_id;type:varchar(80);not null"`
	CreatedAt      int64       `gorm:"column:created_at;type:bigint;not null;autoCreateTime:false;uniqueIndex:ux_assistant_turns_uid_thread_id_created_at_operation_id,priority:3"`
	ExpiresAt      int64       `gorm:"column:expires_at;type:bigint;not null;uniqueIndex:ux_assistant_turns_expires_at_uid_operation_id,priority:1"`
	MemoryRevision int64       `gorm:"column:memory_revision;type:bigint;not null"`
	CalendarRead   bool        `gorm:"column:calendar_read;type:boolean;not null"`
}

func (Turn) TableName() string { return "assistant_turns" }

type Action struct {
	ActionID       string `gorm:"column:action_id;type:varchar(80);primaryKey;uniqueIndex:ux_assistant_actions_uid_thread_id_action_id,priority:3;uniqueIndex:ux_assistant_actions_action_status_expires_at_action_id,priority:3"`
	UID            string `gorm:"column:uid;type:varchar(80);not null;uniqueIndex:ux_assistant_actions_uid_thread_id_action_id,priority:1"`
	ThreadID       string `gorm:"column:thread_id;type:varchar(80);not null;uniqueIndex:ux_assistant_actions_uid_thread_id_action_id,priority:2"`
	ActionKind     string `gorm:"column:action_kind;type:varchar(32);not null"`
	ActionStatus   string `gorm:"column:action_status;type:varchar(20);not null;uniqueIndex:ux_assistant_actions_action_status_expires_at_action_id,priority:1"`
	Version        int64  `gorm:"column:version;type:bigint;not null"`
	ExpiresAt      int64  `gorm:"column:expires_at;type:bigint;not null;uniqueIndex:ux_assistant_actions_action_status_expires_at_action_id,priority:2"`
	Draft          []byte `gorm:"column:draft;type:mediumblob"`
	ResultID       string `gorm:"column:result_id;type:varchar(80);not null;default:''"`
	AllowConflicts bool   `gorm:"column:allow_conflicts;type:boolean;not null;default:false"`
	ClaimUntil     int64  `gorm:"column:claim_until;type:bigint;not null;default:0"`
}

func (Action) TableName() string { return "assistant_actions" }

type MemoryHead struct {
	UID      string `gorm:"column:uid;type:varchar(80);primaryKey"`
	Revision int64  `gorm:"column:revision;type:bigint;not null;default:0"`
}

func (MemoryHead) TableName() string { return "memory_heads" }

type Memory struct {
	UID         string `gorm:"column:uid;type:varchar(80);not null;primaryKey;uniqueIndex:ux_memories_uid_content_hash,priority:1"`
	MemoryID    string `gorm:"column:memory_id;type:varchar(80);not null;primaryKey"`
	BodyText    string `gorm:"column:body_text;type:text;not null"`
	ContentHash string `gorm:"column:content_hash;type:char(64);not null;uniqueIndex:ux_memories_uid_content_hash,priority:2"`
	Version     int64  `gorm:"column:version;type:bigint;not null"`
	UpdatedAt   int64  `gorm:"column:updated_at;type:bigint;not null;autoUpdateTime:false"`
	Pinned      bool   `gorm:"column:pinned;type:boolean;not null"`
}

func (Memory) TableName() string { return "memories" }

type CompletionHead struct {
	DraftScope   string `gorm:"column:draft_scope;type:char(64);primaryKey;uniqueIndex:ux_completion_heads_updated_at_draft_scope,priority:2"`
	DraftVersion int64  `gorm:"column:draft_version;type:bigint;not null"`
	Cancelled    bool   `gorm:"column:cancelled;type:boolean;not null;default:false"`
	UpdatedAt    int64  `gorm:"column:updated_at;type:bigint;not null;autoUpdateTime:false;uniqueIndex:ux_completion_heads_updated_at_draft_scope,priority:1"`
}

func (CompletionHead) TableName() string { return "completion_heads" }

// Deleted records retain only an operation receipt to prevent replay. Scope
// binds either a group + membership epoch or a post + discussion root.
type AIResult struct {
	RecordID    string `gorm:"column:record_id;type:varchar(80);primaryKey;index:ix_ai_results_scope,priority:4"`
	UID         string `gorm:"column:uid;type:varchar(80);not null;uniqueIndex:ux_ai_results_operation,priority:1;index:ix_ai_results_scope,priority:1"`
	OperationID string `gorm:"column:operation_id;type:varchar(80);not null;uniqueIndex:ux_ai_results_operation,priority:2"`
	Digest      string `gorm:"column:digest;type:char(64);not null"`
	Scope       string `gorm:"column:scope;type:char(64);not null;index:ix_ai_results_scope,priority:2"`
	MessageID   string `gorm:"column:message_id;type:varchar(80);not null"`
	CreatedAt   int64  `gorm:"column:created_at;type:bigint;not null;autoCreateTime:false;index:ix_ai_results_scope,priority:3"`
	LeaseUntil  int64  `gorm:"column:lease_until;type:bigint;not null;index:ix_ai_results_lease"`
	Payload     []byte `gorm:"column:payload;type:mediumblob"`
}

func (AIResult) TableName() string { return "assistant_ai_results" }

// Keep request references for seven days. Store deadline offsets instead
// of a quote. Always render from the still-visible original message.
type RequestState struct {
	UID           string `gorm:"column:uid;type:varchar(80);primaryKey"`
	CID           string `gorm:"column:cid;type:varchar(80);primaryKey"`
	Epoch         int64  `gorm:"column:epoch;type:bigint;primaryKey;autoIncrement:false"`
	MID           string `gorm:"column:mid;type:varchar(80);primaryKey"`
	State         string `gorm:"column:state;type:varchar(16);not null"`
	DeadlineStart int    `gorm:"column:deadline_start;type:int;not null"`
	DeadlineEnd   int    `gorm:"column:deadline_end;type:int;not null"`
	Replied       bool   `gorm:"column:replied;type:boolean;not null"`
	Version       int64  `gorm:"column:version;type:bigint;not null"`
	ExpiresAt     int64  `gorm:"column:expires_at;type:bigint;not null;index:ix_assistant_requests_expiry"`
}

func (RequestState) TableName() string { return "assistant_requests" }
