package calendar

var Models = []any{
	&Owner{},
	&Entry{},
	&Participant{},
	&Plan{},
	&Poll{},
	&PollVoter{},
	&ActivityPolicy{}, &Ticket{}, &Report{}, &FeedbackResult{}, &Task{},
	&Weekly{}, &Occurrence{}, &WeeklyPreview{},
}

type Owner struct {
	UID string `gorm:"column:uid;type:varchar(80);primaryKey"`
}

func (Owner) TableName() string { return "calendar_owners" }

type Entry struct {
	// Joined only with an explicit user filter in entriesFor.
	Viewer          *Participant `gorm:"foreignKey:EntryID;references:EntryID;-:migration"`
	EntryID         string       `gorm:"column:entry_id;type:varchar(80);primaryKey;uniqueIndex:ux_calendar_entries_cid_entry_status_end_ms_entry_id,priority:4;uniqueIndex:ux_calendar_entries_entry_status_retry_at_entry_id,priority:3;uniqueIndex:ux_calendar_entries_start_ms_entry_id,priority:2"`
	CID             string       `gorm:"column:cid;type:varchar(80);not null;uniqueIndex:ux_calendar_entries_cid_entry_status_end_ms_entry_id,priority:1"`
	Organizer       string       `gorm:"column:organizer;type:varchar(80);not null"`
	OrganizerEpoch  int64        `gorm:"column:organizer_epoch;type:bigint;not null"`
	Version         int64        `gorm:"column:version;type:bigint;not null"`
	Title           string       `gorm:"column:title;type:varchar(512);not null"`
	StartMS         int64        `gorm:"column:start_ms;type:bigint;not null;uniqueIndex:ux_calendar_entries_start_ms_entry_id,priority:1"`
	EndMS           int64        `gorm:"column:end_ms;type:bigint;not null;uniqueIndex:ux_calendar_entries_cid_entry_status_end_ms_entry_id,priority:3"`
	ZoneName        string       `gorm:"column:zone_name;type:varchar(128);not null"`
	LocationText    string       `gorm:"column:location_text;type:text;not null"`
	DescriptionText string       `gorm:"column:description_text;type:text;not null"`
	PrevStart       int64        `gorm:"column:prev_start;type:bigint;not null;default:0"`
	PrevEnd         int64        `gorm:"column:prev_end;type:bigint;not null;default:0"`
	EntryStatus     string       `gorm:"column:entry_status;type:varchar(20);not null;uniqueIndex:ux_calendar_entries_cid_entry_status_end_ms_entry_id,priority:2;uniqueIndex:ux_calendar_entries_entry_status_retry_at_entry_id,priority:1"`
	CardMID         string       `gorm:"column:card_mid;type:varchar(80);not null;default:''"`
	PublishError    string       `gorm:"column:publish_error;type:varchar(48);not null;default:''"`
	RetryAt         int64        `gorm:"column:retry_at;type:bigint;not null;default:0;uniqueIndex:ux_calendar_entries_entry_status_retry_at_entry_id,priority:2"`
}

func (Entry) TableName() string { return "calendar_entries" }

type Participant struct {
	EntryID       string `gorm:"column:entry_id;type:varchar(80);not null;primaryKey;uniqueIndex:ux_participants_uid_active_entry_id,priority:3;uniqueIndex:ux_participants_active_due_at_entry_id_uid,priority:3"`
	UID           string `gorm:"column:uid;type:varchar(80);not null;primaryKey;uniqueIndex:ux_participants_uid_active_entry_id,priority:1;uniqueIndex:ux_participants_active_due_at_entry_id_uid,priority:4"`
	Epoch         int64  `gorm:"column:epoch;type:bigint;not null"`
	Version       int64  `gorm:"column:version;type:bigint;not null"`
	Active        bool   `gorm:"column:active;type:boolean;not null;uniqueIndex:ux_participants_uid_active_entry_id,priority:2;uniqueIndex:ux_participants_active_due_at_entry_id_uid,priority:1"`
	JoinedAt      int64  `gorm:"column:joined_at;type:bigint;not null"`
	JoinedVersion int64  `gorm:"column:joined_version;type:bigint;not null"`
	Remind        bool   `gorm:"column:remind;type:boolean;not null"`
	MinutesBefore int32  `gorm:"column:minutes_before;type:int;not null"`
	PrivateNote   string `gorm:"column:private_note;type:text;not null"`
	DueAt         int64  `gorm:"column:due_at;type:bigint;not null;default:0;uniqueIndex:ux_participants_active_due_at_entry_id_uid,priority:2"`
	LeaseUntil    int64  `gorm:"column:lease_until;type:bigint;not null;default:0"`
}

func (Participant) TableName() string { return "participants" }

// Plan is keyed by the caller's operation, including across devices. Draft
// is erased on expiry, cancellation or success. A receipt cannot recreate
// a draft or restore a revoked source.
type Plan struct {
	UID          string `gorm:"column:uid;type:varchar(80);primaryKey"`
	OperationID  string `gorm:"column:operation_id;type:varchar(80);primaryKey"`
	Digest       string `gorm:"column:digest;type:char(64);not null"`
	Origin       string `gorm:"column:origin;type:varchar(64);not null"`
	CID          string `gorm:"column:cid;type:varchar(80);not null;index:ix_plan_group,priority:1"`
	GroupVersion int64  `gorm:"column:group_version;type:bigint;not null;index:ix_plan_group,priority:3"`
	Epoch        int64  `gorm:"column:epoch;type:bigint;not null"`
	Kind         string `gorm:"column:kind;type:varchar(20);not null"`
	State        string `gorm:"column:state;type:varchar(20);not null;index:ix_plan_expiry,priority:1;index:ix_plan_group,priority:2"`
	Version      int64  `gorm:"column:version;type:bigint;not null"`
	ExpiresAt    int64  `gorm:"column:expires_at;type:bigint;not null;index:ix_plan_expiry,priority:2"`
	Draft        []byte `gorm:"column:draft;type:mediumblob"`
	Decision     string `gorm:"column:decision;type:varchar(64);not null"`
	ResultID     string `gorm:"column:result_id;type:varchar(80);not null"`
}

func (Plan) TableName() string { return "calendar_plans" }

type Poll struct {
	PollID     string `gorm:"column:poll_id;type:varchar(80);primaryKey;index:ix_poll_group,priority:3"`
	CID        string `gorm:"column:cid;type:varchar(80);not null;index:ix_poll_group,priority:1"`
	Organizer  string `gorm:"column:organizer;type:varchar(80);not null"`
	Epoch      int64  `gorm:"column:epoch;type:bigint;not null"`
	CreatedAt  int64  `gorm:"column:created_at;type:bigint;not null;autoCreateTime:false;index:ix_poll_group,priority:2"`
	Deadline   int64  `gorm:"column:deadline;type:bigint;not null"`
	Closed     bool   `gorm:"column:closed;type:boolean;not null"`
	ActivityID string `gorm:"column:activity_id;type:varchar(80);not null"`
	Details    []byte `gorm:"column:details;type:blob;not null"`
}

func (Poll) TableName() string { return "calendar_polls" }

// A row is an invitation. The six low bits encode the last vote. Zero
// without NoneAvailable is an unanswered invitation, including withdrawal.
type PollVoter struct {
	PollID        string `gorm:"column:poll_id;type:varchar(80);primaryKey;index:ix_voter_polls,priority:3"`
	UID           string `gorm:"column:uid;type:varchar(80);primaryKey;index:ix_voter_polls,priority:1"`
	Epoch         int64  `gorm:"column:epoch;type:bigint;not null;index:ix_voter_polls,priority:2"`
	Version       int64  `gorm:"column:version;type:bigint;not null"`
	Choices       int32  `gorm:"column:choices;type:int;not null"`
	NoneAvailable bool   `gorm:"column:none_available;type:boolean;not null"`
}

func (PollVoter) TableName() string { return "calendar_poll_voters" }
