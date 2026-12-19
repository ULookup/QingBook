package calendar

var Models = []any{
	&Owner{},
	&Entry{},
	&Participant{},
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
