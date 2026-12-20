package calendar

// Keep these as companion tables. Startup migration creates missing tables
// without altering existing calendar entries, participants or reminder jobs.
type ActivityPolicy struct {
	EntryID  string `gorm:"column:entry_id;type:varchar(80);primaryKey"`
	Capacity int32  `gorm:"column:capacity;not null"`
	Deadline int64  `gorm:"column:deadline;not null"`
	Round    int64  `gorm:"column:round_no;not null"`
	LastNo   int64  `gorm:"column:last_no;not null"`
	Feedback bool   `gorm:"column:feedback;not null"`
}

func (ActivityPolicy) TableName() string { return "calendar_activity_policy" }

// Only pending or offered entries occupy a queue position. A monotone
// ticket number prevents a delayed withdrawal from deleting a fresh ticket.
type Ticket struct {
	EntryID   string `gorm:"column:entry_id;type:varchar(80);primaryKey"`
	UID       string `gorm:"column:uid;type:varchar(80);primaryKey"`
	CID       string `gorm:"column:cid;type:varchar(80);not null;index:ix_calendar_ticket_group"`
	Epoch     int64  `gorm:"column:epoch;not null"`
	TicketNo  int64  `gorm:"column:ticket_no;not null"`
	OfferID   string `gorm:"column:offer_id;type:varchar(80);not null;index:ix_calendar_ticket_offer"`
	ExpiresAt int64  `gorm:"column:expires_at;not null;index:ix_calendar_ticket_expiry"`
}

func (Ticket) TableName() string { return "calendar_waitlist" }

type Report struct {
	EntryID string `gorm:"column:entry_id;type:varchar(80);primaryKey"`
	UID     string `gorm:"column:uid;type:varchar(80);primaryKey"`
	Epoch   int64  `gorm:"column:epoch;not null"`
	Checked bool   `gorm:"column:checked;not null"`
	Answer  string `gorm:"column:answer;type:varchar(10);not null"`
	Version int64  `gorm:"column:version;not null"`
}

func (Report) TableName() string { return "calendar_self_reports" }

type FeedbackResult struct {
	EntryID  string `gorm:"column:entry_id;type:varchar(80);primaryKey"`
	Checkins int32  `gorm:"column:checkin_count;not null"`
	Yes      int32  `gorm:"column:yes_count;not null"`
	Unsure   int32  `gorm:"column:unsure_count;not null"`
	No       int32  `gorm:"column:no_count;not null"`
}

func (FeedbackResult) TableName() string { return "calendar_feedback_results" }

type Task struct {
	EntryID     string `gorm:"column:entry_id;type:varchar(80);primaryKey"`
	TaskID      string `gorm:"column:task_id;type:varchar(80);primaryKey"`
	CID         string `gorm:"column:cid;type:varchar(80);not null;index:ix_calendar_task_group"`
	Title       string `gorm:"column:title;type:varchar(512);not null"`
	Description string `gorm:"column:description;type:text;not null"`
	State       string `gorm:"column:state;type:varchar(16);not null"`
	Claimant    string `gorm:"column:claimant;type:varchar(80);not null"`
	Epoch       int64  `gorm:"column:epoch;not null"`
	Version     int64  `gorm:"column:version;not null"`
	Position    int32  `gorm:"column:position;not null"`
}

func (Task) TableName() string { return "calendar_tasks" }

type Weekly struct {
	ID      string `gorm:"column:series_id;type:varchar(80);primaryKey"`
	UID     string `gorm:"column:uid;type:varchar(80);not null"`
	Version int64  `gorm:"column:version;not null"`
}

func (Weekly) TableName() string { return "calendar_weekly" }

type Occurrence struct {
	EntryID  string `gorm:"column:entry_id;type:varchar(80);primaryKey"`
	SeriesID string `gorm:"column:series_id;type:varchar(80);not null;uniqueIndex:ux_calendar_weekly_ordinal"`
	Ordinal  int32  `gorm:"column:ordinal;not null;uniqueIndex:ux_calendar_weekly_ordinal"`
	Override bool   `gorm:"column:single_override;not null"`
}

func (Occurrence) TableName() string { return "calendar_occurrences" }

type WeeklyPreview struct {
	ConflictDigest string `gorm:"column:conflict_digest;type:char(64);not null"`
	UID            string `gorm:"column:uid;type:varchar(80);primaryKey"`
	ID             string `gorm:"column:preview_id;type:varchar(80);primaryKey"`
	ExpiresAt      int64  `gorm:"column:expires_at;not null;index:ix_calendar_weekly_expiry"`
	Data           []byte `gorm:"column:preview_data;type:mediumblob"`
	Committed      bool   `gorm:"column:committed;not null"`
	SeriesID       string `gorm:"column:series_id;type:varchar(80);not null"`
}

func (WeeklyPreview) TableName() string { return "calendar_weekly_previews" }
