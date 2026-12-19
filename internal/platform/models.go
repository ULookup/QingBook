package platform

var sharedModels = []any{
	&CommandResult{},
	&Outbox{},
	&Quota{},
}

type CommandResult struct {
	CmdKey string `gorm:"column:cmd_key;type:char(64);primaryKey"`
	Digest string `gorm:"column:digest;type:char(64);not null"`
	Result []byte `gorm:"column:result;type:mediumblob"`
}

func (CommandResult) TableName() string { return "command_results" }

type Outbox struct {
	EventID     string `gorm:"column:event_id;type:varchar(80);primaryKey;uniqueIndex:ux_outbox_published_at_occurred_at_event_id,priority:3"`
	AggregateID string `gorm:"column:aggregate_id;type:varchar(80);not null"`
	OccurredAt  int64  `gorm:"column:occurred_at;type:bigint;not null;uniqueIndex:ux_outbox_published_at_occurred_at_event_id,priority:2"`
	Payload     []byte `gorm:"column:payload;type:mediumblob;not null"`
	LeaseUntil  int64  `gorm:"column:lease_until;type:bigint;not null;default:0"`
	LeaseOwner  string `gorm:"column:lease_owner;type:varchar(64);not null;default:''"`
	PublishedAt int64  `gorm:"column:published_at;type:bigint;not null;default:0;uniqueIndex:ux_outbox_published_at_occurred_at_event_id,priority:1"`
}

func (Outbox) TableName() string { return "outbox" }

type Quota struct {
	Bucket  string `gorm:"column:bucket;type:char(64);primaryKey;uniqueIndex:ux_quotas_until_ms_bucket,priority:2"`
	UntilMS int64  `gorm:"column:until_ms;type:bigint;not null;uniqueIndex:ux_quotas_until_ms_bucket,priority:1"`
	Used    int32  `gorm:"column:used;type:int;not null"`
}

func (Quota) TableName() string { return "quotas" }
