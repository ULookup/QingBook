package friend

var Models = []any{
	&ContactPair{},
	&PrivateLabel{}, &PrivateGroup{}, &LabelMembership{},
	&ContactPolicy{},
	&GreetingReport{},
	&GreetingReportNotice{},
}

type ContactPair struct {
	Lo          string `gorm:"column:lo;type:varchar(80);not null;primaryKey;uniqueIndex:ux_contact_pairs_hi_lo,priority:2"`
	Hi          string `gorm:"column:hi;type:varchar(80);not null;primaryKey;uniqueIndex:ux_contact_pairs_hi_lo,priority:1"`
	CID         string `gorm:"column:cid;type:varchar(80);not null;uniqueIndex:ux_contact_pairs_cid;uniqueIndex:ux_contact_pairs_pending_save_cid,priority:2"`
	Version     int64  `gorm:"column:version;type:bigint;not null"`
	State       []byte `gorm:"column:state;type:mediumblob;not null"`
	PendingSave bool   `gorm:"column:pending_save;type:boolean;not null;default:false;uniqueIndex:ux_contact_pairs_pending_save_cid,priority:1"`
}

func (ContactPair) TableName() string { return "contact_pairs" }

type ContactPolicy struct {
	UID     string `gorm:"column:uid;type:varchar(80);primaryKey"`
	Enabled bool   `gorm:"column:enabled;type:boolean;not null;default:true"`
}

func (ContactPolicy) TableName() string { return "contact_policy" }

type GreetingReport struct {
	GreetingID string `gorm:"column:greeting_id;type:varchar(80);not null;primaryKey"`
	Reporter   string `gorm:"column:reporter;type:varchar(80);not null;primaryKey"`
	Reason     string `gorm:"column:reason;type:text;not null"`
	ReportedAt int64  `gorm:"column:reported_at;type:bigint;not null"`
}

func (GreetingReport) TableName() string { return "greeting_reports" }

type GreetingReportNotice struct {
	GreetingID string `gorm:"column:greeting_id;type:varchar(80);not null;primaryKey"`
	Reporter   string `gorm:"column:reporter;type:varchar(80);not null;primaryKey"`
}

func (GreetingReportNotice) TableName() string { return "greeting_report_notices" }
