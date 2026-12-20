package group

var Models = []any{
	&Group{},
	&Member{},
	&JoinRequest{},
	&Audit{},
	&Rejection{},
	&AIPolicy{},
	&AnnouncementRound{}, &AckTarget{},
	&EntryPolicy{}, &JoinLink{}, &EntryGrant{}, &EntryApplication{},
}

type Group struct {
	CID          string `gorm:"column:cid;type:varchar(80);primaryKey"`
	Name         string `gorm:"column:name;type:varchar(256);not null"`
	Announcement string `gorm:"column:announcement;type:text;not null"`
	Version      int64  `gorm:"column:version;type:bigint;not null"`
	MemberCount  int32  `gorm:"column:member_count;type:int;not null"`
	Dissolved    bool   `gorm:"column:dissolved;type:boolean;not null;default:false"`
}

func (Group) TableName() string { return "chat_groups" }

type Member struct {
	CID        string `gorm:"column:cid;type:varchar(80);not null;primaryKey;uniqueIndex:ux_group_members_uid_cid,priority:2"`
	UID        string `gorm:"column:uid;type:varchar(80);not null;primaryKey;uniqueIndex:ux_group_members_uid_cid,priority:1"`
	Epoch      int64  `gorm:"column:epoch;type:bigint;not null"`
	JoinedSeq  int64  `gorm:"column:joined_seq;type:bigint;not null"`
	MemberRole string `gorm:"column:member_role;type:varchar(16);not null"`
	Muted      bool   `gorm:"column:muted;type:boolean;not null;default:false"`
}

func (Member) TableName() string { return "group_members" }

type JoinRequest struct {
	CID     string `gorm:"column:cid;type:varchar(80);not null;primaryKey;uniqueIndex:ux_join_requests_uid_cid,priority:2"`
	UID     string `gorm:"column:uid;type:varchar(80);not null;primaryKey;uniqueIndex:ux_join_requests_uid_cid,priority:1"`
	Invited bool   `gorm:"column:invited;type:boolean;not null"`
}

func (JoinRequest) TableName() string { return "join_requests" }

type Audit struct {
	CID        string `gorm:"column:cid;type:varchar(80);not null;primaryKey"`
	Version    int64  `gorm:"column:version;type:bigint;not null;primaryKey;autoIncrement:false"`
	OperatorID string `gorm:"column:operator_id;type:varchar(80);not null"`
	TargetID   string `gorm:"column:target_id;type:varchar(80);not null"`
	ActionName string `gorm:"column:action_name;type:varchar(32);not null"`
	OccurredAt int64  `gorm:"column:occurred_at;type:bigint;not null"`
}

func (Audit) TableName() string { return "group_audit" }

type Rejection struct {
	AttemptID  string `gorm:"column:attempt_id;type:char(64);primaryKey;uniqueIndex:ux_group_rejections_cid_occurred_at_attempt_id,priority:3"`
	CID        string `gorm:"column:cid;type:varchar(80);not null;uniqueIndex:ux_group_rejections_cid_occurred_at_attempt_id,priority:1"`
	Version    int64  `gorm:"column:version;type:bigint;not null"`
	OperatorID string `gorm:"column:operator_id;type:varchar(80);not null"`
	TargetID   string `gorm:"column:target_id;type:varchar(80);not null"`
	ActionName string `gorm:"column:action_name;type:varchar(32);not null"`
	OccurredAt int64  `gorm:"column:occurred_at;type:bigint;not null;uniqueIndex:ux_group_rejections_cid_occurred_at_attempt_id,priority:2"`
	ResultCode string `gorm:"column:result_code;type:varchar(64);not null"`
}

func (Rejection) TableName() string { return "group_rejections" }

type AIPolicy struct {
	CID           string `gorm:"column:cid;type:varchar(80);not null;primaryKey"`
	UID           string `gorm:"column:uid;type:varchar(80);not null;primaryKey"`
	Epoch         int64  `gorm:"column:epoch;type:bigint;not null"`
	Enabled       bool   `gorm:"column:enabled;type:boolean;not null"`
	Version       int64  `gorm:"column:version;type:bigint;not null"`
	PolicyVersion int64  `gorm:"column:policy_version;type:bigint;not null"`
}

func (AIPolicy) TableName() string { return "group_ai_policy" }
