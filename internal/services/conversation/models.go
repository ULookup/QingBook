package conversation

var Models = []any{
	&UserHead{},
	&UserChange{},
	&HiddenMessage{},
	&Setting{},
	&ProcessedEvent{},
	&ConversationIndex{},
	&Later{}, &Subscription{}, &ThreadAlert{},
}

type UserHead struct {
	UID      string `gorm:"column:uid;type:varchar(80);primaryKey"`
	Revision int64  `gorm:"column:revision;type:bigint;not null;default:0"`
}

func (UserHead) TableName() string { return "user_heads" }

type UserChange struct {
	UID      string `gorm:"column:uid;type:varchar(80);not null;primaryKey"`
	Revision int64  `gorm:"column:revision;type:bigint;not null;primaryKey;autoIncrement:false"`
	Payload  []byte `gorm:"column:payload;type:mediumblob;not null"`
}

func (UserChange) TableName() string { return "user_changes" }

type HiddenMessage struct {
	UID      string `gorm:"column:uid;type:varchar(80);not null;primaryKey;uniqueIndex:ux_hidden_messages_uid_cid_mid,priority:1;index:ix_hidden_uid_cid_revision,priority:1;index:ix_hidden_uid_cid_seq,priority:1"`
	MID      string `gorm:"column:mid;type:varchar(80);not null;primaryKey;uniqueIndex:ux_hidden_messages_uid_cid_mid,priority:3"`
	CID      string `gorm:"column:cid;type:varchar(80);not null;uniqueIndex:ux_hidden_messages_uid_cid_mid,priority:2;index:ix_hidden_uid_cid_revision,priority:2;index:ix_hidden_uid_cid_seq,priority:2"`
	Seq      int64  `gorm:"column:seq;type:bigint;not null;index:ix_hidden_uid_cid_seq,priority:3"`
	Revision int64  `gorm:"column:revision;type:bigint;not null;index:ix_hidden_uid_cid_revision,priority:3;index:ix_hidden_uid_cid_seq,priority:4"`
}

func (HiddenMessage) TableName() string { return "hidden_messages" }

type Setting struct {
	UID     string `gorm:"column:uid;type:varchar(80);not null;primaryKey"`
	CID     string `gorm:"column:cid;type:varchar(80);not null;primaryKey"`
	Epoch   int64  `gorm:"column:epoch;type:bigint;not null;primaryKey;autoIncrement:false"`
	Cleared int64  `gorm:"column:cleared;type:bigint;not null;default:0"`
	Pinned  bool   `gorm:"column:pinned;type:boolean;not null;default:false"`
	Muted   bool   `gorm:"column:muted;type:boolean;not null;default:false"`
	Hidden  bool   `gorm:"column:hidden;type:boolean;not null;default:false"`
}

func (Setting) TableName() string { return "settings" }

type ProcessedEvent struct {
	EventID string `gorm:"column:event_id;type:varchar(80);not null;primaryKey"`
	UID     string `gorm:"column:uid;type:varchar(80);not null;primaryKey"`
}

func (ProcessedEvent) TableName() string { return "processed_events" }

type ConversationIndex struct {
	CID string `gorm:"column:cid;type:varchar(80);primaryKey"`
	Seq int64  `gorm:"column:seq;type:bigint;not null;default:0"`
}

func (ConversationIndex) TableName() string { return "conversation_index" }
