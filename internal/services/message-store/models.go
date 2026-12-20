package messagestore

var Models = []any{
	&ShardLayout{},
	&TimelineHead{},
	&Message{},
	&SendFailure{},
	&ConversationEvent{},
	&Reaction{},
	&ArchiveSegment{},
	&ChatUpload{},
	&ChatPart{},
	&ThreadReply{},
}

type TimelineHead struct {
	CID             string `gorm:"column:cid;type:varchar(80);primaryKey"`
	Seq             int64  `gorm:"column:seq;type:bigint;not null;default:0"`
	UpdatedAt       int64  `gorm:"column:updated_at;type:bigint;not null;default:0;autoUpdateTime:false"`
	MinAfter        int64  `gorm:"column:min_after;type:bigint;not null;default:0"`
	ArchivedThrough int64  `gorm:"column:archived_through;type:bigint;not null;default:0"`
	LastMutationSeq int64  `gorm:"column:last_mutation_seq;type:bigint;not null;default:0"`
}

func (TimelineHead) TableName() string { return "timeline_heads" }

type Message struct {
	// Let GORM include the physical table name in secondary index names.
	// SQLite requires them to be unique across the entire database.
	CID        string `gorm:"column:cid;type:varchar(80);not null;primaryKey;uniqueIndex:,composite:cid_sender_client_id,priority:1;uniqueIndex:,composite:cid_created_at_seq,priority:1"`
	Seq        int64  `gorm:"column:seq;type:bigint;not null;primaryKey;autoIncrement:false;uniqueIndex:,composite:cid_created_at_seq,priority:3"`
	MID        string `gorm:"column:mid;type:varchar(80);not null;uniqueIndex"`
	Sender     string `gorm:"column:sender;type:varchar(80);not null;uniqueIndex:,composite:cid_sender_client_id,priority:2"`
	ClientID   string `gorm:"column:client_id;type:varchar(80);not null;uniqueIndex:,composite:cid_sender_client_id,priority:3"`
	Digest     string `gorm:"column:digest;type:char(64);not null"`
	CreatedAt  int64  `gorm:"column:created_at;type:bigint;not null;autoCreateTime:false;uniqueIndex:,composite:cid_created_at_seq,priority:2"`
	MsgType    string `gorm:"column:msg_type;type:varchar(20);not null"`
	Body       []byte `gorm:"column:body;type:mediumblob"`
	SegmentKey string `gorm:"column:segment_key;type:char(64);not null;default:''"`
	Recalled   bool   `gorm:"column:recalled;type:boolean;not null;default:false"`
	StateSeq   int64  `gorm:"column:state_seq;type:bigint;not null"`
}

func (Message) TableName() string { return "messages" }

type ConversationEvent struct {
	CID       string `gorm:"column:cid;type:varchar(80);not null;primaryKey"`
	Seq       int64  `gorm:"column:seq;type:bigint;not null;primaryKey;autoIncrement:false"`
	EventType string `gorm:"column:event_type;type:varchar(20);not null"`
	MID       string `gorm:"column:mid;type:varchar(80);not null"`
	CreatedAt int64  `gorm:"column:created_at;type:bigint;not null;autoCreateTime:false"`
}

func (ConversationEvent) TableName() string { return "conversation_events" }

type Reaction struct {
	MID     string `gorm:"column:mid;type:varchar(80);not null;primaryKey"`
	UID     string `gorm:"column:uid;type:varchar(80);not null;primaryKey"`
	Emoji   string `gorm:"column:emoji;type:varchar(128);not null"`
	Version int64  `gorm:"column:version;type:bigint;not null"`
}

func (Reaction) TableName() string { return "reactions" }

type ArchiveSegment struct {
	CID        string `gorm:"column:cid;type:varchar(80);not null;primaryKey"`
	StartSeq   int64  `gorm:"column:start_seq;type:bigint;not null;primaryKey;autoIncrement:false"`
	EndSeq     int64  `gorm:"column:end_seq;type:bigint;not null"`
	ObjectKey  string `gorm:"column:object_key;type:char(64);not null"`
	ArchivedAt int64  `gorm:"column:archived_at;type:bigint;not null"`
}

func (ArchiveSegment) TableName() string { return "archive_segments" }
