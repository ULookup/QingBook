package messagestore

// Per-conversation state lives on its timeline shard. Only an idempotent
// send can bind an upload to a committed message. Keys never reach the wire.
type ChatUpload struct {
	ID        string `gorm:"column:upload_id;type:varchar(80);primaryKey"`
	CID       string `gorm:"column:cid;type:varchar(80);not null;uniqueIndex:,composite:upload_send,priority:1;index:,composite:upload_files,priority:1"`
	Owner     string `gorm:"column:owner;type:varchar(80);not null;uniqueIndex:,composite:upload_send,priority:2"`
	ClientID  string `gorm:"column:client_id;type:varchar(80);not null;uniqueIndex:,composite:upload_send,priority:3"`
	Epoch     int64  `gorm:"column:epoch;type:bigint;not null"`
	ScanUntil int64  `gorm:"column:scan_until;type:bigint;not null"`
	Kind      string `gorm:"column:kind;type:varchar(12);not null;index:,composite:upload_files,priority:2"`
	Digest    string `gorm:"column:digest;type:char(64);not null"`
	Command   string `gorm:"column:request_digest;type:char(64);not null"`
	Name      string `gorm:"column:file_name;type:varchar(512);not null"`
	Size      int64  `gorm:"column:byte_size;type:bigint;not null"`
	Width     int32  `gorm:"column:width;type:int;not null"`
	Height    int32  `gorm:"column:height;type:int;not null"`
	State     string `gorm:"column:state;type:varchar(12);not null;index:,composite:upload_files,priority:3"`
	ExpiresAt int64  `gorm:"column:expires_at;type:bigint;not null;index"`
	MID       string `gorm:"column:mid;type:varchar(80);not null;index"`
	Seq       int64  `gorm:"column:seq;type:bigint;not null;index:,composite:upload_files,priority:4"`
	SentAt    int64  `gorm:"column:sent_at;type:bigint;not null"`
}

func (ChatUpload) TableName() string { return "chat_uploads" }

type ChatPart struct {
	ID        string `gorm:"column:upload_id;type:varchar(80);primaryKey"`
	Index     int32  `gorm:"column:part_index;type:int;primaryKey;autoIncrement:false"`
	CID       string `gorm:"column:cid;type:varchar(80);not null"`
	ObjectKey string `gorm:"column:object_key;type:char(64);not null"`
	Ready     bool   `gorm:"column:ready;not null"`
}

func (ChatPart) TableName() string { return "chat_parts" }

// The original timeline controls content, deletion and read receipts.
type ThreadReply struct {
	MID  string `gorm:"column:mid;type:varchar(80);primaryKey"`
	CID  string `gorm:"column:cid;type:varchar(80);not null;uniqueIndex:,composite:thread_page,priority:1"`
	Root string `gorm:"column:root;type:varchar(80);not null;uniqueIndex:,composite:thread_page,priority:2"`
	Seq  int64  `gorm:"column:seq;type:bigint;not null;uniqueIndex:,composite:thread_page,priority:3"`
}

func (ThreadReply) TableName() string { return "thread_replies" }
