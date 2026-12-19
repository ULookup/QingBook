package receipt

var Models = []any{
	&ReadHead{},
	&ReadRange{},
	&ReaderSnapshot{},
}

type ReadHead struct {
	CID     string `gorm:"column:cid;type:varchar(80);not null;primaryKey"`
	UID     string `gorm:"column:uid;type:varchar(80);not null;primaryKey"`
	Epoch   int64  `gorm:"column:epoch;type:bigint;not null;primaryKey;autoIncrement:false"`
	Version int64  `gorm:"column:version;type:bigint;not null;default:0"`
}

func (ReadHead) TableName() string { return "read_heads" }

type ReadRange struct {
	CID      string `gorm:"column:cid;type:varchar(80);not null;primaryKey;uniqueIndex:ux_read_ranges_cid_end_seq_uid_epoch,priority:1"`
	UID      string `gorm:"column:uid;type:varchar(80);not null;primaryKey;uniqueIndex:ux_read_ranges_cid_end_seq_uid_epoch,priority:3"`
	Epoch    int64  `gorm:"column:epoch;type:bigint;not null;primaryKey;autoIncrement:false;uniqueIndex:ux_read_ranges_cid_end_seq_uid_epoch,priority:4"`
	StartSeq int64  `gorm:"column:start_seq;type:bigint;not null;primaryKey;autoIncrement:false"`
	EndSeq   int64  `gorm:"column:end_seq;type:bigint;not null;uniqueIndex:ux_read_ranges_cid_end_seq_uid_epoch,priority:2"`
}

func (ReadRange) TableName() string { return "read_ranges" }

type ReaderSnapshot struct {
	SnapshotID    string `gorm:"column:snapshot_id;type:varchar(80);primaryKey;uniqueIndex:ux_reader_snapshots_expires_at_snapshot_id,priority:2"`
	UID           string `gorm:"column:uid;type:varchar(80);not null"`
	MID           string `gorm:"column:mid;type:varchar(80);not null"`
	CID           string `gorm:"column:cid;type:varchar(80);not null"`
	Epoch         int64  `gorm:"column:epoch;type:bigint;not null"`
	MemberVersion int64  `gorm:"column:member_version;type:bigint;not null"`
	ExpiresAt     int64  `gorm:"column:expires_at;type:bigint;not null;uniqueIndex:ux_reader_snapshots_expires_at_snapshot_id,priority:1"`
	Readers       []byte `gorm:"column:readers;type:mediumblob;not null"`
}

func (ReaderSnapshot) TableName() string { return "reader_snapshots" }
