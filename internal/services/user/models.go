package user

var Models = []any{
	&Profile{},
	&Avatar{},
}

type Profile struct {
	UID     string `gorm:"column:uid;type:varchar(80);primaryKey"`
	Version int64  `gorm:"column:version;type:bigint;not null"`
	Payload []byte `gorm:"column:payload;type:mediumblob;not null"`
}

func (Profile) TableName() string { return "profiles" }

type Avatar struct {
	UID       string `gorm:"column:uid;type:varchar(80);not null;primaryKey"`
	AvatarID  string `gorm:"column:avatar_id;type:varchar(80);not null;primaryKey"`
	ObjectKey string `gorm:"column:object_key;type:char(64);not null"`
}

func (Avatar) TableName() string { return "avatars" }
