package configcenter

var Models = []any{
	&ModelConfig{},
	&ConfigAudit{},
}

type ModelConfig struct {
	SlotID  int32  `gorm:"column:slot_id;type:int;primaryKey;autoIncrement:false"`
	Version int64  `gorm:"column:version;type:bigint;not null"`
	Enabled bool   `gorm:"column:enabled;type:boolean;not null"`
	Sealed  []byte `gorm:"column:sealed;type:mediumblob"`
}

func (ModelConfig) TableName() string { return "model_config" }

type ConfigAudit struct {
	Version    int64  `gorm:"column:version;type:bigint;primaryKey;autoIncrement:false"`
	ChangedAt  int64  `gorm:"column:changed_at;type:bigint;not null"`
	OperatorID string `gorm:"column:operator_id;type:varchar(80);not null"`
	Enabled    bool   `gorm:"column:enabled;type:boolean;not null"`
	Rotated    bool   `gorm:"column:rotated;type:boolean;not null"`
}

func (ConfigAudit) TableName() string { return "config_audit" }
