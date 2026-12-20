package group

import (
	"errors"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
)

// Separate tables preserve existing group, membership and legacy invitation
// schemas. Pending entry applications must never appear in ListGroups.
type EntryPolicy struct {
	CID        string `gorm:"column:cid;type:varchar(80);primaryKey"`
	EntryOnly  bool   `gorm:"column:entry_only;type:boolean;not null"`
	Generation int64  `gorm:"column:generation;type:bigint;not null"`
}

func (EntryPolicy) TableName() string { return "group_entry_policies" }

type JoinLink struct {
	LinkID   string `gorm:"column:link_id;type:varchar(80);primaryKey;index:ix_group_links,priority:3"`
	CID      string `gorm:"column:cid;type:varchar(80);not null;index:ix_group_links,priority:1"`
	Digest   string `gorm:"column:digest;type:char(64);not null;uniqueIndex"`
	Creator  string `gorm:"column:creator;type:varchar(80);not null"`
	Epoch    int64  `gorm:"column:epoch;type:bigint;not null"`
	Intro    string `gorm:"column:intro;type:text;not null"`
	Created  int64  `gorm:"column:created_ms;type:bigint;not null;autoCreateTime:false;index:ix_group_links,priority:2"`
	Expiry   int64  `gorm:"column:expiry;type:bigint;not null"`
	Version  int64  `gorm:"column:version;type:bigint;not null"`
	Status   string `gorm:"column:link_status;type:varchar(16);not null"`
	Requests int32  `gorm:"column:requests;type:int;not null"`
}

func (JoinLink) TableName() string { return "group_join_links" }

// EntryGrant is short-lived and account-bound. A reference cannot be used as
// a membership, as a reusable QR secret, or to authorize an approval.
type EntryGrant struct {
	Digest  string `gorm:"column:digest;type:char(64);primaryKey"`
	Applied string `gorm:"column:application_id;type:varchar(80);not null"`
	UID     string `gorm:"column:uid;type:varchar(80);not null"`
	Source  string `gorm:"column:source;type:varchar(80);not null"`
	Kind    string `gorm:"column:kind;type:varchar(16);not null"`
	Version int64  `gorm:"column:version;type:bigint;not null"`
	Expiry  int64  `gorm:"column:expiry;type:bigint;not null;index:ix_entry_grant_expiry"`
}

func (EntryGrant) TableName() string { return "group_entry_grants" }

type EntryApplication struct {
	ID       string `gorm:"column:application_id;type:varchar(80);primaryKey"`
	CID      string `gorm:"column:cid;type:varchar(80);not null;index:ix_entry_group_status,priority:1"`
	UID      string `gorm:"column:uid;type:varchar(80);not null;index:ix_entry_applicant,priority:1"`
	Source   string `gorm:"column:source;type:varchar(80);not null;index:ix_entry_source"`
	Kind     string `gorm:"column:kind;type:varchar(16);not null"`
	Version  int64  `gorm:"column:source_version;type:bigint;not null"`
	Activity string `gorm:"column:activity;type:varchar(80);not null"`
	Created  int64  `gorm:"column:created_ms;type:bigint;not null;autoCreateTime:false;index:ix_entry_group_status,priority:3;index:ix_entry_applicant,priority:2"`
	Expiry   int64  `gorm:"column:expiry;type:bigint;not null"`
	Status   string `gorm:"column:application_status;type:varchar(16);not null;index:ix_entry_group_status,priority:2"`
	Epoch    int64  `gorm:"column:approved_epoch;type:bigint;not null"`
}

func (EntryApplication) TableName() string { return "group_entry_applications" }

func policy(tx *gorm.DB, cid string) (EntryPolicy, error) {
	var row EntryPolicy
	err := tx.Where(p.Fields{"cid": cid}).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return EntryPolicy{CID: cid, Generation: 1}, nil
	}
	return row, err
}
func hasPending(tx *gorm.DB, cid, uid string) (bool, error) {
	var a EntryApplication
	err := tx.Where(p.Fields{"cid": cid, "uid": uid, "application_status": "pending"}).Where(p.Gt("expiry", p.Now())).Limit(1).Find(&a).Error
	return a.ID != "", err
}
