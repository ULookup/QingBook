// Package recommendation ranks references to public, original Space posts.
// It owns ranking signals. Space owns access and explicit exclusions.
package recommendation

var Models = []any{&Feature{}, &Preference{}, &Snapshot{}}

// Inactive rows retain the revision fence against late creates or edits.
type Feature struct {
	PostID       string `gorm:"column:post_id;type:varchar(80);primaryKey;index:ix_recommendation_active_created_post,priority:3"`
	Revision     int64  `gorm:"column:revision;type:bigint;not null"`
	Version      int64  `gorm:"column:version;type:bigint;not null"`
	PublicSince  int64  `gorm:"column:public_since;type:bigint;not null"`
	Active       bool   `gorm:"column:active;type:boolean;not null;index:ix_recommendation_active_created_post,priority:1"`
	CreatedAt    int64  `gorm:"column:created_at;type:bigint;not null;autoCreateTime:false;index:ix_recommendation_active_created_post,priority:2"`
	Author       string `gorm:"column:author;type:varchar(80);not null"`
	LikeCount    int64  `gorm:"column:like_count;type:bigint;not null"`
	CommentCount int64  `gorm:"column:comment_count;type:bigint;not null"`
}

func (Feature) TableName() string { return "recommendation_features" }

// Only Space events modify the interaction revision and like/favorite state.
// Direct feedback writes touch disjoint columns, including on redelivery.
type Preference struct {
	UID               string `gorm:"column:uid;type:varchar(80);primaryKey"`
	PostID            string `gorm:"column:post_id;type:varchar(80);primaryKey"`
	Revision          int64  `gorm:"column:revision;type:bigint;not null"`
	Liked             bool   `gorm:"column:liked;type:boolean;not null"`
	Favorited         bool   `gorm:"column:favorited;type:boolean;not null"`
	SeenAt            int64  `gorm:"column:seen_at;type:bigint;not null"`
	OpenedAt          int64  `gorm:"column:opened_at;type:bigint;not null"`
	Hidden            bool   `gorm:"column:hidden;type:boolean;not null"`
	ExclusionRevision int64  `gorm:"column:exclusion_revision;type:bigint;not null"`
}

func (Preference) TableName() string { return "recommendation_preferences" }

type Snapshot struct {
	SnapshotID string `gorm:"column:snapshot_id;type:varchar(80);primaryKey"`
	UID        string `gorm:"column:uid;type:varchar(80);not null"`
	ExpiresAt  int64  `gorm:"column:expires_at;type:bigint;not null;index:ix_recommendation_expiry"`
	Candidates []byte `gorm:"column:candidates;type:blob;not null"`
}

func (Snapshot) TableName() string { return "recommendation_snapshots" }
