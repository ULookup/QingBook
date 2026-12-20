package space

var Models = []any{
	&AIPolicy{},
	&FollowEdge{}, &FollowHead{},
	&Post{},
	&PostProjection{},
	&PublicInteraction{},
	&RecommendationExclusion{},
	&Interaction{},
	&Comment{},
	&Notification{},
	&NotificationMute{},
	&ContentReport{},
}

type AIPolicy struct {
	UID     string `gorm:"column:uid;type:varchar(80);primaryKey"`
	Enabled bool   `gorm:"column:enabled;type:boolean;not null;default:false"`
	Version int64  `gorm:"column:version;type:bigint;not null;default:0"`
}

func (AIPolicy) TableName() string { return "space_ai_policies" }

type Post struct {
	Viewer       *Interaction `gorm:"foreignKey:PostID;references:PostID;-:migration"`
	PostID       string       `gorm:"column:post_id;type:varchar(80);primaryKey;uniqueIndex:ux_posts_deleted_visibility_created_at_post_id,priority:4;uniqueIndex:ux_posts_author_deleted_created_at_post_id,priority:4;uniqueIndex:ux_posts_deleted_created_at_post_id,priority:3"`
	Author       string       `gorm:"column:author;type:varchar(80);not null;uniqueIndex:ux_posts_author_deleted_created_at_post_id,priority:1"`
	BodyText     string       `gorm:"column:body_text;type:text;not null"`
	Visibility   string       `gorm:"column:visibility;type:varchar(16);not null;uniqueIndex:ux_posts_deleted_visibility_created_at_post_id,priority:2"`
	ParentID     string       `gorm:"column:parent_id;type:varchar(80);not null"`
	Mentions     string       `gorm:"column:mentions;type:text;not null"`
	ImageKey     string       `gorm:"column:image_key;type:varchar(64);not null"`
	CreatedAt    int64        `gorm:"column:created_at;type:bigint;not null;autoCreateTime:false;uniqueIndex:ux_posts_deleted_visibility_created_at_post_id,priority:3;uniqueIndex:ux_posts_author_deleted_created_at_post_id,priority:3;uniqueIndex:ux_posts_deleted_created_at_post_id,priority:2"`
	UpdatedAt    int64        `gorm:"column:updated_at;type:bigint;not null;autoUpdateTime:false"`
	Version      int64        `gorm:"column:version;type:bigint;not null"`
	LikeCount    int64        `gorm:"column:like_count;type:bigint;not null;default:0"`
	CommentCount int64        `gorm:"column:comment_count;type:bigint;not null;default:0"`
	Deleted      bool         `gorm:"column:deleted;type:boolean;not null;default:false;uniqueIndex:ux_posts_deleted_visibility_created_at_post_id,priority:1;uniqueIndex:ux_posts_author_deleted_created_at_post_id,priority:2;uniqueIndex:ux_posts_deleted_created_at_post_id,priority:1"`
}

func (Post) TableName() string { return "posts" }

type Interaction struct {
	UID     string `gorm:"column:uid;type:varchar(80);not null;primaryKey;uniqueIndex:ux_post_interactions_uid_saved_at_post_id,priority:1"`
	PostID  string `gorm:"column:post_id;type:varchar(80);not null;primaryKey;uniqueIndex:ux_post_interactions_uid_saved_at_post_id,priority:3"`
	Liked   bool   `gorm:"column:liked;type:boolean;not null;default:false"`
	SavedAt int64  `gorm:"column:saved_at;type:bigint;not null;default:0;uniqueIndex:ux_post_interactions_uid_saved_at_post_id,priority:2"`
}

func (Interaction) TableName() string { return "post_interactions" }

type Comment struct {
	CommentID string `gorm:"column:comment_id;type:varchar(80);primaryKey;uniqueIndex:ux_post_comments_post_id_root_id_created_at_comment_id,priority:4"`
	PostID    string `gorm:"column:post_id;type:varchar(80);not null;uniqueIndex:ux_post_comments_post_id_root_id_created_at_comment_id,priority:1"`
	Author    string `gorm:"column:author;type:varchar(80);not null"`
	BodyText  string `gorm:"column:body_text;type:text;not null"`
	Mentions  string `gorm:"column:mentions;type:text;not null"`
	RootID    string `gorm:"column:root_id;type:varchar(80);not null;uniqueIndex:ux_post_comments_post_id_root_id_created_at_comment_id,priority:2"`
	ParentID  string `gorm:"column:parent_id;type:varchar(80);not null"`
	ReplyUID  string `gorm:"column:reply_uid;type:varchar(80);not null"`
	CreatedAt int64  `gorm:"column:created_at;type:bigint;not null;autoCreateTime:false;uniqueIndex:ux_post_comments_post_id_root_id_created_at_comment_id,priority:3"`
	Deleted   bool   `gorm:"column:deleted;type:boolean;not null;default:false"`
}

func (Comment) TableName() string { return "post_comments" }

type Notification struct {
	UID        string `gorm:"column:uid;type:varchar(80);not null;primaryKey;uniqueIndex:ux_notifications_uid_created_at_notice_id,priority:1;uniqueIndex:ux_notifications_uid_seen_created_at_notice_id,priority:1"`
	NoticeID   string `gorm:"column:notice_id;type:varchar(80);not null;primaryKey;uniqueIndex:ux_notifications_uid_created_at_notice_id,priority:3;uniqueIndex:ux_notifications_uid_seen_created_at_notice_id,priority:4"`
	NoticeKind string `gorm:"column:notice_kind;type:varchar(40);not null"`
	Actor      string `gorm:"column:actor;type:varchar(80);not null"`
	RefID      string `gorm:"column:ref_id;type:varchar(80);not null"`
	CommentID  string `gorm:"column:comment_id;type:varchar(80);not null"`
	CreatedAt  int64  `gorm:"column:created_at;type:bigint;not null;autoCreateTime:false;uniqueIndex:ux_notifications_uid_created_at_notice_id,priority:2;uniqueIndex:ux_notifications_uid_seen_created_at_notice_id,priority:3"`
	Version    int64  `gorm:"column:version;type:bigint;not null"`
	Seen       bool   `gorm:"column:seen;type:boolean;not null;default:false;uniqueIndex:ux_notifications_uid_seen_created_at_notice_id,priority:2"`
}

func (Notification) TableName() string { return "notifications" }

type NotificationMute struct {
	UID   string `gorm:"column:uid;type:varchar(80);not null;primaryKey"`
	Actor string `gorm:"column:actor;type:varchar(80);not null;primaryKey"`
}

func (NotificationMute) TableName() string { return "notification_mutes" }

type ContentReport struct {
	ReportID      string `gorm:"column:report_id;type:varchar(80);primaryKey;uniqueIndex:ux_content_reports_reporter_reported_at_report_id,priority:3;uniqueIndex:ux_content_reports_report_status_reported_at_report_id,priority:3"`
	Reporter      string `gorm:"column:reporter;type:varchar(80);not null;uniqueIndex:ux_content_reports_reporter_target_id_target_version,priority:1;uniqueIndex:ux_content_reports_reporter_reported_at_report_id,priority:1"`
	TargetType    string `gorm:"column:target_type;type:varchar(20);not null"`
	TargetID      string `gorm:"column:target_id;type:varchar(80);not null;uniqueIndex:ux_content_reports_reporter_target_id_target_version,priority:2"`
	TargetVersion int64  `gorm:"column:target_version;type:bigint;not null;uniqueIndex:ux_content_reports_reporter_target_id_target_version,priority:3"`
	TargetAuthor  string `gorm:"column:target_author;type:varchar(80);not null"`
	EvidenceText  string `gorm:"column:evidence_text;type:text;not null"`
	EvidenceImage string `gorm:"column:evidence_image;type:varchar(64);not null"`
	Reason        string `gorm:"column:reason;type:text;not null"`
	ReportedAt    int64  `gorm:"column:reported_at;type:bigint;not null;uniqueIndex:ux_content_reports_reporter_reported_at_report_id,priority:2;uniqueIndex:ux_content_reports_report_status_reported_at_report_id,priority:2"`
	ReportStatus  string `gorm:"column:report_status;type:varchar(20);not null;default:'pending';uniqueIndex:ux_content_reports_report_status_reported_at_report_id,priority:1"`
	ResultReason  string `gorm:"column:result_reason;type:varchar(2048);not null;default:''"`
	ResolvedAt    int64  `gorm:"column:resolved_at;type:bigint;not null;default:0"`
	Reviewer      string `gorm:"column:reviewer;type:varchar(80);not null;default:''"`
}

func (ContentReport) TableName() string { return "content_reports" }
