package space

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	calendarpb "qingbook/internal/services/calendar/proto"
	grouppb "qingbook/internal/services/group/proto"
	pb "qingbook/internal/services/space/proto"
)

func init() { Models = append(Models, &Recruitment{}) }

// The mapping is private. The public Post only contains the user's approved
// vocabulary. No group name, ID, locations or attendance data are projected.
type Recruitment struct {
	ID         string `gorm:"column:recruitment_id;type:varchar(80);primaryKey"`
	PostID     string `gorm:"column:post_id;type:varchar(80);not null;uniqueIndex"`
	CID        string `gorm:"column:cid;type:varchar(80);not null"`
	Owner      string `gorm:"column:owner_id;type:varchar(80);not null"`
	Epoch      int64  `gorm:"column:epoch;type:bigint;not null"`
	Generation int64  `gorm:"column:generation;type:bigint;not null"`
	Activity   string `gorm:"column:activity;type:varchar(80);not null"`
	Round      int64  `gorm:"column:activity_round;type:bigint;not null"`
	Deadline   int64  `gorm:"column:deadline;type:bigint;not null"`
	Status     string `gorm:"column:recruitment_status;type:varchar(16);not null"`
	Version    int64  `gorm:"column:version;type:bigint;not null"`
	Topic      string `gorm:"column:topic;type:varchar(24);not null"`
	Period     string `gorm:"column:period;type:varchar(24);not null"`
	Area       string `gorm:"column:area;type:varchar(24);not null"`
	Openings   int32  `gorm:"column:openings;type:int;not null"`
}

func (Recruitment) TableName() string { return "space_recruitments" }

var recruitmentTopics = map[string]string{"sport": "运动", "reading": "阅读", "study": "学习", "volunteer": "志愿服务", "hiking": "徒步", "music": "音乐", "other": "兴趣活动"}
var recruitmentAreas = map[string]string{"north": "北部", "south": "南部", "east": "东部", "west": "西部", "center": "中心区", "online": "线上", "city": "全市"}
var recruitmentTimes = map[string]string{"morning": "上午", "afternoon": "下午", "evening": "晚上", "weekend": "周末", "weekday": "工作日"}

const ownerHistoryNotice = "通过申请后，新成员将可查看本群保留的全部历史。请确认公开范围，敏感群建议另建招募群。"

func (row Recruitment) text() string {
	return fmt.Sprintf("【公开招募】%s · %s · %s，计划招募 %d 人。申请需经审批，入群后需自行报名。", recruitmentTopics[row.Topic], recruitmentAreas[row.Area], recruitmentTimes[row.Period], row.Openings)
}

func (row Recruitment) management() *pb.RecruitmentManagement {
	out := &pb.RecruitmentManagement{RecruitmentId: row.ID, Version: row.Version, Status: row.Status, Deadline: row.Deadline, PublicText: row.text(), HistoryNotice: ownerHistoryNotice}
	if row.Status == "draft" {
		out.DraftId = row.ID
	} else {
		out.PostId = row.PostID
	}
	if row.Deadline <= p.Now() && row.Status != "closed" {
		out.Status = "expired"
	}
	return out
}

func (s *Service) recruitmentAuthority(ctx context.Context, cid string, epoch int64) (*grouppb.OwnerGeneration, error) {
	if !p.ValidID(cid) || epoch < 1 {
		return nil, p.Invalid
	}
	return s.Group.GetRecruitmentAuthority(ctx, &commonpb.Scope{ConversationId: cid, MembershipEpoch: epoch})
}

func (s *Service) recruitmentRound(ctx context.Context, cid string, epoch int64, activity string, deadline int64) (int64, error) {
	a, err := s.Calendar.GetActivity(ctx, &calendarpb.ActivityQuery{ConversationId: cid, MembershipEpoch: epoch, ActivityId: activity})
	if err != nil {
		return 0, err
	}
	if a.Status != "active" || a.Round <= 0 || deadline <= p.Now() || deadline > a.GetAppointment().GetStartTime() || a.SignupDeadline > 0 && deadline > a.SignupDeadline {
		return 0, p.Conflict
	}
	return a.Round, nil
}

func recruitmentRecord(tx *gorm.DB, id, cid, owner string, epoch int64) (Recruitment, error) {
	var row Recruitment
	err := tx.Where(p.Fields{"recruitment_id": id, "cid": cid, "owner_id": owner, "epoch": epoch}).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return row, p.Missing
	}
	return row, err
}

func (s *Service) PrepareRecruitment(ctx context.Context, r *pb.RecruitmentDraft) (*pb.RecruitmentManagement, error) {
	f := r.PublicFields
	if f == nil || recruitmentTopics[f.Topic] == "" || recruitmentAreas[f.Area] == "" || recruitmentTimes[f.TimePeriod] == "" || f.Openings < 1 || f.Openings > 2000 || !p.ValidID(r.ActivityId) || r.Deadline < 1 {
		return nil, p.Invalid
	}
	auth, err := s.recruitmentAuthority(ctx, r.ConversationId, r.MembershipEpoch)
	if err != nil {
		return nil, err
	}
	ref := new(pb.RecruitmentManagement)
	uid := p.UID(ctx)
	round, err := s.recruitmentRound(ctx, r.ConversationId, r.MembershipEpoch, r.ActivityId, r.Deadline)
	if err != nil {
		return nil, err
	}
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "recruitment_draft", r.OperationId, r, ref, func() error {
			if err := p.TakeQuota(tx, "recruitment_draft:"+uid, time.Minute, 20); err != nil {
				return err
			}
			ref.RecruitmentId = p.ID("rc")
			return tx.Create(&Recruitment{ID: ref.RecruitmentId, PostID: p.ID("post-recruit"), CID: r.ConversationId, Owner: uid, Epoch: r.MembershipEpoch, Generation: auth.Generation, Activity: r.ActivityId, Round: round, Deadline: r.Deadline, Status: "draft", Version: 1, Topic: f.Topic, Area: f.Area, Period: f.TimePeriod, Openings: f.Openings}).Error
		})
	})
	if err != nil {
		return nil, err
	}
	row, err := recruitmentRecord(s.DB.WithContext(ctx), ref.RecruitmentId, r.ConversationId, uid, r.MembershipEpoch)
	if err != nil {
		return nil, err
	}
	return row.management(), nil
}

// Publication, the immutable source mapping and the public post projection
// commit atomically. An uncertain acknowledgement can never create two posts.
func (s *Service) PublishRecruitment(ctx context.Context, r *pb.RecruitmentPublish) (*pb.RecruitmentManagement, error) {
	if !r.AcknowledgeHistory || !p.ValidID(r.DraftId) || r.Version < 1 {
		return nil, p.Invalid
	}
	auth, err := s.recruitmentAuthority(ctx, r.ConversationId, r.MembershipEpoch)
	if err != nil {
		return nil, err
	}
	uid := p.UID(ctx)
	before, err := recruitmentRecord(s.DB.WithContext(ctx), r.DraftId, r.ConversationId, uid, r.MembershipEpoch)
	if err != nil {
		return nil, err
	}
	if before.Status == "draft" {
		round, err := s.recruitmentRound(ctx, before.CID, before.Epoch, before.Activity, before.Deadline)
		if err != nil {
			return nil, err
		}
		if before.Round != round || before.Generation != auth.Generation {
			return nil, p.Conflict
		}
	}
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "recruitment_publish", r.OperationId, r, &commonpb.Empty{}, func() error {
			row, err := recruitmentRecord(p.Lock(tx), r.DraftId, r.ConversationId, uid, r.MembershipEpoch)
			if err != nil {
				return err
			}
			now := p.Now()
			if row.Status != "draft" || row.Version != r.Version || row.Deadline <= now || row.Generation != auth.Generation {
				return p.Conflict
			}
			if err = p.TakeQuota(tx, "posts:"+uid, time.Minute, 60); err != nil {
				return err
			}
			if err = tx.Create(&Post{PostID: row.PostID, Author: uid, Visibility: "public", BodyText: row.text(), Version: 1, CreatedAt: now, UpdatedAt: now}).Error; err != nil {
				return err
			}
			if err = projectPost(ctx, tx, row.PostID, true); err != nil {
				return err
			}
			if err = tx.Model(&row).Updates(p.Fields{"recruitment_status": "open", "version": row.Version + 1}).Error; err != nil {
				return err
			}
			return recruitmentChanged(ctx, tx, row)
		})
	})
	if err != nil {
		return nil, err
	}
	row, err := recruitmentRecord(s.DB.WithContext(ctx), r.DraftId, r.ConversationId, uid, r.MembershipEpoch)
	if err != nil {
		return nil, err
	}
	return row.management(), nil
}

func recruitmentChanged(ctx context.Context, tx *gorm.DB, row Recruitment) error {
	events := []p.Event{{Kind: "recruitment.changed", Key: row.ID, Version: row.Version, Users: []string{row.Owner}}, {Kind: "space.changed", Key: row.PostID, Version: 1, Users: []string{row.Owner}}}
	for i := range events {
		events[i] = p.TraceEvent(ctx, events[i])
	}
	return p.EmitBatch(ctx, tx, events)
}

func (s *Service) CloseRecruitment(ctx context.Context, r *pb.RecruitmentClose) (*pb.RecruitmentManagement, error) {
	if !p.ValidID(r.RecruitmentId) || r.Version < 1 {
		return nil, p.Invalid
	}
	if _, err := s.recruitmentAuthority(ctx, r.ConversationId, r.MembershipEpoch); err != nil {
		return nil, err
	}
	uid := p.UID(ctx)
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "recruitment_close", r.OperationId, r, &commonpb.Empty{}, func() error {
			row, err := recruitmentRecord(p.Lock(tx), r.RecruitmentId, r.ConversationId, uid, r.MembershipEpoch)
			if err != nil {
				return err
			}
			if row.Status != "open" || row.Version != r.Version {
				return p.Conflict
			}
			if err = tx.Model(&row).Updates(p.Fields{"recruitment_status": "closed", "version": row.Version + 1}).Error; err != nil {
				return err
			}
			return recruitmentChanged(ctx, tx, row)
		})
	})
	if err != nil {
		return nil, err
	}
	row, err := recruitmentRecord(s.DB.WithContext(ctx), r.RecruitmentId, r.ConversationId, uid, r.MembershipEpoch)
	if err != nil {
		return nil, err
	}
	return row.management(), nil
}

func (s *Service) visibleRecruitment(ctx context.Context, r *pb.PostID) (Recruitment, error) {
	var row Recruitment
	post, err := s.GetPost(ctx, r)
	if err != nil {
		return row, err
	}
	if post.Visibility != "public" || post.RepostId != "" {
		return row, p.Missing
	}
	if err = s.DB.WithContext(ctx).Where(p.Fields{"post_id": r.PostId, "owner_id": post.AuthorId}).Limit(1).Find(&row).Error; err != nil {
		return row, err
	}
	if row.ID == "" {
		return row, p.Missing
	}
	// A direct edit or visibility cycle changes Post.version permanently.
	if post.Version != 1 || row.Deadline <= p.Now() {
		row.Status = "closed"
	}
	return row, nil
}

func (s *Service) CheckRecruitment(ctx context.Context, r *pb.PostID) (*pb.RecruitmentAccess, error) {
	row, err := s.visibleRecruitment(ctx, r)
	if err != nil {
		return nil, err
	}
	if row.Status != "open" {
		return nil, p.Missing
	}
	return &pb.RecruitmentAccess{ConversationId: row.CID, OwnerId: row.Owner, MembershipEpoch: row.Epoch, Generation: row.Generation, SourceVersion: row.Version, Deadline: row.Deadline, ActivityId: row.Activity, ActivityRound: row.Round}, nil
}

func (s *Service) GetRecruitment(ctx context.Context, r *pb.PostID) (*pb.Recruitment, error) {
	row, err := s.visibleRecruitment(ctx, r)
	if err != nil {
		return nil, err
	}
	closed := &pb.Recruitment{MyState: "closed"}
	if row.Status != "open" {
		return closed, nil
	}
	preview, err := s.Group.PreviewRecruitment(ctx, &grouppb.RecruitmentSource{PostId: row.PostID})
	if errors.Is(err, p.Missing) || errors.Is(err, p.NotMember) {
		return closed, nil
	}
	if err != nil {
		return nil, err
	}
	return &pb.Recruitment{PublicFields: &pb.RecruitmentFields{Topic: row.Topic, Area: row.Area, TimePeriod: row.Period, Openings: row.Openings}, Deadline: row.Deadline, MyState: preview.MyState, EntryRef: preview.EntryRef, SourceVersion: preview.SourceVersion, HistoryNotice: preview.HistoryNotice, RefExpiresAt: preview.RefExpiresAt}, nil
}
