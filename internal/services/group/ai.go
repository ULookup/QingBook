package group

import (
	"context"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	grouppb "qingbook/internal/services/group/proto"
)

const aiNotice = "开启“AI授权”后，全体成员均可使用群内 AI。仅将本人可见且本次需要的文字交给模型供应商处理。摘要、问答和译文由服务端长期保存，仅生成者本人可查看和删除。关闭授权会停止新请求，保留有权查看的历史，已发送给供应商的内容无法收回。"

// The empty UID is the original group-wide row. Legacy per-user rows never
// authorize or prevent access. A policy change invalidates all in-flight work.
func readAI(q *gorm.DB, cid string, me *grouppb.Member) (*grouppb.GroupAI, error) {
	var policy AIPolicy
	if err := q.Where(p.Fields{"cid": cid, "uid": ""}).Limit(1).Find(&policy).Error; err != nil {
		return nil, err
	}
	return &grouppb.GroupAI{
		MembershipEpoch: me.MembershipEpoch, CanManage: me.Role == "owner" || me.Role == "admin", UsageNotice: aiNotice,
		GroupEnabled: policy.Enabled, GroupVersion: policy.Version,
		PersonalEnabled: policy.Enabled, PersonalVersion: policy.Version,
	}, nil
}

func groupPolicy(q *gorm.DB, cid, uid string, epoch int64) (*grouppb.GroupAI, error) {
	me, err := member(q, cid, uid)
	if err != nil {
		return nil, err
	}
	if me == nil {
		return nil, p.NotMember
	}
	if me.MembershipEpoch != epoch {
		return nil, p.Stale
	}
	return readAI(q, cid, me)
}

func (s *Service) GetGroupAI(ctx context.Context, r *commonpb.Scope) (*grouppb.GroupAI, error) {
	if !validGroupID(r.GetConversationId()) || r.MembershipEpoch < 1 {
		return nil, p.Invalid
	}
	var out *grouppb.GroupAI
	err := s.DB.Snapshot(ctx, func(tx *gorm.DB) error {
		var err error
		out, err = groupPolicy(tx, r.ConversationId, p.UID(ctx), r.MembershipEpoch)
		return err
	})
	return out, err
}

// SetMyGroupAI is read-only for old clients. Never acknowledge a personal
// opt-out when the group policy remains enabled, or vice versa.
func (s *Service) SetMyGroupAI(ctx context.Context, r *grouppb.AISetting) (*grouppb.GroupAI, error) {
	if !p.ValidID(r.GetOperationId()) || r.ExpectedVersion < 0 {
		return nil, p.Invalid
	}
	ai, err := s.GetGroupAI(ctx, &commonpb.Scope{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch})
	if err != nil {
		return nil, err
	}
	if ai.GroupEnabled != r.Enabled {
		return nil, p.Forbidden
	}
	if r.Enabled && r.GroupVersion != ai.GroupVersion {
		return nil, p.Conflict
	}
	return ai, nil
}

func (s *Service) SetGroupAI(ctx context.Context, r *grouppb.AISetting) (*grouppb.GroupAI, error) {
	if !validGroupID(r.GetConversationId()) || r.MembershipEpoch < 1 || r.ExpectedVersion < 0 {
		return nil, p.Invalid
	}
	cid, uid := r.ConversationId, p.UID(ctx)
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "group_ai", r.OperationId, r, &commonpb.Empty{}, func() error {
			// Membership changes acquire this same lock before changing roles.
			if _, err := activeGroup(p.Lock(tx), cid); err != nil {
				return err
			}
			ai, err := groupPolicy(tx, cid, uid, r.MembershipEpoch)
			if err != nil {
				return err
			}
			if !ai.CanManage {
				return p.Forbidden
			}
			if r.ExpectedVersion != ai.GroupVersion {
				return p.Conflict
			}
			if r.Enabled == ai.GroupEnabled {
				return nil
			}
			policy := AIPolicy{CID: cid, Enabled: r.Enabled, Version: ai.GroupVersion + 1}
			err = tx.Clauses(clause.OnConflict{
				Columns:   []clause.Column{{Name: "cid"}, {Name: "uid"}},
				DoUpdates: clause.AssignmentColumns([]string{"enabled", "version"}),
			}).Create(&policy).Error
			if err != nil {
				return err
			}
			return p.Emit(ctx, tx, p.Event{Kind: "group_ai.changed", CID: cid, Version: policy.Version, Revision: policy.Version, Users: []string{uid}})
		})
	})
	if err != nil {
		return nil, err
	}
	return s.GetGroupAI(ctx, &commonpb.Scope{ConversationId: cid, MembershipEpoch: r.MembershipEpoch})
}
