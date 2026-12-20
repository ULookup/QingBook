package group

import (
	"cmp"
	"context"
	"slices"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	grouppb "qingbook/internal/services/group/proto"
)

func (s *Service) GetGroup(ctx context.Context, r *commonpb.ConversationID) (*grouppb.GroupInfo, error) {
	if !p.ValidID(r.ConversationId) {
		return nil, p.Invalid
	}
	// A stable version and member set are required for receipt pagination.
	var out *grouppb.GroupInfo
	err := s.DB.Snapshot(ctx, func(tx *gorm.DB) error {
		var err error
		out, err = groupInfo(tx, r.ConversationId, p.UID(ctx))
		return err
	})
	return out, err
}

func groupInfo(tx *gorm.DB, cid, uid string) (*grouppb.GroupInfo, error) {
	group, err := activeGroup(tx, cid)
	if err != nil {
		return nil, err
	}
	out := &grouppb.GroupInfo{ConversationId: cid, Name: group.Name, MemberVersion: group.Version, MemberCount: group.MemberCount}
	me, err := member(tx, cid, uid)
	if err != nil {
		return nil, err
	}
	if me == nil {
		req, err := request(tx, cid, uid)
		out.Invited, out.Applied = req == "invite", req == "apply"
		return out, err
	}
	rule, err := policy(tx, cid)
	if err != nil {
		return nil, err
	}
	out.EntryOnly = rule.EntryOnly
	out.Announcement = group.Announcement
	if out.Ai, err = readAI(tx, cid, me); err != nil {
		return nil, err
	}
	var members []Member
	if err := tx.Where(p.Fields{"cid": cid}).Order(p.Asc("uid")).Find(&members).Error; err != nil {
		return nil, err
	}
	for _, row := range members {
		out.Members = append(out.Members, row.view())
	}
	if me.Role != "member" {
		var requests []JoinRequest
		if err := tx.Where(p.Fields{"cid": cid}).Order(p.Asc("uid")).Find(&requests).Error; err != nil {
			return nil, err
		}
		for _, row := range requests {
			if row.Invited {
				out.Invitees = append(out.Invitees, row.UID)
			} else {
				out.Applicants = append(out.Applicants, row.UID)
			}
		}
	}
	return out, nil
}

func (s *Service) ListMemberships(ctx context.Context, _ *commonpb.Empty) (*commonpb.Grants, error) {
	var rows []membership
	if err := s.memberships(ctx).Order(p.Asc("group_members.cid")).Find(&rows).Error; err != nil {
		return nil, err
	}
	out := new(commonpb.Grants)
	for _, row := range rows {
		out.Grants = append(out.Grants, row.grant())
	}
	return out, nil
}

func (s *Service) ListGroups(ctx context.Context, _ *commonpb.Empty) (*grouppb.Groups, error) {
	uid := p.UID(ctx)
	key := p.Col("chat_groups", "cid")
	joins := clause.From{Joins: []clause.Join{
		p.Join(clause.LeftJoin, Member{}, p.Eq(p.Col("group_members", "cid"), key), p.Eq(p.Col("group_members", "uid"), uid)),
		p.Join(clause.LeftJoin, JoinRequest{}, p.Eq(p.Col("join_requests", "cid"), key), p.Eq(p.Col("join_requests", "uid"), uid)),
	}}
	var rows []struct {
		Member
		Name        string
		Version     int64
		MemberCount int32
		Invited     *bool
	}
	err := s.DB.WithContext(ctx).Model(&Group{}).Clauses(joins).
		Select("chat_groups.cid", "name", "version", "member_count", "epoch", "joined_seq", "member_role", "muted", "invited").
		Where(p.Fields{"dissolved": false}).
		Where(clause.Or(p.Ne(p.Col("group_members", "uid"), nil), p.Ne(p.Col("join_requests", "uid"), nil))).
		Order(p.Asc("chat_groups.cid")).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	out := new(grouppb.Groups)
	for _, row := range rows {
		v := &grouppb.GroupInfo{ConversationId: row.CID, Name: row.Name, MemberVersion: row.Version, MemberCount: row.MemberCount}
		if row.Epoch > 0 {
			row.UID = uid
			v.Members = []*grouppb.Member{row.Member.view()}
		}
		if row.Invited != nil {
			v.Invited, v.Applied = *row.Invited, !*row.Invited
		}
		out.Groups = append(out.Groups, v)
	}
	return out, nil
}

func (s *Service) GroupAudit(ctx context.Context, r *commonpb.Scope) (*grouppb.Audit, error) {
	out := new(grouppb.Audit)
	err := s.DB.Snapshot(ctx, func(tx *gorm.DB) error {
		m, err := member(tx, r.ConversationId, p.UID(ctx))
		if err != nil {
			return err
		}
		if m == nil || m.Role == "member" {
			return p.Forbidden
		}
		if m.MembershipEpoch != r.MembershipEpoch {
			return p.Stale
		}
		key := p.Fields{"cid": r.ConversationId}
		var committed []Audit
		var denied []Rejection
		if err := tx.Where(key).Order(p.Desc("version")).Limit(100).Find(&committed).Error; err != nil {
			return err
		}
		if err := tx.Where(key).Order(p.Desc("occurred_at")).Order(p.Desc("version")).Limit(100).Find(&denied).Error; err != nil {
			return err
		}
		for _, row := range committed {
			out.Items = append(out.Items, &grouppb.AuditItem{Action: row.ActionName, OperatorId: row.OperatorID, TargetId: row.TargetID, OccurredAt: row.OccurredAt, Version: row.Version, Result: "OK"})
		}
		for _, row := range denied {
			out.Items = append(out.Items, &grouppb.AuditItem{Action: row.ActionName, OperatorId: row.OperatorID, TargetId: row.TargetID, OccurredAt: row.OccurredAt, Version: row.Version, Result: row.ResultCode})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortStableFunc(out.Items, func(a, b *grouppb.AuditItem) int {
		return cmp.Or(cmp.Compare(b.OccurredAt, a.OccurredAt), cmp.Compare(b.Version, a.Version))
	})
	out.Items = out.Items[:min(len(out.Items), 100)]
	return out, nil
}
