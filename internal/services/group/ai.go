package group

import (
	"context"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	grouppb "qingbook/internal/services/group/proto"
)

// The group policy and the viewer's consent live under the same group row
// lock as membership changes. Both counters survive off/on transitions.
func readAI(q *gorm.DB, cid string, me *grouppb.Member) (*grouppb.GroupAI, error) {
	out := &grouppb.GroupAI{MembershipEpoch: me.MembershipEpoch}
	var epoch, bound int64
	var rows []AIPolicy
	err := q.Where(p.Fields{"cid": cid, "uid": []string{"", me.UserId}}).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		if row.UID == "" {
			out.GroupEnabled, out.GroupVersion = row.Enabled, row.Version
		} else {
			out.PersonalEnabled, out.PersonalVersion = row.Enabled, row.Version
			epoch, bound = row.Epoch, row.PolicyVersion
		}
	}
	if epoch != me.MembershipEpoch {
		out.PersonalVersion = 0
	}
	out.PersonalEnabled = out.PersonalEnabled && epoch == me.MembershipEpoch && out.GroupEnabled && bound == out.GroupVersion
	return out, nil
}

func (s *Service) GetGroupAI(ctx context.Context, r *commonpb.Scope) (*grouppb.GroupAI, error) {
	if !p.ValidID(r.ConversationId) || r.MembershipEpoch < 1 {
		return nil, p.Invalid
	}
	var out *grouppb.GroupAI
	err := s.DB.Snapshot(ctx, func(tx *gorm.DB) error {
		me, err := member(tx, r.ConversationId, p.UID(ctx))
		if err != nil {
			return err
		}
		if me == nil {
			return p.NotMember
		}
		if me.MembershipEpoch != r.MembershipEpoch {
			return p.Stale
		}
		out, err = readAI(tx, r.ConversationId, me)
		return err
	})
	return out, err
}

func (s *Service) SetGroupAI(ctx context.Context, r *grouppb.AISetting) (*grouppb.GroupAI, error) {
	return s.setAI(ctx, r, true)
}

func (s *Service) SetMyGroupAI(ctx context.Context, r *grouppb.AISetting) (*grouppb.GroupAI, error) {
	return s.setAI(ctx, r, false)
}

func (s *Service) setAI(ctx context.Context, r *grouppb.AISetting, group bool) (*grouppb.GroupAI, error) {
	cid, uid := r.ConversationId, p.UID(ctx)
	if !p.ValidID(cid) || r.MembershipEpoch < 1 || r.ExpectedVersion < 0 {
		return nil, p.Invalid
	}
	kind := "my_ai"
	if group {
		kind = "group_ai"
	}
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, kind, r.OperationId, r, &commonpb.Empty{}, func() error {
			if _, err := activeGroup(p.Lock(tx), cid); err != nil {
				return err
			}
			me, err := member(tx, cid, uid)
			if err != nil {
				return err
			}
			if me == nil {
				return p.NotMember
			}
			if me.MembershipEpoch != r.MembershipEpoch {
				return p.Stale
			}
			ai, err := readAI(tx, cid, me)
			if err != nil {
				return err
			}
			key, epoch, have, enabled := uid, me.MembershipEpoch, ai.PersonalVersion, ai.PersonalEnabled
			if group {
				if me.Role != "owner" {
					return p.Forbidden
				}
				key, epoch, have, enabled = "", 0, ai.GroupVersion, ai.GroupEnabled
			} else if r.Enabled {
				if !ai.GroupEnabled {
					return p.Forbidden
				}
				if r.GroupVersion != ai.GroupVersion {
					return p.Conflict
				}
			}
			if r.ExpectedVersion != have {
				return p.Conflict
			}
			if r.Enabled == enabled {
				return nil
			}
			policy := AIPolicy{CID: cid, UID: key, Epoch: epoch, Enabled: r.Enabled, Version: have + 1, PolicyVersion: ai.GroupVersion}
			err = tx.Clauses(clause.OnConflict{
				Columns:   []clause.Column{{Name: "cid"}, {Name: "uid"}},
				DoUpdates: clause.AssignmentColumns([]string{"epoch", "enabled", "version", "policy_version"}),
			}).Create(&policy).Error
			if err != nil {
				return err
			}
			return p.Emit(ctx, tx, p.Event{Kind: kind + ".changed", CID: cid, Version: have + 1, Users: []string{uid}})
		})
	})
	if err != nil {
		return nil, err
	}
	return s.GetGroupAI(ctx, &commonpb.Scope{ConversationId: cid, MembershipEpoch: r.MembershipEpoch})
}
