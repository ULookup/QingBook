package group

import (
	"context"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	pb "qingbook/internal/services/group/proto"
)

// There is exactly one live announcement per group. Its version is captured
// when published and never follows unrelated member_version changes.
type AnnouncementRound struct {
	CID       string `gorm:"column:cid;type:varchar(80);primaryKey"`
	Version   int64  `gorm:"column:version;type:bigint;not null"`
	Deadline  int64  `gorm:"column:deadline;type:bigint;not null"`
	Nudges    int32  `gorm:"column:nudges;type:int;not null"`
	LastNudge int64  `gorm:"column:last_nudge;type:bigint;not null"`
}

func (AnnouncementRound) TableName() string { return "group_announcement_rounds" }

type AckTarget struct {
	CID            string `gorm:"column:cid;type:varchar(80);primaryKey"`
	UID            string `gorm:"column:uid;type:varchar(80);primaryKey"`
	Epoch          int64  `gorm:"column:epoch;type:bigint;not null"`
	AcknowledgedAt int64  `gorm:"column:acknowledged_at;type:bigint;not null"`
}

func (AckTarget) TableName() string { return "group_announcement_targets" }

func requireMember(tx *gorm.DB, cid, uid string, epoch int64, management bool) (*pb.Member, error) {
	m, err := member(tx, cid, uid)
	if err != nil {
		return nil, err
	}
	if m == nil {
		return nil, p.NotMember
	}
	if epoch != m.MembershipEpoch {
		return nil, p.Stale
	}
	if management && m.Role == "member" {
		return nil, p.Forbidden
	}
	return m, nil
}

func currentAnnouncement(tx *gorm.DB, cid string) (AnnouncementRound, error) {
	var round AnnouncementRound
	err := tx.Where(p.Fields{"cid": cid}).Limit(1).Find(&round).Error
	return round, err
}

// Called under the same group lock as join/leave. The old target set is
// replaced atomically with the text, once for this publication operation.
func publishAnnouncement(ctx context.Context, tx *gorm.DB, g *Group, r *pb.MemberChange, version int64) error {
	now := p.Now()
	if r.RequireAck {
		if r.Announcement == "" || r.AckDeadline <= now || r.AckDeadline > 253402300799999 {
			return p.Invalid
		}
	} else if r.AckDeadline != 0 {
		return p.Invalid
	}
	prev, err := currentAnnouncement(tx, g.CID)
	if err != nil {
		return err
	}
	if prev.Deadline != 0 && !r.RequireAck && !r.ReplaceAck {
		return p.Conflict
	}
	if err = tx.Model(g).Update("announcement", r.Announcement).Error; err != nil {
		return err
	}
	round := AnnouncementRound{CID: g.CID, Version: version, Deadline: r.AckDeadline}
	if err = tx.Clauses(clause.OnConflict{UpdateAll: true}).Create(&round).Error; err != nil {
		return err
	}
	if err = tx.Where(p.Fields{"cid": g.CID}).Delete(&AckTarget{}).Error; err != nil || !r.RequireAck {
		return err
	}
	var members []Member
	if err = tx.Select("uid", "epoch").Where(p.Fields{"cid": g.CID}).Where(p.Ne("uid", p.UID(ctx))).Find(&members).Error; err != nil {
		return err
	}
	if len(members) == 0 {
		return nil
	}
	recipients := make([]string, 0, len(members))
	targets := make([]AckTarget, 0, len(members))
	for _, m := range members {
		recipients = append(recipients, m.UID)
		targets = append(targets, AckTarget{CID: g.CID, UID: m.UID, Epoch: m.Epoch})
	}
	if err = tx.CreateInBatches(&targets, 128).Error; err != nil {
		return err
	}
	return requestAck(ctx, tx, round, recipients, false)
}

func requestAck(ctx context.Context, tx *gorm.DB, r AnnouncementRound, users []string, nudge bool) error {
	e := p.Event{Kind: "notification.requested", Key: r.CID, Reference: r.CID, Version: r.Version, Notice: "announcement_ack", Users: users}
	if nudge {
		e.Change = "announcement_nudge"
	}
	return p.Emit(ctx, tx, e)
}

// A departure before the deadline changes both counts. Later departures
// cannot rewrite the historical result. Epoch checks still revoke access.
func removeAnnouncementTarget(tx *gorm.DB, cid, uid string, epoch int64) error {
	round, err := currentAnnouncement(tx, cid)
	if err != nil || round.Deadline <= p.Now() {
		return err
	}
	return tx.Where(p.Fields{"cid": cid, "uid": uid, "epoch": epoch}).Delete(&AckTarget{}).Error
}

const nudgeInterval = 24 * time.Hour

func (s *Service) GetAnnouncementAck(ctx context.Context, r *commonpb.Scope) (*pb.AnnouncementAck, error) {
	if !validGroupID(r.ConversationId) || r.MembershipEpoch < 1 {
		return nil, p.Invalid
	}
	out := &pb.AnnouncementAck{Status: "none", MyState: "not_required"}
	err := s.DB.Snapshot(ctx, func(tx *gorm.DB) error {
		m, err := requireMember(tx, r.ConversationId, p.UID(ctx), r.MembershipEpoch, false)
		if err != nil {
			return err
		}
		g, err := activeGroup(tx, r.ConversationId)
		if err != nil {
			return err
		}
		round, err := currentAnnouncement(tx, g.CID)
		if err != nil {
			return err
		}
		out.Announcement, out.Version, out.Deadline = g.Announcement, round.Version, round.Deadline
		if round.Deadline == 0 {
			return nil
		}
		now := p.Now()
		out.Status = "open"
		if now >= round.Deadline {
			out.Status = "closed"
		}
		q := tx.Where(p.Fields{"cid": g.CID})
		if m.Role == "member" {
			q = q.Where(p.Fields{"uid": m.UserId})
		} else {
			out.Progress = &pb.AnnouncementProgress{NudgeCount: round.Nudges}
		}
		var rows []AckTarget
		if err = q.Find(&rows).Error; err != nil {
			return err
		}
		for _, item := range rows {
			if item.UID == m.UserId && item.Epoch == m.MembershipEpoch {
				switch {
				case item.AcknowledgedAt > 0:
					out.MyState = "acknowledged"
				case out.Status == "closed":
					out.MyState = "expired"
				default:
					out.MyState = "pending"
				}
			}
			if prog := out.Progress; prog != nil {
				prog.TargetCount++
				if item.AcknowledgedAt > 0 {
					prog.AcknowledgedCount++
				} else {
					prog.PendingCount++
				}
			}
		}
		if prog := out.Progress; prog != nil && prog.PendingCount > 0 && round.Nudges < 2 && out.Status == "open" {
			t := max(now, round.LastNudge+nudgeInterval.Milliseconds())
			if t < round.Deadline {
				prog.NextNudgeAt = t
			}
		}
		return nil
	})
	return out, err
}

func (s *Service) AcknowledgeAnnouncement(ctx context.Context, r *pb.AnnouncementAction) (*pb.AnnouncementAck, error) {
	return s.changeAck(ctx, r, false)
}
func (s *Service) NudgeAnnouncement(ctx context.Context, r *pb.AnnouncementAction) (*pb.AnnouncementAck, error) {
	return s.changeAck(ctx, r, true)
}
func (s *Service) changeAck(ctx context.Context, r *pb.AnnouncementAction, nudge bool) (*pb.AnnouncementAck, error) {
	cid, uid := r.ConversationId, p.UID(ctx)
	if !validGroupID(cid) || r.MembershipEpoch < 1 || r.Version < 1 {
		return nil, p.Invalid
	}
	kind := "ack"
	if nudge {
		kind = "nudge"
	}
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		g, err := activeGroup(p.Lock(tx), cid)
		if err != nil {
			return err
		}
		if _, err := requireMember(tx, cid, uid, r.MembershipEpoch, nudge); err != nil {
			return err
		}
		return s.DB.Command(ctx, tx, kind, r.OperationId, r, &commonpb.Empty{}, func() error {
			round, err := currentAnnouncement(tx, cid)
			if err != nil {
				return err
			}
			now := p.Now()
			if round.Version != r.Version || now >= round.Deadline {
				return p.Conflict
			}
			if nudge {
				var users []string
				if err = tx.Model(&AckTarget{}).Where(p.Fields{"cid": cid, "acknowledged_at": 0}).Pluck("uid", &users).Error; err != nil || len(users) == 0 {
					return err
				}
				if round.Nudges >= 2 || now < round.LastNudge+nudgeInterval.Milliseconds() {
					return p.Limited
				}
				if err = tx.Model(&round).Updates(p.Fields{"last_nudge": now, "nudges": round.Nudges + 1}).Error; err != nil {
					return err
				}
				if err = requestAck(ctx, tx, round, users, true); err != nil {
					return err
				}
				if err = advanceGroup(ctx, tx, g, "announcement_nudge", uid); err != nil {
					return err
				}
			} else {
				var target AckTarget
				if err = tx.Where(p.Fields{"cid": cid, "uid": uid, "epoch": r.MembershipEpoch}).Limit(1).Find(&target).Error; err != nil {
					return err
				}
				if target.UID == "" {
					return p.Forbidden
				}
				if target.AcknowledgedAt != 0 {
					return nil
				}
				if err = tx.Model(&target).Update("acknowledged_at", now).Error; err != nil {
					return err
				}
			}
			var managers []string
			if err = tx.Model(&Member{}).Where(p.Fields{"cid": cid}).Where(p.Ne("member_role", "member")).Pluck("uid", &managers).Error; err != nil {
				return err
			}
			return p.Emit(ctx, tx, p.Event{Kind: "announcement.changed", CID: cid, Version: round.Version, Users: append(managers, uid)})
		})
	})
	if err != nil {
		return nil, err
	}
	return s.GetAnnouncementAck(ctx, &commonpb.Scope{ConversationId: cid, MembershipEpoch: r.MembershipEpoch})
}

// FilterAnnouncementNudges rechecks a queued reminder in a single database
// snapshot. Never substitute a later membership or expand the event audience.
func (s *Service) FilterAnnouncementNudges(ctx context.Context, r *pb.AnnouncementNudgeBatch) (*commonpb.IDs, error) {
	if !validGroupID(r.GetConversationId()) || r.Version <= 0 || len(r.UserIds) == 0 || len(r.UserIds) > 2000 {
		return nil, p.Invalid
	}
	for _, uid := range r.UserIds {
		if !p.ValidID(uid) {
			return nil, p.Invalid
		}
	}
	cid := p.Col("group_announcement_targets", "cid")
	var targets []AckTarget
	err := s.DB.WithContext(ctx).Model(&AckTarget{}).Clauses(clause.From{Joins: []clause.Join{
		p.Join(clause.InnerJoin, AnnouncementRound{}, p.Eq(cid, p.Col("group_announcement_rounds", "cid"))),
		p.Join(clause.InnerJoin, Group{}, p.Eq(cid, p.Col("chat_groups", "cid"))),
		p.Join(clause.InnerJoin, Member{}, p.Eq(cid, p.Col("group_members", "cid")),
			p.Eq(p.Col("group_announcement_targets", "uid"), p.Col("group_members", "uid")),
			p.Eq(p.Col("group_announcement_targets", "epoch"), p.Col("group_members", "epoch"))),
	}}).Where(p.Fields{
		"group_announcement_targets.cid": r.ConversationId, "group_announcement_targets.uid": r.UserIds,
		"group_announcement_rounds.version": r.Version, "acknowledged_at": 0, "chat_groups.dissolved": false,
	}).Where(p.Gt(p.Col("group_announcement_rounds", "deadline"), p.Now())).Select("group_announcement_targets.uid").Find(&targets).Error
	if err != nil {
		return nil, err
	}
	out := new(commonpb.IDs)
	for _, target := range targets {
		out.UserIds = append(out.UserIds, target.UID)
	}
	return out, nil
}

func (s *Service) CheckAnnouncementNotices(ctx context.Context, r *pb.AnnouncementRefs) (*pb.AnnouncementAccess, error) {
	if len(r.Items) > 100 {
		return nil, p.Invalid
	}
	out := new(pb.AnnouncementAccess)
	var cids []string
	for _, item := range r.Items {
		if !validGroupID(item.GetConversationId()) || item.Version <= 0 || !p.ValidID(item.NotificationId) {
			return nil, p.Invalid
		}
		cids = append(cids, item.ConversationId)
	}
	if len(cids) == 0 {
		return out, nil
	}
	uid := p.UID(ctx)
	err := s.DB.Snapshot(ctx, func(tx *gorm.DB) error {
		var rounds []AnnouncementRound
		if err := tx.Where(p.Fields{"cid": cids}).Where(p.Gt("deadline", p.Now())).Find(&rounds).Error; err != nil {
			return err
		}
		current := map[string]int64{}
		for _, row := range rounds {
			current[row.CID] = row.Version
		}
		var targets []AckTarget
		if err := tx.Where(p.Fields{"cid": cids, "uid": uid, "acknowledged_at": 0}).Find(&targets).Error; err != nil {
			return err
		}
		var members []Member
		if err := tx.Where(p.Fields{"cid": cids, "uid": uid}).Find(&members).Error; err != nil {
			return err
		}
		epoch := map[string]int64{}
		for _, m := range members {
			epoch[m.CID] = m.Epoch
		}
		eligible := map[string]int64{}
		for _, t := range targets {
			if t.Epoch == epoch[t.CID] {
				eligible[t.CID] = current[t.CID]
			}
		}
		for _, item := range r.Items {
			if eligible[item.ConversationId] == item.Version {
				out.VisibleIds = append(out.VisibleIds, item.NotificationId)
			}
		}
		return nil
	})
	return out, err
}
