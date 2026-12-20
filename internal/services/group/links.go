package group

import (
	"context"
	"strconv"
	"strings"
	"time"

	"gorm.io/gen/field"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	pb "qingbook/internal/services/group/proto"
)

const historyNotice = "申请需群管理员审批。入群后可查看本群保留的全部历史，参加活动还需自行报名。"

func (row JoinLink) view() *pb.Link {
	state := row.Status
	if state == "active" && row.Expiry <= p.Now() {
		state = "expired"
	}
	return &pb.Link{LinkId: row.LinkID, CreatorId: row.Creator, PublicIntro: row.Intro, Status: state, Version: row.Version, ExpiresAt: row.Expiry, RequestCount: row.Requests}
}

func (s *Service) CreateJoinLink(ctx context.Context, r *pb.CreateLink) (*pb.Link, error) {
	cid, uid := r.ConversationId, p.UID(ctx)
	if !validGroupID(cid) || !p.ValidText(r.PublicIntro, 160) || strings.Contains(strings.ToLower(r.PublicIntro), strings.ToLower(cid)) ||
		r.MembershipEpoch < 1 || !r.AcknowledgeHistory {
		return nil, p.Invalid
	}
	var secret string
	ref := new(pb.Link)
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		g, err := activeGroup(p.Lock(tx), cid)
		if err != nil {
			return err
		}
		if _, err = requireMember(tx, cid, uid, r.MembershipEpoch, true); err != nil {
			return err
		}
		return s.DB.Command(ctx, tx, "link_create", r.OperationId, r, ref, func() error {
			now := p.Now()
			if r.ExpiresAt <= now || r.ExpiresAt > now+(7*24*time.Hour).Milliseconds() {
				return p.Invalid
			}
			if err = p.TakeQuota(tx, "link_issue:"+uid, time.Hour, 30); err != nil {
				return err
			}
			var count int64
			if err = tx.Model(&JoinLink{}).Where(p.Fields{"cid": cid, "link_status": "active"}).Where(p.Gt("expiry", now)).Count(&count).Error; err != nil {
				return err
			}
			if count >= 20 {
				return p.Limited
			}
			secret = p.Random(32)
			ref.LinkId = p.ID("link")
			if err = tx.Create(&JoinLink{LinkID: ref.LinkId, CID: cid, Creator: uid, Epoch: r.MembershipEpoch, Digest: p.Hash([]byte(secret)), Intro: r.PublicIntro, Created: now, Expiry: r.ExpiresAt, Version: 1, Status: "active"}).Error; err != nil {
				return err
			}
			return recordLinkChange(ctx, tx, g, "link_create", ref.LinkId)
		})
	})
	if err != nil {
		return nil, err
	}
	// Never put a bearer secret in the replay journal. A lost creation receipt
	// can recover the management ID, so the creator can revoke before replacing.
	out, err := s.readLink(ctx, cid, r.MembershipEpoch, ref.LinkId)
	if err == nil && out.Status == "active" {
		out.Secret = secret
	}
	return out, err
}

func (s *Service) RevokeJoinLink(ctx context.Context, r *pb.RevokeLink) (*pb.Link, error) {
	cid := r.ConversationId
	if !validGroupID(cid) || r.MembershipEpoch < 1 || r.Version < 1 || !p.ValidID(r.LinkId) {
		return nil, p.Invalid
	}
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		g, err := activeGroup(p.Lock(tx), cid)
		if err != nil {
			return err
		}
		if _, err = requireMember(tx, cid, p.UID(ctx), r.MembershipEpoch, true); err != nil {
			return err
		}
		return s.DB.Command(ctx, tx, "link_revoke", r.OperationId, r, &commonpb.Empty{}, func() error {
			row, err := linkByID(tx, cid, r.LinkId)
			if err != nil {
				return err
			}
			if row.Version != r.Version || row.Status != "active" || row.Expiry <= p.Now() {
				return p.Conflict
			}
			if err = disableLinks(tx, cid, p.Fields{"link_id": r.LinkId}, "revoked"); err != nil {
				return err
			}
			return recordLinkChange(ctx, tx, g, "link_revoke", r.LinkId)
		})
	})
	if err != nil {
		return nil, err
	}
	return s.readLink(ctx, cid, r.MembershipEpoch, r.LinkId)
}
func recordLinkChange(ctx context.Context, tx *gorm.DB, g *Group, action, id string) error {
	version := g.Version + 1
	if err := advanceGroup(ctx, tx, g, action, id); err != nil {
		return err
	}
	return p.Emit(ctx, tx, p.Event{Kind: "join_link.changed", CID: g.CID, Version: version, Users: []string{p.UID(ctx)}})
}

// advanceGroup is serialized by the group row. The mutation never includes
// an applicant in a group-scoped hint until approval succeeds.
func advanceGroup(ctx context.Context, tx *gorm.DB, g *Group, action, target string) error {
	v := g.Version + 1
	if err := tx.Model(g).Update("version", v).Error; err != nil {
		return err
	}
	return audit(ctx, tx, g.CID, action, target, v, nil, 0)
}

func linkByID(tx *gorm.DB, cid, id string) (JoinLink, error) {
	var row JoinLink
	f := p.Fields{"link_id": id}
	if cid != "" {
		f["cid"] = cid
	}
	err := tx.Where(f).Limit(1).Find(&row).Error
	if err == nil && row.LinkID == "" {
		err = p.Missing
	}
	return row, err
}
func (s *Service) readLink(ctx context.Context, cid string, epoch int64, id string) (*pb.Link, error) {
	var row JoinLink
	err := s.DB.Snapshot(ctx, func(tx *gorm.DB) error {
		if _, err := requireMember(tx, cid, p.UID(ctx), epoch, true); err != nil {
			return err
		}
		var err error
		row, err = linkByID(tx, cid, id)
		return err
	})
	if err != nil {
		return nil, err
	}
	return row.view(), nil
}

func disableLinks(tx *gorm.DB, cid string, filter p.Fields, status string) error {
	q := tx.Model(&JoinLink{}).Where(p.Fields{"cid": cid, "link_status": "active"}).Where(filter)
	if filter["link_id"] == nil {
		q = q.Where(p.Gt("expiry", p.Now()))
	}
	var ids []string
	if err := q.Session(&gorm.Session{}).Pluck("link_id", &ids).Error; err != nil || len(ids) == 0 {
		return err
	}
	if err := q.Updates(p.Fields{"link_status": status, "version": field.NewInt64("", "version").Add(1)}).Error; err != nil {
		return err
	}
	return tx.Model(&EntryApplication{}).Where(p.Fields{"cid": cid, "kind": "link", "source": ids, "application_status": "pending"}).Update("application_status", "invalid").Error
}

// The opaque prefix catches accidental reuse of an otherwise valid keyset
// position on another group, account, membership generation or endpoint.
func pagePrefix(uid, cid string, epoch int64, kind string) string {
	return p.Hash([]byte(strings.Join([]string{uid, cid, strconv.FormatInt(epoch, 10), kind}, "\x00")))[:24] + "."
}
func position(cursor, prefix string) (int64, string, error) {
	if cursor == "" {
		return 0, "", nil
	}
	v, ok := strings.CutPrefix(cursor, prefix)
	if !ok || v == "" {
		return 0, "", p.Invalid
	}
	return p.ParseCursor(v)
}
func (s *Service) ListJoinLinks(ctx context.Context, r *pb.EntryPage) (*pb.Links, error) {
	cid, uid := r.ConversationId, p.UID(ctx)
	if !validGroupID(cid) || r.MembershipEpoch < 1 || r.Limit < 0 {
		return nil, p.Invalid
	}
	prefix := pagePrefix(uid, cid, r.MembershipEpoch, "link")
	at, id, err := position(r.Cursor, prefix)
	if err != nil {
		return nil, err
	}
	out := &pb.Links{}
	err = s.DB.Snapshot(ctx, func(tx *gorm.DB) error {
		if _, err := requireMember(tx, cid, uid, r.MembershipEpoch, true); err != nil {
			return err
		}
		q := tx.Where(p.Fields{"cid": cid})
		if id != "" {
			q = q.Where(p.Before("created_ms", at, "link_id", id))
		}
		n := p.Limit(r.Limit)
		var rows []JoinLink
		if err := q.Order(p.Desc("created_ms")).Order(p.Desc("link_id")).Limit(n + 1).Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) > n {
			last := rows[n-1]
			out.Next = prefix + p.Cursor(last.Created, last.LinkID)
			rows = rows[:n]
		}
		for _, row := range rows {
			out.Items = append(out.Items, row.view())
		}
		return nil
	})
	return out, err
}

func (s *Service) GetRecruitmentAuthority(ctx context.Context, r *commonpb.Scope) (*pb.OwnerGeneration, error) {
	out := new(pb.OwnerGeneration)
	err := s.DB.Snapshot(ctx, func(tx *gorm.DB) error {
		me, err := requireMember(tx, r.ConversationId, p.UID(ctx), r.MembershipEpoch, true)
		if err != nil {
			return err
		}
		if me.Role != "owner" {
			return p.Forbidden
		}
		rule, err := policy(tx, r.ConversationId)
		out.Generation = rule.Generation
		return err
	})
	return out, err
}

// Re-promoting an old manager never resurrects a QR code. Transferring
// ownership also revokes all previous recruitment versions permanently.
func invalidateAuthority(tx *gorm.DB, cid, actor, target, action string, version int64) error {
	switch action {
	case "dissolve":
		if err := tx.Model(&EntryApplication{}).Where(p.Fields{"cid": cid, "application_status": "pending"}).Update("application_status", "invalid").Error; err != nil {
			return err
		}
		return disableLinks(tx, cid, nil, "disabled")
	case "demote", "remove", "leave":
		return disableLinks(tx, cid, p.Fields{"creator": target}, "disabled")
	case "transfer":
		rule, err := policy(tx, cid)
		if err != nil {
			return err
		}
		rule.Generation = version
		if err = tx.Clauses(clause.OnConflict{UpdateAll: true}).Create(&rule).Error; err != nil {
			return err
		}
		if err = tx.Model(&EntryApplication{}).Where(p.Fields{"cid": cid, "kind": "recruitment", "application_status": "pending"}).Update("application_status", "invalid").Error; err != nil {
			return err
		}
		return disableLinks(tx, cid, p.Fields{"creator": actor}, "disabled")
	}
	return nil
}
