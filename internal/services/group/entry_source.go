package group

import (
	"context"
	"errors"
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	authpb "qingbook/internal/services/auth/proto"
	calendarpb "qingbook/internal/services/calendar/proto"
	pb "qingbook/internal/services/group/proto"
	spacepb "qingbook/internal/services/space/proto"
)

type entrySource struct {
	CID, ID, Kind, Creator, Owner, Intro, Activity string
	Version, Expiry, Generation                    int64
}

// Source checks may call Space, Calendar, Friend and Auth. Never hold a
// Group lock across these calls. Verify local authority again inside writes.
func (s *Service) checkSource(ctx context.Context, kind, id, applicant, reviewer string) (*entrySource, error) {
	source := &entrySource{ID: id, Kind: kind}
	db := s.DB.WithContext(ctx)
	asApplicant := p.WithIdentity(ctx, p.Identity{UID: applicant, Trace: p.Who(ctx).Trace})
	switch kind {
	case "link":
		row, err := linkByID(db, "", id)
		if err != nil {
			return nil, err
		}
		if row.Status != "active" || row.Expiry <= p.Now() {
			return nil, p.Missing
		}
		source.CID, source.Creator, source.Intro = row.CID, row.Creator, row.Intro
		source.Version, source.Expiry = row.Version, row.Expiry
	case "recruitment":
		ref, err := s.Space.CheckRecruitment(asApplicant, &spacepb.PostID{PostId: id})
		if err != nil {
			return nil, err
		}
		source.CID, source.Creator, source.Activity = ref.ConversationId, ref.OwnerId, ref.ActivityId
		source.Version, source.Expiry, source.Generation = ref.SourceVersion, ref.Deadline, ref.Generation
		// Only the stored owner's identity and epoch can be used to revalidate
		// the activity. No appointment, contact data or preferences are returned.
		ownerCtx := p.WithIdentity(ctx, p.Identity{UID: ref.OwnerId, Trace: p.Who(ctx).Trace})
		a, err := s.Calendar.GetActivity(ownerCtx, &calendarpb.ActivityQuery{ConversationId: ref.ConversationId, MembershipEpoch: ref.MembershipEpoch, ActivityId: ref.ActivityId})
		if err != nil {
			if status.Code(err) == codes.PermissionDenied || errors.Is(err, p.Stale) {
				return nil, p.Missing
			}
			return nil, err
		}
		if a.Round != ref.ActivityRound || a.Status != "active" || a.GetAppointment().GetStartTime() <= p.Now() ||
			(a.SignupDeadline > 0 && a.SignupDeadline < ref.Deadline) {
			return nil, p.Missing
		}
	default:
		return nil, p.Missing
	}
	var owner Member
	if err := db.Where(p.Fields{"cid": source.CID, "member_role": "owner"}).Limit(1).Find(&owner).Error; err != nil {
		return nil, err
	}
	if owner.UID == "" {
		return nil, p.Missing
	}
	source.Owner = owner.UID
	peers := []string{owner.UID}
	if !slices.Contains(peers, source.Creator) {
		peers = append(peers, source.Creator)
	}
	if reviewer != "" && !slices.Contains(peers, reviewer) {
		peers = append(peers, reviewer)
	}
	ids := append([]string{}, peers...)
	if !slices.Contains(ids, applicant) {
		ids = append(ids, applicant)
	}
	active, err := s.Auth.ExistingUsers(ctx, &authpb.UserLookup{UserIds: ids})
	if err != nil {
		return nil, err
	}
	if len(active.UserIds) != len(ids) {
		return nil, p.Missing
	}
	relations, err := s.Friend.BatchRelations(asApplicant, &commonpb.IDs{UserIds: peers})
	if err != nil {
		return nil, err
	}
	if len(relations.Restricted) != 0 {
		return nil, p.Missing
	}
	return source, nil
}

func (src *entrySource) current(tx *gorm.DB) error {
	if src.Expiry <= p.Now() {
		return p.Missing
	}
	owner, err := member(tx, src.CID, src.Owner)
	if err != nil {
		return err
	}
	if owner == nil || owner.Role != "owner" {
		return p.Missing
	}
	if src.Kind == "recruitment" {
		rule, err := policy(tx, src.CID)
		if err != nil {
			return err
		}
		if src.Creator != src.Owner || src.Generation != rule.Generation {
			return p.Missing
		}
		return nil
	}
	row, err := linkByID(tx, src.CID, src.ID)
	if err != nil {
		return err
	}
	if row.Status != "active" || row.Version != src.Version {
		return p.Missing
	}
	if _, err = requireMember(tx, src.CID, src.Creator, row.Epoch, true); err != nil {
		if status.Code(err) == codes.PermissionDenied || errors.Is(err, p.Stale) {
			return p.Missing
		}
		return err
	}
	return nil
}

// Charge malformed, unavailable and valid previews against the same budget.
func (s *Service) previewQuota(ctx context.Context) error {
	return s.DB.Write(ctx, func(tx *gorm.DB) error {
		if err := p.TakeQuota(tx, "entry_preview:"+p.UID(ctx), time.Minute, 60); err != nil {
			return err
		}
		if origin := p.Who(ctx).Origin; origin != "" {
			return p.TakeQuota(tx, "entry_origin:"+origin, time.Minute, 600)
		}
		return nil
	})
}
func (s *Service) ResolveJoinLink(ctx context.Context, r *pb.ResolveLink) (*pb.EntryPreview, error) {
	if err := s.previewQuota(ctx); err != nil {
		return nil, err
	}
	if len(r.Secret) != 64 {
		return nil, p.Missing
	}
	var row JoinLink
	if err := s.DB.WithContext(ctx).Select("link_id").Where(p.Fields{"digest": p.Hash([]byte(r.Secret))}).Limit(1).Find(&row).Error; err != nil {
		return nil, err
	}
	if row.LinkID == "" {
		return nil, p.Missing
	}
	return s.previewEntry(ctx, "link", row.LinkID)
}

func (s *Service) PreviewRecruitment(ctx context.Context, r *pb.RecruitmentSource) (*pb.EntryPreview, error) {
	if !p.ValidID(r.PostId) {
		return nil, p.Invalid
	}
	if err := s.previewQuota(ctx); err != nil {
		return nil, err
	}
	return s.previewEntry(ctx, "recruitment", r.PostId)
}

func (s *Service) previewEntry(ctx context.Context, kind, id string) (*pb.EntryPreview, error) {
	uid := p.UID(ctx)
	source, err := s.checkSource(ctx, kind, id, uid, "")
	if err != nil {
		return nil, err
	}
	out := &pb.EntryPreview{AllowedIntro: source.Intro, ExpiresAt: source.Expiry, HistoryNotice: historyNotice}
	if err = s.refreshPending(ctx, source.CID, uid); err != nil {
		return nil, err
	}
	err = s.DB.Write(ctx, func(tx *gorm.DB) error {
		g, err := activeGroup(p.Lock(tx), source.CID)
		if err != nil {
			return err
		}
		if err = source.current(tx); err != nil {
			return err
		}
		me, err := member(tx, g.CID, uid)
		if err != nil {
			return err
		}
		legacy, err := request(tx, g.CID, uid)
		if err != nil {
			return err
		}
		pending, err := hasPending(tx, g.CID, uid)
		if err != nil {
			return err
		}
		switch {
		case me != nil:
			out.MyState = "member"
		case legacy == "invite":
			out.MyState = "invited"
		case pending || legacy == "apply":
			out.MyState = "pending"
		case int(g.MemberCount) >= s.MaxMembers:
			out.MyState = "full"
		default:
			if err = p.TakeQuota(tx, "entry_source:"+id, time.Minute, 600); err != nil {
				return err
			}
			out.MyState = "eligible"
			out.EntryRef = p.ID("entry")
			out.SourceVersion = source.Version
			now := p.Now()
			out.RefExpiresAt = min(source.Expiry, now+(10*time.Minute).Milliseconds())
			// Sweep a bounded page instead of scanning all expired grants.
			var stale []string
			if err = tx.Model(&EntryGrant{}).Where(p.Lte("expiry", now)).Order(p.Asc("expiry")).Limit(32).Pluck("digest", &stale).Error; err != nil {
				return err
			}
			if len(stale) > 0 {
				if err = tx.Where(p.Fields{"digest": stale}).Delete(&EntryGrant{}).Error; err != nil {
					return err
				}
			}
			return tx.Create(&EntryGrant{Digest: p.Hash([]byte(out.EntryRef)), UID: uid, Source: id, Kind: kind, Version: source.Version, Expiry: out.RefExpiresAt}).Error
		}
		return nil
	})
	return out, err
}
