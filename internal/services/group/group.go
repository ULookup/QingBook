package group

import (
	"context"
	"errors"
	"sync"

	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"qingbook/internal/cache"
	p "qingbook/internal/platform"
	"qingbook/internal/rpc/account"
	"qingbook/internal/rpc/history"
	commonpb "qingbook/internal/rpc/proto"
	authpb "qingbook/internal/services/auth/proto"
	calendarpb "qingbook/internal/services/calendar/proto"
	friendpb "qingbook/internal/services/friend/proto"
	grouppb "qingbook/internal/services/group/proto"
	messagestorepb "qingbook/internal/services/message-store/proto"
	spacepb "qingbook/internal/services/space/proto"
)

type Service struct {
	grouppb.UnimplementedGroupServer
	DB         *p.DB
	Cache      *cache.Store
	rosters    singleflight.Group
	budgets    sync.Once
	lookups    lookupQueue
	writer     lookupQueue
	Auth       authpb.AuthClient
	Friend     friendpb.FriendClient
	Store      messagestorepb.MessageStoreClient
	Space      spacepb.SpaceClient
	Calendar   calendarpb.CalendarClient
	MaxMembers int
}

func (s *Service) CreateGroup(ctx context.Context, r *grouppb.Create) (*grouppb.GroupInfo, error) {
	if !p.ValidText(r.Name, 60) {
		return nil, p.Invalid
	}
	id := new(commonpb.ConversationID)
	uid := p.UID(ctx)
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "create", r.OperationId, r, id, func() error {
			id.ConversationId = p.ID("g")
			if err := tx.Create(&Group{CID: id.ConversationId, Name: r.Name, Version: 1, MemberCount: 1}).Error; err != nil {
				return err
			}
			if err := tx.Create(&Member{CID: id.ConversationId, UID: uid, Epoch: 1, MemberRole: "owner"}).Error; err != nil {
				return err
			}
			if r.EntryOnly {
				if err := tx.Create(&EntryPolicy{CID: id.ConversationId, EntryOnly: true, Generation: 1}).Error; err != nil {
					return err
				}
			}
			return audit(ctx, tx, id.ConversationId, "create", uid, 1, []string{uid}, 0)
		})
	})
	if err != nil {
		return nil, err
	}
	return s.GetGroup(ctx, id)
}

func audit(ctx context.Context, tx *gorm.DB, cid, action, target string, version int64, users []string, endedEpoch int64) error {
	e := tx.Create(&Audit{CID: cid, Version: version, OperatorID: p.UID(ctx), TargetID: target, ActionName: action, OccurredAt: p.Now()}).Error
	if e != nil {
		return e
	}
	event := p.Event{Kind: "member.changed", CID: cid, Version: version, Users: users, Dissolved: action == "dissolve"}
	if endedEpoch != 0 {
		event.Departed, event.Epoch = target, endedEpoch
	}
	return p.Emit(ctx, tx, event)
}

func (row Member) view() *grouppb.Member {
	return &grouppb.Member{UserId: row.UID, MembershipEpoch: row.Epoch, JoinedAtSeq: row.JoinedSeq, Role: row.MemberRole, Muted: row.Muted}
}

func activeGroup(q *gorm.DB, cid string) (*Group, error) {
	var row Group
	err := q.Where(p.Fields{"cid": cid, "dissolved": false}).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, p.NotMember
	}
	return &row, err
}

func member(q *gorm.DB, cid, uid string) (*grouppb.Member, error) {
	var row Member
	err := q.Where(p.Fields{"cid": cid, "uid": uid}).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	return row.view(), err
}

func request(q *gorm.DB, cid, uid string) (string, error) {
	var row JoinRequest
	e := q.Where(p.Fields{"cid": cid, "uid": uid}).Take(&row).Error
	if errors.Is(e, gorm.ErrRecordNotFound) {
		return "", nil
	}
	if e != nil {
		return "", e
	}
	if row.Invited {
		return "invite", nil
	}
	return "apply", nil
}

func (s *Service) ChangeMember(ctx context.Context, r *grouppb.MemberChange) (*grouppb.GroupInfo, error) {
	if r.Action != "announce" && (r.RequireAck || r.ReplaceAck || r.AckDeadline != 0) ||
		r.Action != "entry_only" && r.EntryOnly ||
		r.JoinRequestId != "" && (r.Action != "approve" && r.Action != "reject" || !p.ValidID(r.JoinRequestId)) {
		return nil, p.Invalid
	}
	if !p.ValidID(r.ConversationId) || !p.ValidID(r.OperationId) || r.ExpectedVersion < 1 {
		return nil, p.Invalid
	}
	uid := p.UID(ctx)
	switch r.Action {
	case "apply", "accept", "decline", "leave", "dissolve", "announce", "withdraw", "entry_only":
		if r.UserId != "" && r.UserId != uid {
			return nil, p.Invalid
		}
		r.UserId = uid
	default:
		if r.UserId == uid || !p.ValidID(r.UserId) {
			return nil, p.Invalid
		}
	}
	result, err := s.change(ctx, r)
	if err != nil && r.MembershipEpoch > 0 {
		s.recordRejection(ctx, r, p.Code(err))
	}
	return result, err
}

// Rejections do not advance the member version or produce a notification.
// Log only known outcomes by a current member. An infrastructure error can
// represent a lost commit acknowledgement and must not be called a denial.
func (s *Service) recordRejection(ctx context.Context, r *grouppb.MemberChange, code string) {
	switch code {
	case "FORBIDDEN", "VERSION_CONFLICT", "CONTACT_RESTRICTED", "GROUP_FULL", "IDEMPOTENCY_CONFLICT":
	default:
		return
	}
	switch r.Action {
	case "invite", "cancel_invite", "approve", "reject", "promote", "demote", "transfer", "mute", "unmute", "remove", "announce", "dissolve", "leave", "entry_only":
	default:
		return
	}
	attempt := p.Hash([]byte(p.UID(ctx) + "\x00" + r.ConversationId + "\x00" + r.OperationId))
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		group, err := activeGroup(p.Lock(tx), r.ConversationId)
		if errors.Is(err, p.NotMember) {
			return nil
		}
		if err != nil {
			return err
		}
		me, err := member(tx, group.CID, p.UID(ctx))
		if err != nil {
			return err
		}
		if me == nil || me.MembershipEpoch != r.MembershipEpoch {
			return nil
		}
		return p.InsertOnce(tx, &Rejection{AttemptID: attempt, CID: group.CID, Version: group.Version, OperatorID: me.UserId,
			TargetID: r.UserId, ActionName: r.Action, OccurredAt: p.Now(), ResultCode: code})
	})
	if err != nil {
		p.Count("group_audit_failure")
	}
}

func (s *Service) change(ctx context.Context, r *grouppb.MemberChange) (*grouppb.GroupInfo, error) {
	uid, cid := p.UID(ctx), r.ConversationId
	if r.Action == "invite" {
		if err := account.Contactable(ctx, s.Auth, r.UserId); err != nil {
			return nil, err
		}
		relations, err := s.Friend.BatchRelations(ctx, &commonpb.IDs{UserIds: []string{r.UserId}})
		if err != nil {
			return nil, err
		}
		if len(relations.Restricted) != 0 {
			return nil, p.Restricted
		}
	}
	source, reviewErr := s.reviewSource(ctx, r)
	if reviewErr != nil {
		return nil, reviewErr
	}
	var joined int64
	// No RPC inside a database transaction. The watermark is sampled before
	// acquiring the group row and never used as a history permission boundary.
	if r.Action == "approve" || r.Action == "accept" {
		head, err := history.Head(ctx, s.Store, cid)
		if err != nil {
			return nil, err
		}
		joined = head.Seq
	}
	result := new(grouppb.GroupInfo)
	err := s.DB.Write(ctx, func(tx *gorm.DB) error {
		return s.DB.Command(ctx, tx, "member", r.OperationId, r, result, func() error {
			group, err := activeGroup(p.Lock(tx), cid)
			if err != nil {
				return err
			}
			version, count := group.Version, int(group.MemberCount)
			me, err := member(tx, cid, uid)
			if err != nil {
				return err
			}
			switch r.Action {
			case "apply", "accept", "decline", "withdraw":
				if me != nil || r.MembershipEpoch != 0 {
					return p.Conflict
				}
			default:
				if me == nil {
					return p.NotMember
				}
				if r.MembershipEpoch != me.MembershipEpoch {
					return p.Stale
				}
			}
			if version != r.ExpectedVersion {
				return p.Conflict
			}
			version++
			target, err := member(tx, cid, r.UserId)
			if err != nil {
				return err
			}
			existing, err := request(tx, cid, r.UserId)
			if err != nil {
				return err
			}
			owner := me != nil && me.Role == "owner"
			manager := owner || me != nil && me.Role == "admin"
			var endedEpoch int64
			audience := []string{uid}
			if r.UserId != uid && (r.Action != "reject" || r.JoinRequestId == "") {
				audience = append(audience, r.UserId)
			}
			targetKey := p.Fields{"cid": cid, "uid": r.UserId}
			switch r.Action {
			case "entry_only":
				if !owner {
					return p.Forbidden
				}
				rule, err := policy(tx, cid)
				if err != nil {
					return err
				}
				rule.EntryOnly = r.EntryOnly
				if err = tx.Clauses(clause.OnConflict{UpdateAll: true}).Create(&rule).Error; err != nil {
					return err
				}
			case "invite", "apply":
				if r.Action == "apply" {
					rule, err := policy(tx, cid)
					if err != nil {
						return err
					}
					if rule.EntryOnly {
						return p.Forbidden
					}
				}
				if r.Action == "invite" && !manager {
					return p.Forbidden
				}
				if pending, err := hasPending(tx, cid, r.UserId); err != nil {
					return err
				} else if pending {
					return p.Conflict
				}
				if target != nil || existing != "" {
					return p.Conflict
				}
				if count >= s.MaxMembers {
					return full
				}
				err = tx.Create(&JoinRequest{CID: cid, UID: r.UserId, Invited: r.Action == "invite"}).Error
			case "approve", "accept", "reject", "decline", "withdraw", "cancel_invite":
				if (r.Action == "approve" || r.Action == "reject" || r.Action == "cancel_invite") && !manager {
					return p.Forbidden
				}
				invite := r.Action == "accept" || r.Action == "decline" || r.Action == "cancel_invite"
				if target != nil {
					return p.Conflict
				}
				if r.JoinRequestId != "" {
					if existing != "" {
						return p.Conflict
					}
					if err = decideEntry(ctx, tx, r, source, version); err != nil {
						return err
					}
				} else {
					if existing == "" || invite != (existing == "invite") {
						return p.Conflict
					}
					if r.Action == "approve" {
						rule, err := policy(tx, cid)
						if err != nil {
							return err
						}
						if rule.EntryOnly {
							return p.Forbidden
						}
					}
					if err = tx.Where(targetKey).Delete(&JoinRequest{}).Error; err != nil {
						return err
					}
				}
				if r.Action == "approve" || r.Action == "accept" {
					if count >= s.MaxMembers {
						return full
					}
					count++
					err = tx.Create(&Member{CID: cid, UID: r.UserId, Epoch: version, JoinedSeq: joined, MemberRole: "member"}).Error
				}
			case "promote", "demote", "transfer":
				if !owner || target == nil {
					return p.Forbidden
				}
				role := "admin"
				if r.Action == "demote" {
					role = "member"
				}
				if r.Action == "transfer" {
					role = "owner"
					if err = tx.Model(&Member{}).Where(p.Fields{"cid": cid, "uid": uid}).Update("member_role", "member").Error; err != nil {
						return err
					}
				}
				err = tx.Model(&Member{}).Where(targetKey).Updates(p.Fields{"member_role": role, "muted": false}).Error
			case "mute", "unmute":
				if !manager || target == nil || target.Role != "member" {
					return p.Forbidden
				}
				err = tx.Model(&Member{}).Where(targetKey).Update("muted", r.Action == "mute").Error
			case "remove", "leave":
				if target == nil || target.Role == "owner" || r.Action == "remove" && (!manager || !owner && target.Role != "member") {
					return p.Forbidden
				}
				endedEpoch = target.MembershipEpoch
				if err = removeAnnouncementTarget(tx, cid, target.UserId, endedEpoch); err != nil {
					return err
				}
				count--
				err = tx.Where(targetKey).Delete(&Member{}).Error
			case "announce":
				if !manager {
					return p.Forbidden
				}
				if r.Announcement != "" && !p.ValidText(r.Announcement, 2000) {
					return p.Invalid
				}
				err = publishAnnouncement(ctx, tx, group, r, version)
			case "dissolve":
				if !owner {
					return p.Forbidden
				}
				err = tx.Model(&Member{}).Where(p.Fields{"cid": cid}).Pluck("uid", &audience).Error
				if err != nil {
					return err
				}
				if err = tx.Where(p.Fields{"cid": cid}).Delete(&Member{}).Error; err != nil {
					return err
				}
				count = 0
				err = tx.Where(p.Fields{"cid": cid}).Delete(&JoinRequest{}).Error
			default:
				return p.Invalid
			}
			if err != nil {
				return err
			}
			if err = invalidateAuthority(tx, cid, uid, r.UserId, r.Action, version); err != nil {
				return err
			}
			if err = tx.Model(group).Updates(p.Fields{"version": version, "member_count": count, "dissolved": r.Action == "dissolve"}).Error; err != nil {
				return err
			}
			result.ConversationId = cid
			result.MemberVersion = version
			result.MemberCount = int32(count)
			return audit(ctx, tx, cid, r.Action, r.UserId, version, audience, endedEpoch)
		})
	})
	if err != nil {
		return nil, err
	}
	if r.Action == "dissolve" || r.Action == "leave" {
		return result, nil
	}
	return s.GetGroup(ctx, &commonpb.ConversationID{ConversationId: cid})
}

var full = status.Error(codes.ResourceExhausted, "GROUP_FULL")
