package group

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"qingbook/internal/cache"
	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	grouppb "qingbook/internal/services/group/proto"
)

var (
	muted          = status.Error(codes.PermissionDenied, "MUTED")
	invalidMention = status.Error(codes.FailedPrecondition, "MENTION_INVALID")
)

// Version advances for every committed change, including mutes and dissolution.
// Membership epoch alone only protects against leaving and rejoining.
type membership struct {
	Member
	Name    string
	Version int64
}

func (s *Service) membershipQuery(ctx context.Context) *gorm.DB {
	return s.DB.WithContext(ctx).Model(&Member{}).
		Select("group_members.cid", "uid", "name", "version", "epoch", "joined_seq", "muted", "member_role").
		Clauses(clause.From{Joins: []clause.Join{
			p.Join(clause.InnerJoin, Group{}, p.Eq(p.Col("group_members", "cid"), p.Col("chat_groups", "cid"))),
		}}).Where(p.Eq(p.Col("chat_groups", "dissolved"), false))
}

func (s *Service) memberships(ctx context.Context) *gorm.DB {
	return s.membershipQuery(ctx).Where(p.Fields{"uid": p.UID(ctx)})
}

func (m membership) grant() *commonpb.Grant {
	return &commonpb.Grant{ConversationId: m.CID, Name: m.Name, MemberVersion: m.Version, MembershipEpoch: m.Epoch,
		JoinedAtSeq: m.JoinedSeq, CanSend: !m.Muted, Role: m.MemberRole}
}

// BatchCheckGroupRead is restricted to the requesting user's own memberships.
// One join captures every grant and active group at the same database snapshot.
func (s *Service) BatchCheckGroupRead(ctx context.Context, r *grouppb.ReadScopes) (*commonpb.Grants, error) {
	if len(r.GetScopes()) == 0 || len(r.Scopes) > 2000 || !p.ValidID(p.UID(ctx)) {
		return nil, p.Invalid
	}
	ids := make([]string, len(r.Scopes))
	for i, scope := range r.Scopes {
		cid := scope.GetConversationId()
		if !validGroupID(cid) {
			return nil, p.Invalid
		}
		ids[i] = cid
	}
	release, err := s.authorization(false).acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	var rows []membership
	if err := s.memberships(ctx).Where(p.Fields{"group_members.cid": ids}).Find(&rows).Error; err != nil {
		return nil, err
	}
	grants := make(map[string]*commonpb.Grant, len(rows))
	for _, row := range rows {
		grants[row.CID] = row.grant()
	}
	out := &commonpb.Grants{Grants: make([]*commonpb.Grant, len(ids))}
	for i, scope := range r.Scopes {
		g := grants[scope.ConversationId]
		if g == nil {
			return nil, p.NotMember
		}
		if g.MembershipEpoch != scope.MembershipEpoch {
			return nil, p.Stale
		}
		out.Grants[i] = g
	}
	return out, nil
}

func validGroupID(cid string) bool { return strings.HasPrefix(cid, "g-") && p.ValidID(cid) }

func check(g *commonpb.Grant, epoch int64, send bool) error {
	switch {
	case g == nil:
		return p.NotMember
	case g.MembershipEpoch != epoch:
		return p.Stale
	case send && !g.CanSend:
		return muted
	}
	return nil
}

func (s *Service) CheckGroupAccess(ctx context.Context, r *commonpb.AccessQuery) (*commonpb.Grant, error) {
	id := p.Who(ctx)
	uid := id.UID
	if !validGroupID(r.GetConversationId()) || !p.ValidID(uid) || len(r.MentionIds) > 100 {
		return nil, p.Invalid
	}
	// A queued quote or mention still uses this individual access method.
	// Its reconstructed sender has no client session or device attached.
	q := s.authorization(r.Action == "send" && id.Session == "" && id.Device == "")
	if len(r.MentionIds) == 0 {
		g, err := s.lookupOne(ctx, q, r.ConversationId, uid)
		if err != nil {
			return nil, err
		}
		if err := check(g, r.MembershipEpoch, r.Action != "read"); err != nil {
			return nil, err
		}
		return g, nil
	}
	users := make([]string, 1, 1+len(r.MentionIds))
	users[0] = uid
	for _, id := range r.MentionIds {
		if !p.ValidID(id) {
			return nil, p.Invalid
		}
		users = append(users, id)
	}
	grants, err := s.currentGrants(ctx, q, r.ConversationId, users)
	if err != nil {
		return nil, err
	}
	g := grants[uid]
	if err := check(g, r.MembershipEpoch, r.Action != "read"); err != nil {
		return nil, err
	}
	for i, id := range r.MentionIds {
		if grants[id] == nil || slices.Contains(r.MentionIds[:i], id) {
			return nil, invalidMention
		}
	}
	return g, nil
}

// BatchCheckGroupAccess is a private writer method. Never expose per-user
// decisions through an authenticated gateway request. A storage error fails
// the RPC, leaving the whole batch for retry, not a permanent business denial.
func (s *Service) BatchCheckGroupAccess(ctx context.Context, r *grouppb.SendAccessBatch) (*grouppb.SendDecisions, error) {
	id := p.Who(ctx)
	if id.Session != "" || id.Device != "" {
		return nil, p.Forbidden
	}
	return s.batchCheck(ctx, r, true, 64)
}

// BatchCheckReaders serves Message's internal receipt validation. Read
// permission intentionally excludes mute status and cannot authorize sends.
func (s *Service) BatchCheckReaders(ctx context.Context, r *grouppb.SendAccessBatch) (*grouppb.SendDecisions, error) {
	return s.batchCheck(ctx, r, false, 128)
}

func (s *Service) batchCheck(ctx context.Context, r *grouppb.SendAccessBatch, send bool, limit int) (*grouppb.SendDecisions, error) {
	if !validGroupID(r.GetConversationId()) || len(r.Senders) == 0 || len(r.Senders) > limit || r.Senders[0].GetUserId() != p.UID(ctx) {
		return nil, p.Invalid
	}
	users := make([]string, len(r.Senders))
	for i, v := range r.Senders {
		if !p.ValidID(v.GetUserId()) {
			return nil, p.Invalid
		}
		users[i] = v.UserId
	}
	var grants map[string]*commonpb.Grant
	var err error
	if send {
		grants, err = s.writerGrants(ctx, r.ConversationId, users)
	} else {
		grants, err = s.currentGrants(ctx, s.authorization(false), r.ConversationId, users)
	}
	if err != nil {
		return nil, err
	}
	out := &grouppb.SendDecisions{ConversationId: r.ConversationId}
	for _, sender := range r.Senders {
		d := &grouppb.SendDecision{Sender: sender}
		switch err := check(grants[sender.UserId], sender.MembershipEpoch, send); err {
		case nil:
			d.Result = grouppb.SendDecision_ALLOW
		case p.NotMember:
			d.Result = grouppb.SendDecision_NOT_MEMBER
		case p.Stale:
			d.Result = grouppb.SendDecision_EPOCH_STALE
		case muted:
			d.Result = grouppb.SendDecision_MUTED
		default:
			return nil, err
		}
		out.Decisions = append(out.Decisions, d)
	}
	return out, nil
}

// A writer needs only epoch and mute state for the current transaction.
// A single primary read costs one round trip, even when a member just
// changed or the optional roster cache is down.
func (s *Service) writerGrants(ctx context.Context, cid string, users []string) (map[string]*commonpb.Grant, error) {
	release, err := s.authorization(true).acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	var rows []Member
	err = s.membershipQuery(ctx).Select("uid", "epoch", "muted").
		Where(p.Fields{"group_members.cid": cid, "uid": users}).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	grants := make(map[string]*commonpb.Grant, len(rows))
	for _, row := range rows {
		grants[row.UID] = &commonpb.Grant{MembershipEpoch: row.Epoch, CanSend: !row.Muted}
	}
	return grants, nil
}

const groupCacheTTL = 3 * time.Minute

// Resolve the version on the primary for each new request. A dated Redis
// entry, delayed event or a healthy cache during a DB outage cannot authorize.
func (s *Service) currentVersion(ctx context.Context, cid string) (int64, error) {
	var group Group
	err := s.DB.WithContext(ctx).Select("version").Where(p.Fields{"cid": cid, "dissolved": false}).Take(&group).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return 0, nil
	}
	return group.Version, err
}

func groupKey(cid string, version int64) string {
	return "qs:group:v1:" + cid + ":" + strconv.FormatInt(version, 10)
}

func (s *Service) currentGrants(ctx context.Context, queue *lookupQueue, cid string, users []string) (map[string]*commonpb.Grant, error) {
	release, err := queue.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	grants := make(map[string]*commonpb.Grant, len(users))
	if s.Cache != nil {
		version, err := s.currentVersion(ctx, cid)
		if err != nil || version == 0 {
			return nil, err
		}
		prefix := groupKey(cid, version) + ":grant:"
		keys := make([]string, len(users))
		for i, uid := range users {
			keys[i] = prefix + uid
		}
		cached := cache.GetMany(ctx, s.Cache, keys)
		for i, key := range keys {
			grant := new(commonpb.Grant)
			if data := cached[key]; len(data) == 0 || proto.Unmarshal(data, grant) != nil ||
				grant.ConversationId != cid || grant.MemberVersion != version || grant.MembershipEpoch < 1 {
				break
			}
			grants[users[i]] = grant
			if i == len(keys)-1 {
				p.Count("group_grants_hit")
				return grants, nil
			}
		}
		// The version may change while Redis is being queried. Reload the
		// entire batch in one statement to avoid mixing membership snapshots.
		clear(grants)
	}
	var rows []membership
	q := s.membershipQuery(ctx).Where(p.Fields{"group_members.cid": cid, "uid": users})
	if err := q.Find(&rows).Error; err != nil {
		return nil, err
	}
	p.Count("group_grants_origin")
	values := make(map[string][]byte, len(rows))
	for _, row := range rows {
		g := row.grant()
		grants[row.UID] = g
		if s.Cache != nil {
			if data, err := proto.Marshal(g); err == nil {
				values[groupKey(cid, row.Version)+":grant:"+row.UID] = data
			}
		}
	}
	cache.SetMany(ctx, s.Cache, values, groupCacheTTL)
	return grants, nil
}
