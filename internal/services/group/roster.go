package group

import (
	"context"
	"time"

	"google.golang.org/protobuf/proto"

	"qingbook/internal/cache"
	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	grouppb "qingbook/internal/services/group/proto"
)

// Both internal lists use the same immutable membership snapshot. The
// receipt path never needs the AI policy, announcement or pending requests.
func (s *Service) ListMembers(ctx context.Context, r *commonpb.Scope) (*grouppb.Membership, error) {
	current, err := s.roster(ctx, r.GetConversationId())
	if err != nil {
		return nil, err
	}
	for _, member := range current.Members {
		if member.UserId == p.UID(ctx) {
			if member.MembershipEpoch != r.MembershipEpoch {
				return nil, p.Stale
			}
			return current, nil
		}
	}
	return nil, p.NotMember
}

func (s *Service) ListMemberIDs(ctx context.Context, r *commonpb.ConversationID) (*commonpb.IDs, error) {
	current, err := s.roster(ctx, r.GetConversationId())
	if err != nil {
		return nil, err
	}
	out := &commonpb.IDs{UserIds: make([]string, len(current.Members))}
	for i, member := range current.Members {
		out.UserIds[i] = member.UserId
	}
	return out, nil
}

func (s *Service) roster(ctx context.Context, cid string) (*grouppb.Membership, error) {
	if !validGroupID(cid) {
		return nil, p.Invalid
	}
	if s.Cache == nil {
		return s.readRoster(ctx, cid)
	}
	version, err := s.currentVersion(ctx, cid)
	if err != nil {
		return nil, err
	}
	if version == 0 {
		// An empty audience lets Push acknowledge changes after dissolution.
		return &grouppb.Membership{}, nil
	}

	// Only coalesce after the caller has checked the current DB version.
	// Otherwise a just-removed member could join an older in-flight query.
	key := groupKey(cid, version) + ":members"
	ch := s.rosters.DoChan(key, func() (any, error) {
		query, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		buf := cache.Get(query, s.Cache, key)
		var hit grouppb.Membership
		if len(buf) != 0 && proto.Unmarshal(buf, &hit) == nil && hit.MemberVersion == version {
			p.Count("group_roster_hit")
			return &hit, nil
		}
		current, err := s.readRoster(query, cid)
		if err != nil {
			return nil, err
		}
		// The join may have observed a newer version. Populate its own key.
		if current.MemberVersion > 0 {
			if data, err := proto.Marshal(current); err == nil {
				cache.Set(query, s.Cache, groupKey(cid, current.MemberVersion)+":members", data, groupCacheTTL)
			}
		}
		return current, nil
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case result := <-ch:
		if result.Err != nil {
			return nil, result.Err
		}
		return result.Val.(*grouppb.Membership), nil
	}
}

func (s *Service) readRoster(ctx context.Context, cid string) (*grouppb.Membership, error) {
	p.Count("group_roster_origin")
	var rows []membership
	q := s.membershipQuery(ctx).Where(p.Fields{"group_members.cid": cid}).Order(p.Asc("uid"))
	if err := q.Find(&rows).Error; err != nil {
		return nil, err
	}
	out := &grouppb.Membership{Members: make([]*grouppb.Member, len(rows))}
	for i, row := range rows {
		out.Members[i] = row.view()
		out.MemberVersion = row.Version
	}
	return out, nil
}
