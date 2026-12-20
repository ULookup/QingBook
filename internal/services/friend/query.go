package friend

import (
	"context"
	"errors"
	"slices"

	"gorm.io/gorm"

	p "qingbook/internal/platform"
	"qingbook/internal/rpc/account"
	commonpb "qingbook/internal/rpc/proto"
	authpb "qingbook/internal/services/auth/proto"
	friendpb "qingbook/internal/services/friend/proto"
)

func (s *Service) each(ctx context.Context, filter []string, fn func(*pair)) error {
	uid := p.UID(ctx)
	q := s.DB.WithContext(ctx)
	if len(filter) > 0 {
		q = q.Where(p.Fields{"lo": uid, "hi": filter}).Or(p.Fields{"hi": uid, "lo": filter})
	} else {
		q = q.Where(p.Fields{"lo": uid}).Or(p.Fields{"hi": uid})
	}
	var rows []ContactPair
	if err := q.Order(p.Asc("cid")).Find(&rows).Error; err != nil {
		return err
	}
	for _, row := range rows {
		x, err := row.decode()
		if err != nil {
			return err
		}
		fn(x)
	}
	return nil
}

// Account restrictions can change without a new pair version. Resolve only
// peers with a local send grant, after closing the database cursor.
func (s *Service) activePeers(ctx context.Context, ids []string) (map[string]bool, error) {
	active := make(map[string]bool, len(ids))
	for batch := range slices.Chunk(ids, 2000) {
		v, err := s.Auth.ExistingUsers(ctx, &authpb.UserLookup{UserIds: batch})
		if err != nil {
			return nil, err
		}
		for _, id := range v.UserIds {
			active[id] = true
		}
	}
	return active, nil
}

func (s *Service) ListContacts(ctx context.Context, _ *commonpb.Empty) (*friendpb.Contacts, error) {
	out := new(friendpb.Contacts)
	var peers []string
	err := s.each(ctx, nil, func(x *pair) {
		v := x.view(p.UID(ctx))
		if v.DirectAllowed {
			peers = append(peers, v.UserId)
		}
		if v.Friends || v.DirectAllowed || v.BlockedByMe || v.ApplicationId != "" || v.GreetingId != "" {
			out.Contacts = append(out.Contacts, v)
		}
	})
	if err != nil {
		return nil, err
	}
	active, err := s.activePeers(ctx, peers)
	for _, v := range out.Contacts {
		v.DirectAllowed = active[v.UserId]
	}
	return out, err
}

func (s *Service) ListDirects(ctx context.Context, _ *commonpb.Empty) (*commonpb.Grants, error) {
	out := new(commonpb.Grants)
	var peers []string
	err := s.each(ctx, nil, func(x *pair) {
		if x.History {
			v := x.grant(p.UID(ctx))
			out.Grants = append(out.Grants, v)
			if v.CanSend {
				peers = append(peers, v.PeerId)
			}
		}
	})
	if err != nil {
		return nil, err
	}
	active, err := s.activePeers(ctx, peers)
	for _, v := range out.Grants {
		v.CanSend = active[v.PeerId]
	}
	return out, err
}

func (s *Service) BatchRelations(ctx context.Context, r *commonpb.IDs) (*friendpb.Relations, error) {
	if len(r.UserIds) == 0 || len(r.UserIds) > 2000 {
		return nil, p.Invalid
	}
	out := &friendpb.Relations{BlockGenerations: map[string]int64{}}
	err := s.each(ctx, r.UserIds, func(x *pair) {
		id := x.other(p.UID(ctx))
		if x.BlockGeneration > 0 {
			out.BlockGenerations[id] = x.BlockGeneration
		}
		if x.Friends {
			out.Friends = append(out.Friends, id)
		}
		if x.blocked() {
			out.Restricted = append(out.Restricted, id)
		}
	})
	return out, err
}

func (s *Service) ResolvePair(ctx context.Context, r *commonpb.ConversationID) (*commonpb.IDs, error) {
	x, e := load(s.DB.WithContext(ctx).Where(p.Fields{"cid": r.ConversationId}))
	if e != nil {
		return nil, e
	}
	if !x.History {
		return &commonpb.IDs{}, nil
	}
	return &commonpb.IDs{UserIds: []string{x.lo, x.hi}}, nil
}

func (s *Service) CheckDirectAccess(ctx context.Context, r *commonpb.AccessQuery) (*commonpb.Grant, error) {
	if r.MembershipEpoch != 0 || len(r.MentionIds) > 0 {
		return nil, p.Invalid
	}
	x, err := load(s.DB.WithContext(ctx).Where(p.Fields{"cid": r.ConversationId}))
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, p.Restricted
	}
	if err != nil {
		return nil, err
	}
	if (p.UID(ctx) != x.lo && p.UID(ctx) != x.hi) || !x.History {
		return nil, p.Restricted
	}
	if r.Action != "read" {
		if !x.canSend() && x.Greeting.Status != pending {
			return nil, p.Restricted
		}
		if err := account.Contactable(ctx, s.Auth, x.other(p.UID(ctx))); err != nil {
			return nil, err
		}
		if !x.canSend() {
			return nil, greetingPending
		}
	}
	return x.grant(p.UID(ctx)), nil
}

// ListFriendIDs supplies feed candidates only. Space still revalidates all
// authors, including intermediate reposters, with BatchRelations on each page.
func (s *Service) ListFriendIDs(ctx context.Context, _ *commonpb.Empty) (*commonpb.IDs, error) {
	out := new(commonpb.IDs)
	err := s.each(ctx, nil, func(x *pair) {
		if x.Friends && !x.blocked() {
			out.UserIds = append(out.UserIds, x.other(p.UID(ctx)))
		}
	})
	return out, err
}

// CheckDirectReads checks only retained history, exactly like the read branch
// of CheckDirectAccess. Losing a send permission does not erase history.
func (s *Service) CheckDirectReads(ctx context.Context, r *friendpb.DirectReads) (*commonpb.Empty, error) {
	ids := r.GetConversationIds()
	if len(ids) == 0 || len(ids) > 100 {
		return nil, p.Invalid
	}
	var rows []ContactPair
	if err := s.DB.WithContext(ctx).Where(p.Fields{"cid": ids}).Find(&rows).Error; err != nil {
		return nil, err
	}
	if len(rows) != len(ids) {
		return nil, p.Restricted
	}
	uid := p.UID(ctx)
	for _, row := range rows {
		x, err := row.decode()
		if err != nil {
			return nil, err
		}
		if (uid != x.lo && uid != x.hi) || !x.History {
			return nil, p.Restricted
		}
	}
	return &commonpb.Empty{}, nil
}
