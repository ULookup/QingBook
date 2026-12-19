// Package access checks direct and group conversation permissions.
package access

import (
	"context"
	"strings"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	friendpb "qingbook/internal/services/friend/proto"
	grouppb "qingbook/internal/services/group/proto"
)

func Check(ctx context.Context, friend friendpb.FriendClient, group grouppb.GroupClient, cid string, epoch int64, action string, mentions ...string) (*commonpb.Grant, error) {
	q := &commonpb.AccessQuery{ConversationId: cid, MembershipEpoch: epoch, Action: action, MentionIds: mentions}
	if !p.ValidID(cid) {
		return nil, p.Invalid
	}
	switch {
	case strings.HasPrefix(cid, "g-"):
		return group.CheckGroupAccess(ctx, q)
	case strings.HasPrefix(cid, "d-"):
		return friend.CheckDirectAccess(ctx, q)
	default:
		return nil, p.Invalid
	}
}
