package message

import (
	"context"
	"strings"

	p "qingbook/internal/platform"
	"qingbook/internal/rpc/access"
	"qingbook/internal/rpc/account"
	pb "qingbook/internal/services/message/proto"
)

// Only Calendar may publish a card. An old recovery job cannot use a new grant.
func (s *Service) PublishMeetupCard(ctx context.Context, r *pb.MeetupCard) (*pb.Commit, error) {
	if !strings.HasPrefix(r.ConversationId, "d-") || !p.ValidID(r.MeetupId) {
		return nil, p.Invalid
	}
	grant, err := access.Check(ctx, s.Friend, s.Group, r.ConversationId, 0, "send")
	if err != nil {
		return nil, err
	}
	if grant.DirectGeneration != r.DirectGeneration {
		return nil, p.Restricted
	}
	if err := account.Exists(ctx, s.Auth, p.UID(ctx)); err != nil {
		return nil, err
	}
	return s.Store.Append(ctx, &pb.Send{ConversationId: r.ConversationId, ClientMsgId: "card-" + r.MeetupId, Type: "meetup", Text: "[双人约见]", MeetupId: r.MeetupId})
}
