package message

import (
	"context"
	"strings"
	"time"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	messagestorepb "qingbook/internal/services/message-store/proto"
	messagepb "qingbook/internal/services/message/proto"
)

// GetGroupContext is deliberately narrower than GetHistory. Both initial
// extraction and rechecks verify the exact policy and current membership.
// Quote previews, senders, activity cards and other metadata never leave
// Message through this RPC.
func (s *Service) GetGroupContext(ctx context.Context, r *messagepb.GroupContextQuery) (*messagepb.GroupContext, error) {
	if !strings.HasPrefix(r.ConversationId, "g-") || !p.ValidID(r.ConversationId) || r.MembershipEpoch < 1 ||
		r.Minutes < 1 || r.Minutes > 1440 || r.Limit < 1 || r.Limit > 100 || len(r.MessageIds) > int(r.Limit) || !r.VerifyOnly && len(r.MessageIds) != 0 {
		return nil, p.Invalid
	}
	policy, err := s.Group.GetGroupAI(ctx, &commonpb.Scope{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch})
	if err != nil {
		return nil, err
	}
	if !policy.GroupEnabled || !policy.PersonalEnabled || r.GroupVersion != policy.GroupVersion || r.PersonalVersion != policy.PersonalVersion {
		return nil, p.Forbidden
	}
	out := new(messagepb.GroupContext)
	targets := &messagepb.Targets{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, MessageIds: r.MessageIds}
	if r.VerifyOnly {
		if len(targets.MessageIds) != 0 {
			_, err = s.visible(ctx, targets)
		}
		return out, err
	}
	page := &messagepb.Page{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, Limit: r.Limit, FromTime: p.Now() - int64(r.Minutes)*time.Minute.Milliseconds()}
	recent, err := s.Store.ReadRange(ctx, &messagestorepb.RangeRequest{Page: page, Backwards: true})
	if err != nil {
		return nil, err
	}
	for _, it := range recent.Messages {
		if !it.Recalled && it.Type == "text" && it.ServerTime >= page.FromTime {
			targets.MessageIds = append(targets.MessageIds, it.MessageId)
			out.Messages = append(out.Messages, &messagepb.GroupText{MessageId: it.MessageId, ServerTime: it.ServerTime, Text: it.Text})
		}
	}
	if len(targets.MessageIds) == 0 {
		return out, nil
	}
	hidden, err := s.Conversation.BatchHidden(ctx, targets)
	if err != nil {
		return nil, err
	}
	removed := map[string]bool{}
	for _, id := range hidden.MessageIds {
		removed[id] = true
	}
	visible := out.Messages[:0]
	for _, it := range out.Messages {
		if !removed[it.MessageId] {
			visible = append(visible, it)
		}
	}
	out.Messages = visible
	return out, nil
}
