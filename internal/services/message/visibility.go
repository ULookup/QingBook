package message

import (
	"context"
	"slices"
	"strings"

	p "qingbook/internal/platform"
	conversationpb "qingbook/internal/services/conversation/proto"
	grouppb "qingbook/internal/services/group/proto"
	messagepb "qingbook/internal/services/message/proto"
)

// BatchCheckVisible is private to Receipt and Calendar. The decision contains only
// verified sequence numbers, never a message body or another user's state.
func (s *Service) BatchCheckVisible(ctx context.Context, r *messagepb.ViewerBatch) (*messagepb.ViewDecisions, error) {
	cid := r.GetConversationId()
	if !p.ValidID(cid) || !strings.HasPrefix(cid, "g-") || len(r.Viewers) == 0 || len(r.Viewers) > 128 || r.Viewers[0].GetUserId() != p.UID(ctx) {
		return nil, p.Invalid
	}
	grants := &grouppb.SendAccessBatch{ConversationId: cid}
	total := 0
	for _, v := range r.Viewers {
		if !p.ValidID(v.GetUserId()) || len(v.MessageIds) == 0 || len(v.MessageIds) > 100 {
			return nil, p.Invalid
		}
		total += len(v.MessageIds)
		if total > 1024 {
			return nil, p.Invalid
		}
		for _, id := range v.MessageIds {
			if !p.ValidID(id) {
				return nil, p.Invalid
			}
		}
		grants.Senders = append(grants.Senders, &grouppb.SendAccess{UserId: v.UserId, MembershipEpoch: v.MembershipEpoch})
	}
	checked, err := s.Group.BatchCheckReaders(ctx, grants)
	if err != nil {
		return nil, err
	}
	if checked.GetConversationId() != cid || len(checked.Decisions) != len(r.Viewers) {
		return nil, p.Unavailable
	}
	out := &messagepb.ViewDecisions{Decisions: make([]*messagepb.ViewDecision, len(r.Viewers))}
	query := &conversationpb.ViewerTargets{ConversationId: cid}
	var allowed []int
	for i, d := range checked.Decisions {
		v := r.Viewers[i]
		if d.GetSender().GetUserId() != v.UserId || d.Sender.MembershipEpoch != v.MembershipEpoch {
			return nil, p.Unavailable
		}
		result := new(messagepb.ViewDecision)
		out.Decisions[i] = result
		switch d.Result {
		case grouppb.SendDecision_NOT_MEMBER:
			result.Result = messagepb.ViewDecision_NOT_MEMBER
		case grouppb.SendDecision_EPOCH_STALE:
			result.Result = messagepb.ViewDecision_EPOCH_STALE
		case grouppb.SendDecision_ALLOW:
			allowed = append(allowed, i)
			query.Viewers = append(query.Viewers, &conversationpb.ViewerTarget{UserId: v.UserId, MessageIds: v.MessageIds})
		default:
			return nil, p.Unavailable
		}
	}
	if len(allowed) == 0 {
		return out, nil
	}
	mask, err := s.Conversation.BatchViewerHidden(ctx, query)
	if err != nil {
		return nil, err
	}
	if len(mask.GetHidden()) != len(allowed) {
		return nil, p.Unavailable
	}
	var ids []string
	for j, i := range allowed {
		if mask.Hidden[j] {
			out.Decisions[i].Result = messagepb.ViewDecision_NOT_FOUND
			continue
		}
		ids = append(ids, r.Viewers[i].MessageIds...)
	}
	slices.Sort(ids)
	visible := make(map[string]int64, len(ids))
	for batch := range slices.Chunk(slices.Compact(ids), 100) {
		meta, err := s.Store.ReadMetadata(ctx, &messagepb.Targets{ConversationId: cid, MessageIds: batch})
		if err != nil {
			return nil, err
		}
		for _, m := range meta.Messages {
			if !m.Recalled {
				visible[m.MessageId] = m.Seq
			}
		}
	}
	for j, i := range allowed {
		if mask.Hidden[j] {
			continue
		}
		d := out.Decisions[i]
		d.Result = messagepb.ViewDecision_VISIBLE
		for _, id := range r.Viewers[i].MessageIds {
			seq := visible[id]
			if seq < 1 {
				d.Result = messagepb.ViewDecision_NOT_FOUND
				d.Sequences = nil
				break
			}
			d.Sequences = append(d.Sequences, seq)
		}
		slices.Sort(d.Sequences)
	}
	return out, nil
}
