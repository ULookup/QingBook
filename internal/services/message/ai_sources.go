package message

import (
	"context"
	"slices"
	"time"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	messagestorepb "qingbook/internal/services/message-store/proto"
	messagepb "qingbook/internal/services/message/proto"
)

// GetGroupSources is the only body reader for group analysis. Neither a
// caller-supplied quote nor an identity can stand in for an original message.
// Strip authors, mentions, reactions and unrelated replies at this boundary.
func (s *Service) GetGroupSources(ctx context.Context, r *messagepb.GroupSourceQuery) (*messagepb.GroupSources, error) {
	scope := &commonpb.Scope{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch}
	ai, err := s.Group.GetGroupAI(ctx, scope)
	if err != nil {
		return nil, err
	}
	if !ai.GroupEnabled || ai.GroupVersion != r.GroupVersion {
		return nil, p.Forbidden
	}
	out := new(messagepb.GroupSources)
	ids := r.MessageIds
	var joined int64
	switch r.Purpose {
	case "select", "translation":
		if len(ids) < 1 || len(ids) > 20 || r.Purpose == "translation" && len(ids) != 1 {
			return nil, p.Invalid
		}
	case "summary":
		if len(ids) != 0 {
			return nil, p.Invalid
		}
		unread, err := s.Conversation.GetGroupUnread(ctx, scope)
		if err != nil {
			return nil, err
		}
		out.Unread, out.Since, ids = unread.Unread, unread.Since, unread.MessageIds
		if len(ids) == 0 {
			return out, nil
		}
	case "requests", "question":
		if len(ids) > 100 || r.Purpose == "question" && len(ids) != 0 || r.AsOf <= 0 || r.AsOf > p.Now()+5000 {
			return nil, p.Invalid
		}
		age := 24 * time.Hour
		if r.Purpose == "question" {
			age *= 7
		} else {
			grant, err := s.Group.CheckGroupAccess(ctx, &commonpb.AccessQuery{ConversationId: scope.ConversationId, MembershipEpoch: scope.MembershipEpoch, Action: "read"})
			if err != nil {
				return nil, err
			}
			joined = grant.JoinedAtSeq
			if len(ids) > 0 { // existing request references, never new model input
				age *= 7
			}
		}
		out.Since = r.AsOf - age.Milliseconds()
	default:
		return nil, p.Invalid
	}

	var items []*messagepb.Item
	if len(ids) > 0 {
		seen := map[string]bool{}
		for _, id := range ids {
			if !p.ValidID(id) || seen[id] {
				return nil, p.Invalid
			}
			seen[id] = true
		}
		src, err := s.Store.ReadTargets(ctx, &messagepb.Targets{ConversationId: r.ConversationId, MessageIds: ids})
		if err != nil {
			return nil, err
		}
		if len(src.Messages) != len(ids) && r.Purpose != "requests" {
			return nil, p.Missing
		}
		items = src.Messages
	} else {
		page, err := s.Store.ReadRange(ctx, &messagestorepb.RangeRequest{Backwards: true, Page: &messagepb.Page{
			ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, Limit: 100, BeforeSeq: r.BeforeSeq, ThroughSeq: r.ThroughSeq, FromTime: out.Since, ToTime: r.AsOf}})
		if err != nil {
			return nil, err
		}
		items = page.Messages
		out.ThroughSeq, out.NextBefore = page.ThroughSeq, page.NextBefore
	}
	if len(items) == 0 {
		return out, nil
	}
	refs := &messagepb.Targets{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch}
	for _, it := range items {
		refs.MessageIds = append(refs.MessageIds, it.MessageId)
		if it.ReplyTo != "" && r.Purpose != "translation" {
			refs.MessageIds = append(refs.MessageIds, it.ReplyTo)
		}
	}
	hidden, err := s.Conversation.BatchHidden(ctx, refs)
	if err != nil {
		return nil, err
	}
	masked := map[string]bool{}
	for _, id := range hidden.MessageIds {
		masked[id] = true
	}
	var replies []string
	for _, it := range items {
		if masked[it.MessageId] || it.Recalled {
			if len(ids) > 0 && r.Purpose != "requests" {
				return nil, p.Missing
			}
			continue
		}
		if it.ReplyTo != "" && !masked[it.ReplyTo] && r.Purpose != "translation" {
			replies = append(replies, it.ReplyTo)
		}
	}
	parents := map[string]*messagepb.Item{}
	if len(replies) != 0 {
		meta, err := s.Store.ReadMetadata(ctx, &messagepb.Targets{ConversationId: r.ConversationId, MessageIds: replies})
		if err != nil {
			return nil, err
		}
		for _, it := range meta.Messages {
			if !it.Recalled && (r.Purpose != "question" || it.ServerTime >= out.Since) {
				parents[it.MessageId] = it
			}
		}
	}
	if r.Purpose == "requests" {
		if err = s.directed(ctx, out, items, parents, masked, joined); err != nil {
			return nil, err
		}
	} else {
		var cards []string
		for _, it := range items {
			if it.Recalled || masked[it.MessageId] {
				continue
			}
			v := sourceItem(it)
			if parents[it.ReplyTo].GetType() == "activity" {
				v.ReplyTo = it.ReplyTo
				if !slices.Contains(cards, it.ReplyTo) {
					cards = append(cards, it.ReplyTo)
				}
			}
			out.Messages = append(out.Messages, v)
		}
		if len(cards) > 0 {
			src, err := s.Store.ReadTargets(ctx, &messagepb.Targets{ConversationId: r.ConversationId, MessageIds: cards})
			if err != nil {
				return nil, err
			}
			for _, it := range src.Messages {
				if it.Type == "activity" && it.Activity != nil && !it.Recalled {
					out.LinkedCards = append(out.LinkedCards, sourceItem(it))
				}
			}
		}
	}
	current, err := s.Group.GetGroupAI(ctx, scope)
	if err != nil {
		return nil, err
	}
	if !current.GroupEnabled || current.GroupVersion != r.GroupVersion {
		return nil, p.Forbidden
	}
	return out, nil
}

func sourceItem(it *messagepb.Item) *messagepb.Item {
	return &messagepb.Item{MessageId: it.MessageId, Seq: it.Seq, ServerTime: it.ServerTime, Type: it.Type, Text: it.Text, Activity: it.Activity}
}

// Structured mentions and actual direct replies only. A screen name in the
// body never proves the recipient. A reply marker carries no reply body.
func (s *Service) directed(ctx context.Context, out *messagepb.GroupSources, items []*messagepb.Item, parents map[string]*messagepb.Item, hidden map[string]bool, joined int64) error {
	uid := p.UID(ctx)
	var candidates []*messagepb.Item
	var senders []string
	for _, it := range items {
		if it.Recalled || hidden[it.MessageId] || it.Seq <= joined || it.Type != "text" || it.ServerTime < out.Since {
			continue
		}
		parent := parents[it.ReplyTo]
		if it.SenderId == uid {
			if parent != nil && parent.Seq > joined && parent.SenderId != uid {
				out.RepliedIds = append(out.RepliedIds, it.ReplyTo)
			}
			continue
		}
		if slices.Contains(it.MentionIds, uid) || parent != nil && parent.Seq > joined && parent.SenderId == uid {
			candidates = append(candidates, it)
			senders = append(senders, it.SenderId)
		}
	}
	if len(senders) == 0 {
		return nil
	}
	rel, err := s.Friend.BatchRelations(ctx, &commonpb.IDs{UserIds: senders})
	if err != nil {
		return err
	}
	for _, it := range candidates {
		if !slices.Contains(rel.Restricted, it.SenderId) {
			out.Messages = append(out.Messages, sourceItem(it))
		}
	}
	return nil
}
