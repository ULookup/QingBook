// Package message is the stateless policy boundary for timeline content.
package message

import (
	"context"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/rivo/uniseg"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	p "qingbook/internal/platform"
	"qingbook/internal/rpc/access"
	"qingbook/internal/rpc/account"
	commonpb "qingbook/internal/rpc/proto"
	authpb "qingbook/internal/services/auth/proto"
	conversationpb "qingbook/internal/services/conversation/proto"
	friendpb "qingbook/internal/services/friend/proto"
	grouppb "qingbook/internal/services/group/proto"
	messagestorepb "qingbook/internal/services/message-store/proto"
	messagepb "qingbook/internal/services/message/proto"
	searchpb "qingbook/internal/services/search/proto"
	"qingbook/internal/writequeue"
)

type WriteQueue interface {
	Enqueue(context.Context, *messagepb.Send) (writequeue.Receipt, error)
	Verify(token, uid, cid, clientID string) (writequeue.Receipt, error)
}

type Service struct {
	messagepb.UnimplementedMessageServer
	Auth         authpb.AuthClient
	Friend       friendpb.FriendClient
	Group        grouppb.GroupClient
	Store        messagestorepb.MessageStoreClient
	Search       searchpb.SearchClient
	Conversation conversationpb.ConversationClient
	Queue        WriteQueue
}

func emoji(s string) bool {
	if len(s) > 128 || uniseg.GraphemeClusterCount(s) != 1 {
		return false
	}
	r, _ := utf8.DecodeRuneInString(s)
	return r >= 0x1f000 && r <= 0x1faff || r >= 0x2600 && r <= 0x27bf || strings.ContainsRune("©®™‼⁉↔↕↖↗↘↙↩↪⌚⌛⌨⏰⭐⭕〰㊗㊙", r) || strings.HasSuffix(s, "\u20e3")
}

func validClientID(id string) bool {
	return p.ValidID(id) && !strings.HasPrefix(id, "hello-") && !strings.HasPrefix(id, "card-")
}

func validateSend(r *messagepb.Send, async bool) error {
	if r == nil || !p.ValidID(r.ConversationId) || r.ReplyTo != "" && !p.ValidID(r.ReplyTo) {
		return p.Invalid
	}
	if r.Type == "" {
		r.Type = "text"
	}
	if r.Activity != nil || r.MeetupId != "" || !validClientID(r.ClientMsgId) || len(r.MentionIds) > 100 {
		return p.Invalid
	}
	if r.Type == "image" || r.Type == "pdf" {
		if async || !p.ValidID(r.UploadId) || r.Text != "" || r.ReplyTo != "" || len(r.MentionIds) > 0 || r.ThreadRootId != "" {
			return p.Invalid
		}
		r.Text = "[图片]"
		if r.Type == "pdf" {
			if !strings.HasPrefix(r.ConversationId, "g-") {
				return p.Invalid
			}
			r.Text = "[PDF]"
		}
		return nil
	}
	if r.UploadId != "" || !p.ValidText(r.Text, 4096) || r.Type != "text" && (r.Type != "emoji" || !emoji(r.Text)) {
		return p.Invalid
	}
	if r.ThreadRootId != "" && (async || !strings.HasPrefix(r.ConversationId, "g-") || !p.ValidID(r.ThreadRootId) || r.Type != "text" || r.ReplyTo == "") {
		return p.Invalid
	}
	for _, id := range r.MentionIds {
		if !p.ValidID(id) {
			return p.Invalid
		}
	}
	return nil
}

func (s *Service) authorize(ctx context.Context, r *messagepb.Send) error {
	_, e := access.Check(ctx, s.Friend, s.Group, r.ConversationId, r.MembershipEpoch, "send", r.MentionIds...)
	if e == nil && r.ReplyTo != "" {
		ids := []string{r.ReplyTo}
		if r.ThreadRootId != "" && r.ThreadRootId != r.ReplyTo {
			ids = append(ids, r.ThreadRootId)
		}
		_, e = s.visible(ctx, &messagepb.Targets{ConversationId: r.ConversationId, MessageIds: ids})
	}
	return e
}

func (s *Service) SendMessage(ctx context.Context, r *messagepb.Send) (*messagepb.Commit, error) {
	return s.send(ctx, r, false)
}

func (s *Service) EnqueueMessage(ctx context.Context, r *messagepb.Send) (*messagepb.Commit, error) {
	if s.Queue == nil {
		return nil, status.Error(codes.FailedPrecondition, "ASYNC_DISABLED")
	}
	return s.send(ctx, r, true)
}

func (s *Service) send(ctx context.Context, r *messagepb.Send, async bool) (*messagepb.Commit, error) {
	if err := validateSend(r, async); err != nil {
		return nil, err
	}
	// A changed permission or deleted quote must not hide an earlier receipt.
	if e := s.authorize(ctx, r); e != nil {
		if status.Code(e) == codes.Unavailable || status.Code(e) == codes.DeadlineExceeded {
			return nil, e
		}
		committed, inspectErr := s.Store.InspectSend(ctx, r)
		if inspectErr == nil && (committed.Status == "COMMITTED" || async) {
			p.Count("idempotent_replay")
			return committed, nil
		}
		if status.Code(inspectErr) == codes.AlreadyExists {
			return nil, inspectErr
		}
		return nil, e
	}
	if async {
		receipt, err := s.Queue.Enqueue(ctx, r)
		if err != nil {
			return nil, err
		}
		return accepted(r.ClientMsgId, receipt), nil
	}
	return s.Store.Append(ctx, r)
}

func accepted(client string, receipt writequeue.Receipt) *messagepb.Commit {
	return &messagepb.Commit{Status: "ACCEPTED", ClientMsgId: client, ReceiptToken: receipt.Token, AcceptedAt: receipt.CreatedAt}
}

func (s *Service) GetSendResult(ctx context.Context, r *messagepb.Lookup) (*messagepb.Commit, error) {
	if r.ReceiptToken == "" {
		return s.Store.LookupCommit(ctx, r)
	}
	if s.Queue == nil {
		return nil, status.Error(codes.FailedPrecondition, "ASYNC_DISABLED")
	}
	receipt, err := s.Queue.Verify(r.ReceiptToken, p.UID(ctx), r.ConversationId, r.ClientMsgId)
	if err != nil {
		return nil, p.Invalid
	}
	result, err := s.Store.InspectReceipt(ctx, &messagestorepb.ReceiptLookup{
		ConversationId: r.ConversationId, ClientMsgId: r.ClientMsgId, Digest: receipt.Digest,
	})
	// Only an authenticated ACK can turn a missing row into ACCEPTED. A failed
	// database read or mismatched digest must propagate to the caller.
	if status.Code(err) == codes.NotFound {
		return accepted(r.ClientMsgId, receipt), nil
	}
	return result, err
}

func (s *Service) mutate(ctx context.Context, r *messagepb.Mutation, recall bool) (*messagepb.MutationResult, error) {
	if !p.ValidID(r.MessageId) || !p.ValidID(r.OperationId) || r.ExpectedVersion < 0 || r.Emoji != "" && (recall || !emoji(r.Emoji)) {
		return nil, p.Invalid
	}
	action := "react"
	if recall {
		action = "read"
	}
	g, e := access.Check(ctx, s.Friend, s.Group, r.ConversationId, r.MembershipEpoch, action)
	if e != nil {
		return nil, e
	}
	if g.Pending {
		return nil, p.Restricted
	}
	hidden, e := s.Conversation.BatchHidden(ctx, &messagepb.Targets{ConversationId: r.ConversationId, MessageIds: []string{r.MessageId}})
	if e != nil {
		return nil, e
	}
	if len(hidden.MessageIds) > 0 {
		return nil, p.Missing
	}
	return s.Store.ApplyMutation(ctx, &messagestorepb.MutationRequest{Mutation: r, Recall: recall})
}

func (s *Service) Recall(ctx context.Context, r *messagepb.Mutation) (*messagepb.MutationResult, error) {
	return s.mutate(ctx, r, true)
}

func (s *Service) SetReaction(ctx context.Context, r *messagepb.Mutation) (*messagepb.MutationResult, error) {
	return s.mutate(ctx, r, false)
}

func (s *Service) visible(ctx context.Context, r *messagepb.Targets) (*messagepb.Visible, error) {
	if len(r.MessageIds) < 1 || len(r.MessageIds) > 100 {
		return nil, p.Invalid
	}
	for _, id := range r.MessageIds {
		if !p.ValidID(id) {
			return nil, p.Invalid
		}
	}
	hidden, e := s.Conversation.BatchHidden(ctx, r)
	if e != nil {
		return nil, e
	}
	if len(hidden.MessageIds) > 0 {
		return nil, p.Missing
	}
	v, e := s.Store.ReadMetadata(ctx, r)
	if e != nil {
		return nil, e
	}
	if len(v.Messages) != len(r.MessageIds) {
		return nil, p.Missing
	}
	for _, it := range v.Messages {
		if it.Recalled {
			return nil, p.Missing
		}
	}
	return v, nil
}

func (s *Service) CheckVisible(ctx context.Context, r *messagepb.Targets) (*messagepb.Visible, error) {
	if _, e := access.Check(ctx, s.Friend, s.Group, r.ConversationId, r.MembershipEpoch, "read"); e != nil {
		return nil, e
	}
	return s.visible(ctx, r)
}

func (s *Service) PullTimeline(ctx context.Context, r *messagepb.Page) (*messagepb.Timeline, error) {
	if r.BeforeSeq != 0 || r.Query != "" || r.FromTime != 0 || r.ToTime != 0 {
		return nil, p.Invalid
	}
	return s.page(ctx, r, false)
}

func (s *Service) GetHistory(ctx context.Context, r *messagepb.Page) (*messagepb.Timeline, error) {
	if r.AfterSeq != 0 || r.Query != "" {
		return nil, p.Invalid
	}
	return s.page(ctx, r, true)
}

func (s *Service) SearchHistory(ctx context.Context, r *messagepb.Page) (*messagepb.Timeline, error) {
	if r.AfterSeq != 0 || !p.ValidText(r.Query, 128) {
		return nil, p.Invalid
	}
	return s.page(ctx, r, true)
}

func (s *Service) page(ctx context.Context, r *messagepb.Page, backwards bool) (*messagepb.Timeline, error) {
	if r.Limit < 0 || r.FromTime < 0 || r.ToTime < 0 || r.ToTime != 0 && r.FromTime > r.ToTime {
		return nil, p.Invalid
	}
	grant, e := access.Check(ctx, s.Friend, s.Group, r.ConversationId, r.MembershipEpoch, "read")
	if e != nil {
		return nil, e
	}
	var page *messagepb.Timeline
	if r.Query != "" && s.Search != nil {
		page, e = s.searchHistory(ctx, r)
	} else {
		page, e = s.Store.ReadRange(ctx, &messagestorepb.RangeRequest{Page: r, Backwards: backwards})
	}
	if e != nil {
		return nil, e
	}
	// A removal can commit between the first grant and the store reading
	// its head. Recheck the exact epoch once the page boundary is fixed, so
	// a request delayed in storage cannot return a post-removal message.
	if strings.HasPrefix(r.ConversationId, "g-") {
		grant, e = access.Check(ctx, s.Friend, s.Group, r.ConversationId, r.MembershipEpoch, "read")
		if e != nil {
			return nil, e
		}
	}
	return s.decorate(ctx, r, page, grant)
}

// The main timeline and the thread view share personal deletion, mention
// and quotation handling. A thread does not advance download or read cursors.
func (s *Service) decorate(ctx context.Context, r *messagepb.Page, page *messagepb.Timeline, grant *commonpb.Grant) (*messagepb.Timeline, error) {
	if len(page.Messages) == 0 {
		return page, nil
	}
	ids := []string{}
	for _, it := range page.Messages {
		ids = append(ids, it.MessageId)
		if it.ReplyTo != "" {
			ids = append(ids, it.ReplyTo)
		}
	}
	removed, e := s.Conversation.BatchHidden(ctx, &messagepb.Targets{ConversationId: r.ConversationId, MessageIds: ids})
	if e != nil {
		return nil, e
	}
	hidden := map[string]bool{}
	for _, id := range removed.MessageIds {
		hidden[id] = true
	}
	page.Events = slices.DeleteFunc(page.Events, func(v *messagepb.EventRef) bool { return hidden[v.MessageId] })
	page.Messages = slices.DeleteFunc(page.Messages, func(it *messagepb.Item) bool {
		return hidden[it.MessageId] || r.Query != "" && (it.Recalled || !strings.Contains(it.Text, r.Query))
	})
	var quotes, senders []string
	for _, it := range page.Messages {
		if it.ReplyTo != "" && !hidden[it.ReplyTo] {
			quotes = append(quotes, it.ReplyTo)
		}
		if it.Seq > grant.JoinedAtSeq && slices.Contains(it.MentionIds, p.UID(ctx)) && it.SenderId != p.UID(ctx) {
			senders = append(senders, it.SenderId)
			it.MentionedMe = true
		}
	}
	if len(senders) > 0 {
		rel, e := s.Friend.BatchRelations(ctx, &commonpb.IDs{UserIds: senders})
		if e != nil {
			return nil, e
		}
		for _, it := range page.Messages {
			if slices.Contains(rel.Restricted, it.SenderId) {
				it.MentionedMe = false
			}
		}
	}
	preview := map[string]string{}
	retry := false
	if len(quotes) > 0 {
		originals, e := s.Store.ReadTargets(ctx, &messagepb.Targets{ConversationId: r.ConversationId, MessageIds: quotes})
		if p.Code(e) == "ARCHIVE_UNAVAILABLE" {
			retry = true
		} else if e != nil {
			return nil, e
		}
		for _, it := range originals.GetMessages() {
			if it.Recalled {
				continue
			}
			text := []rune(it.Text)
			preview[it.MessageId] = string(text[:min(120, len(text))])
		}
	}
	for _, it := range page.Messages {
		if it.ReplyTo == "" {
			continue
		}
		it.ReplyPreview = preview[it.ReplyTo]
		it.ReplyRetryable = retry && !hidden[it.ReplyTo]
		it.ReplyUnavailable = it.ReplyPreview == "" && !it.ReplyRetryable
	}
	return page, nil
}

// PublishActivityCard is a private Calendar RPC. The reserved send key and
// immutable body let recovery finish an acknowledged or ambiguous append
// even after the publisher has lost write access.
func (s *Service) PublishActivityCard(ctx context.Context, r *messagepb.PublishCard) (*messagepb.Commit, error) {
	if r.Card == nil || !strings.HasPrefix(r.ConversationId, "g-") || !p.ValidID(r.Card.ActivityId) || r.Card.Version != 1 {
		return nil, p.Invalid
	}
	send := &messagepb.Send{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, ClientMsgId: "card-" + r.Card.ActivityId, Type: "activity", Text: "[群活动]", Activity: r.Card}
	_, err := access.Check(ctx, s.Friend, s.Group, r.ConversationId, r.MembershipEpoch, "send")
	if err == nil {
		err = account.Exists(ctx, s.Auth, p.UID(ctx))
	}
	if err != nil {
		committed, check := s.Store.InspectSend(ctx, send)
		if check == nil {
			return committed, nil
		}
		if status.Code(check) != codes.NotFound {
			return nil, check
		}
		return nil, err
	}
	return s.Store.Append(ctx, send)
}
