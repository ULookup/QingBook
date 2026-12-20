package assistant

import (
	"context"
	"regexp"
	"strconv"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	assistantpb "qingbook/internal/services/assistant/proto"
	friendpb "qingbook/internal/services/friend/proto"
	spacepb "qingbook/internal/services/space/proto"
)

const greetingInstructions = `只根据公开帖选段 excerpt 与本人真实意图 intent 拟一条简短、尊重对方的初次招呼。围绕帖子询问，不虚构关系、共同经历、承诺或其他个人信息。不代替发送。最多 300 字，仅返回 {"text":"招呼"}。`

var inventedFamiliarity = regexp.MustCompile(`(?i)老朋友|老同学|好久不见|还记得我|咱们(?:之前|上次|曾经)|我们(?:之前|上次|曾经|认识|见过)|一起[^，。！？\n]{0,12}过|见过面|\b(?:remember me|we (?:met|went|used to)|last time we|old friend)\b`)

func greetingError(err error) error {
	switch p.Code(err) {
	case "FORBIDDEN", "NOT_FOUND", "CONTACT_RESTRICTED", "GREETING_PENDING", "RATE_LIMITED":
		return p.Restricted
	}
	return err
}

func greetingStatus(contact *friendpb.Contact) *assistantpb.SpaceGreetingStatus {
	return &assistantpb.SpaceGreetingStatus{UserId: contact.UserId, GreetingId: contact.GreetingId,
		GreetingStatus: contact.GreetingStatus, ApplicationId: contact.ApplicationId,
		ApplicationStatus: contact.ApplicationStatus, ConversationId: contact.ConversationId}
}

func (s *Service) greetingScope(ctx context.Context, query *spacepb.SpaceAIQuery) (*spacepb.SpaceAISources, *friendpb.GreetingCheck, error) {
	src, err := s.RPC.Space.GetSpaceAISources(ctx, query)
	if err != nil {
		return nil, nil, greetingError(err)
	}
	check, err := s.RPC.Friend.CheckGreeting(ctx, &commonpb.UserID{UserId: src.AuthorId})
	if err != nil {
		return nil, nil, greetingError(err)
	}
	return src, check, nil
}

func greetingVersion(src *spacepb.SpaceAISources, check *friendpb.GreetingCheck) string {
	return p.CommandKey(src.AuthorId, src.SourceVersion, strconv.FormatInt(check.Version, 10))
}

func (s *Service) DraftSpaceGreeting(ctx context.Context, r *assistantpb.SpaceGreetingRequest) (*assistantpb.SpaceGreetingPreview, error) {
	if !p.ValidID(r.PostId) || r.ExpectedVersion < 1 || !p.ValidText(r.Intent, 300) || r.EditedText != "" && !p.ValidText(r.EditedText, 300) {
		return nil, p.Invalid
	}
	if err := s.advance(ctx, r.DraftVersion, false, 0); err != nil {
		return nil, err
	}
	src, check, err := s.greetingScope(ctx, &spacepb.SpaceAIQuery{
		PostId: r.PostId, ExpectedVersion: r.ExpectedVersion, SelectionStart: r.SelectionStart, SelectionEnd: r.SelectionEnd,
	})
	if err != nil {
		return nil, err
	}
	out := &assistantpb.SpaceGreetingPreview{DraftVersion: r.DraftVersion, PostId: r.PostId, UserId: src.AuthorId}
	if check.Existing != nil {
		out.Existing = greetingStatus(check.Existing)
		return out, nil
	}
	version := greetingVersion(src, check)
	out.Text = r.EditedText
	if out.Text == "" {
		validate := func(at context.Context) error {
			if err := s.checkDraft(at, r.DraftVersion); err != nil {
				return err
			}
			latest, relation, err := s.greetingScope(at, &spacepb.SpaceAIQuery{PostId: r.PostId, VerifyOnly: true})
			if err != nil {
				return err
			}
			if relation.Existing != nil || greetingVersion(latest, relation) != version {
				return obsolete
			}
			return nil
		}
		var candidate struct {
			Text string `json:"text"`
		}
		input := map[string]string{"excerpt": src.Excerpt, "intent": r.Intent}
		if err := s.inferJSON(ctx, greetingInstructions, input, &candidate, validate); err != nil {
			return nil, err
		}
		if !p.ValidText(candidate.Text, 300) || inventedFamiliarity.MatchString(candidate.Text) {
			return nil, changedMeaning
		}
		out.Text = candidate.Text
	}
	out.PreviewId = p.ID("preview")
	if err = s.rememberPreview(ctx, r.DraftVersion, p.Digest(out), version); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Service) SendSpaceGreeting(ctx context.Context, r *assistantpb.SpaceGreetingConfirmation) (*assistantpb.SpaceGreetingStatus, error) {
	if !p.ValidID(r.OperationId) || !p.ValidID(r.PreviewId) || !p.ValidID(r.PostId) || !p.ValidID(r.UserId) ||
		r.DraftVersion < 1 || !p.ValidText(r.Text, 300) {
		return nil, p.Invalid
	}
	proof := p.Digest(&assistantpb.SpaceGreetingPreview{DraftVersion: r.DraftVersion, PreviewId: r.PreviewId,
		PostId: r.PostId, UserId: r.UserId, Text: r.Text})
	version, err := s.checkPreview(ctx, r.DraftVersion, proof, false)
	if err != nil {
		return nil, err
	}
	src, relation, err := s.greetingScope(ctx, &spacepb.SpaceAIQuery{PostId: r.PostId, VerifyOnly: true})
	if err != nil {
		return nil, err
	}
	if src.AuthorId != r.UserId {
		return nil, p.Restricted
	}
	if relation.Existing != nil {
		// An intervening request owns the only verification slot.
		return greetingStatus(relation.Existing), nil
	}
	if greetingVersion(src, relation) != version {
		return nil, obsolete
	}
	contact, err := s.RPC.Friend.SendGreeting(ctx, &friendpb.ContactRequest{
		UserId: src.AuthorId, Source: "space", Text: r.Text, OperationId: r.OperationId,
	})
	if err != nil {
		return nil, greetingError(err)
	}
	return greetingStatus(contact), nil
}
