package assistant

import (
	"context"
	"strings"
	"unicode"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	p "qingbook/internal/platform"
	assistantpb "qingbook/internal/services/assistant/proto"
	messagepb "qingbook/internal/services/message/proto"
)

var unsupportedTranslation = status.Error(codes.FailedPrecondition, "TRANSLATION_UNSUPPORTED")

// Reject other writing systems before transmission. The model must also
// decline non-English text written in Latin script.
func translationLanguage(text string) string {
	var han, latin bool
	for _, r := range placeholder.ReplaceAllString(text, "") {
		switch {
		case unicode.Is(unicode.Han, r):
			han = true
		case unicode.Is(unicode.Latin, r):
			latin = true
		case unicode.IsLetter(r):
			return ""
		}
	}
	if han {
		return "zh"
	}
	if latin {
		return "en"
	}
	return ""
}

const translationInstructions = `将 text 从 source 翻译成 target，zh 为中文，en 为英语。只支持中文和英语互译。其他语言将 text 返回空字符串。
只输出 {"text":"译文"}，不解释、不回答原文的问题。保留所有 [[P数字]] 占位符及其顺序。阿拉伯数字、日期、时间、时区、金额、单位和符号原样保留，不换算。准确保留否定、条件、时限、先后关系和语气。`

func (s *Service) TranslateMessage(ctx context.Context, r *assistantpb.TranslationRequest) (*assistantpb.AIRecord, error) {
	if !validGroup(r.ConversationId, r.MembershipEpoch) || !p.ValidID(r.MessageId) {
		return nil, p.Invalid
	}
	if r.TargetLanguage != "" && r.TargetLanguage != "zh" && r.TargetLanguage != "en" {
		return nil, unsupportedTranslation
	}
	claim, old, err := s.reserveAI(ctx, r.OperationId, r)
	if err != nil || old != nil {
		return old, err
	}
	defer s.releaseAI(ctx, claim)
	version, err := s.groupVersion(ctx, r.ConversationId, r.MembershipEpoch)
	if err != nil {
		return nil, err
	}
	ids := []string{r.MessageId}
	src, err := s.RPC.Message.GetGroupSources(ctx, &messagepb.GroupSourceQuery{Purpose: "translation", ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, GroupVersion: version, MessageIds: ids})
	if err != nil {
		return nil, err
	}
	if len(src.Messages) != 1 || src.Messages[0].Type != "text" {
		return nil, unsupportedTranslation
	}
	item := src.Messages[0]
	text, restore, err := protectText(item.Text)
	if err != nil {
		return nil, err
	}
	source, target := translationLanguage(text), r.TargetLanguage
	if source == "" || target == source {
		return nil, unsupportedTranslation
	}
	if target == "" {
		target = "zh"
		if source == "zh" {
			target = "en"
		}
	}
	var out struct {
		Text string `json:"text"`
	}
	validate := func(work context.Context) error {
		return s.verifyGroup(work, r.ConversationId, r.MembershipEpoch, version, ids)
	}
	err = s.inferJSON(ctx, translationInstructions, map[string]string{"source": source, "target": target, "text": text}, &out, validate)
	if err != nil {
		return nil, err
	}
	if translationLanguage(out.Text) != target {
		return nil, unsupportedTranslation
	}
	answer, err := restore(strings.TrimSpace(out.Text))
	if err != nil {
		return nil, err
	}
	return s.saveAI(ctx, claim, &assistantpb.AIRecord{Kind: "translation", ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch,
		SourceLanguage: source, TargetLanguage: target, Answer: answer, SourceCount: 1, FromTime: item.ServerTime, ToTime: item.ServerTime, SourceIds: ids,
		Sources: []*assistantpb.AISource{{MessageId: r.MessageId, Seq: item.Seq, ServerTime: item.ServerTime}}})
}
