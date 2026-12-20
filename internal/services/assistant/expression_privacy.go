package assistant

import (
	"context"
	"regexp"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	p "qingbook/internal/platform"
	assistantpb "qingbook/internal/services/assistant/proto"
	spacepb "qingbook/internal/services/space/proto"
)

const (
	privacyScope        = "只检查本人填写的文字，未检查图片和转发原文。未发现风险也不能保证安全。"
	basicNotice         = "仅完成文字基础检查。" + privacyScope
	privacyInstructions = `只分析脱敏草稿中的组合隐私风险，例如住址与固定独处时段。不要猜测或还原被遮盖的信息。返回 {"risks":[{"quote":"可单独修改的原样短语","risk":"可能暴露什么","replacement":"更安全的替代短语"}]}。quote 必须是原文中未遮盖且仅出现一次的片段，无风险返回空数组。`
)

type privacyRule struct {
	pattern                     *regexp.Regexp
	category, risk, replacement string
}

var privacyRules = []privacyRule{
	{regexp.MustCompile(`(?i)\b[0-9]{17}[0-9x]\b|\b[0-9]{15,19}\b`), "identifier", "可能暴露证件或账户编号", "〔编号〕"},
	{regexp.MustCompile(`(?i)[a-z0-9.!#$%&'*+/=?^_{}|~-]+@[a-z0-9.-]+\.[a-z]{2,}`), "email", "可能暴露邮箱地址", "〔邮箱〕"},
	{regexp.MustCompile(`(?i)(?:微信(?:号)?|微讯|wx|wechat|qq(?:号)?|电报|telegram|账号)\s*[:=是为]?\s*[a-z0-9_.-]{3,}`), "contact", "可能暴露社交账号", "〔社交账号〕"},
	{regexp.MustCompile(`(?:\+?[0-9][ ()\-.]*){6,18}[0-9]`), "phone", "可能暴露联系电话", "〔电话〕"},
	{regexp.MustCompile(`(?:[\p{Han}A-Za-z]{1,24}(?:街道|街|路|大道|巷|弄|小区|花园|公寓|大厦|村|胡同)\s*)?(?:[0-9一二三四五六七八九十百零〇甲乙丙丁A-Za-z-]{1,10}\s*(?:号楼|号院|号|弄|栋|幢|单元|楼|层|座|室|房间|室内)\s*)+`), "address", "可能暴露具体住址或门牌", "〔具体位置〕"},
	{regexp.MustCompile(`(?:门牌(?:号)?|住所|住址|家庭地址|家庭住址|房号|房间号)\s*[:=是为]?\s*[^，。！？,;；\n]{1,48}`), "address", "可能暴露具体住址或门牌", "〔具体位置〕"},
	{regexp.MustCompile(`(?i)\b\d+[a-z]?\s+(?:[a-z.'-]+\s+){1,5}(?:street|st|lane|ln|drive|dr|avenue|ave|road|rd|blvd|boulevard)\b(?:[., ]+(?:apartment|apt|unit|suite|#)[ .#]*[a-z0-9-]+)?`), "address", "可能暴露具体住址或门牌", "〔具体位置〕"},
	{privateSpan, "contact", "可能暴露联系人或个人链接", "〔提及或链接〕"},
}

// Do not guess how to restore ambiguous, obfuscated contact details. If
// clear identifiers or suspicious fragments remain, offer basic results only.
var uncertainRedaction = regexp.MustCompile(`(?i)(?:[0-9零〇一二三四五六七八九幺两壹贰叁肆伍陆柒捌玖][\s\pP\pS]*){6,}|[@＠]|(?:门牌|房号|地址|微信号|手机号|qq号|身份证|联系方式|电话)\s*(?:[=:是为]\s*)?[A-Za-z0-9零一二三四五六七八九幺]|(?:[0-9]+\s*(?:号|单元|室|弄|栋|楼))`)

// A regular time range (e.g. 18:00–20:00) is important to a combination
// check. Do not mistake it for an obfuscated phone number in the second pass.
var clockRange = regexp.MustCompile(`\b(?:[01]?[0-9]|2[0-3]):[0-5][0-9]\s*[-–—~到至]\s*(?:[01]?[0-9]|2[0-3]):[0-5][0-9]\b`)

func normalizedPrivacy(text string) string {
	// Width folding preserves rune offsets in the original editor.
	return strings.Map(func(r rune) rune {
		if r >= '！' && r <= '～' {
			return r - 0xfee0
		}
		if r == '　' {
			return ' '
		}
		return r
	}, text)
}

func safeForReview(text string) bool {
	text = normalizedPrivacy(text)
	if uncertainRedaction.MatchString(clockRange.ReplaceAllString(text, "时段")) || strings.IndexFunc(text, func(r rune) bool {
		return unicode.Is(unicode.Cf, r) || unicode.Is(unicode.Me, r)
	}) >= 0 {
		return false
	}
	for _, rule := range privacyRules {
		if rule.pattern.MatchString(text) {
			return false
		}
	}
	return true
}

func basicPrivacy(text string) *assistantpb.PrivacyReview {
	normalized := normalizedPrivacy(text)
	out := &assistantpb.PrivacyReview{BasicOnly: true, Notice: basicNotice}
	for _, rule := range privacyRules {
		for _, match := range rule.pattern.FindAllStringIndex(normalized, -1) {
			start := int32(utf8.RuneCountInString(normalized[:match[0]]))
			end := start + int32(utf8.RuneCountInString(normalized[match[0]:match[1]]))
			out.Findings = append(out.Findings, &assistantpb.PrivacyFinding{
				Start: start, End: end, Category: rule.category, Risk: rule.risk, Replacement: rule.replacement,
			})
		}
	}
	// Combine overlaps so no uncovered suffix of another hit can escape.
	sort.SliceStable(out.Findings, func(i, j int) bool {
		return out.Findings[i].Start < out.Findings[j].Start
	})
	merged := out.Findings[:0]
	for _, finding := range out.Findings {
		if n := len(merged); n > 0 && finding.Start < merged[n-1].End {
			merged[n-1].End = max(merged[n-1].End, finding.End)
			continue
		}
		merged = append(merged, finding)
	}
	out.Findings = merged
	var redacted strings.Builder
	original := []rune(text)
	start := int32(0)
	for _, f := range out.Findings {
		redacted.WriteString(string(original[start:f.Start]))
		redacted.WriteString(f.Replacement)
		start = f.End
	}
	redacted.WriteString(string(original[start:]))
	out.RedactedText = redacted.String()
	return out
}

type privacyOutput struct {
	Risks []struct {
		Quote       string `json:"quote"`
		Risk        string `json:"risk"`
		Replacement string `json:"replacement"`
	} `json:"risks"`
}

func (output privacyOutput) findings(text string, review *assistantpb.PrivacyReview) bool {
	if output.Risks == nil {
		return false
	}
	var suggestions []*assistantpb.PrivacyFinding
	for _, risk := range output.Risks {
		if !p.ValidText(risk.Quote, 200) || !p.ValidText(risk.Risk, 300) || !p.ValidText(risk.Replacement, 200) ||
			strings.Count(review.RedactedText, risk.Quote) != 1 || strings.Count(text, risk.Quote) != 1 ||
			!safeForReview(risk.Risk) || !safeForReview(risk.Replacement) {
			return false
		}
		start := int32(utf8.RuneCountInString(text[:strings.Index(text, risk.Quote)]))
		end := start + int32(utf8.RuneCountInString(risk.Quote))
		for _, hit := range review.Findings {
			if start < hit.End && end > hit.Start {
				return false
			}
		}
		suggestions = append(suggestions, &assistantpb.PrivacyFinding{Start: start, End: end,
			Category: "combination", Risk: risk.Risk, Replacement: risk.Replacement})
	}
	review.Findings = append(review.Findings, suggestions...)
	return true
}

func (s *Service) privacyOwner(ctx context.Context, r *assistantpb.PrivacyRequest) error {
	if r.PostId == "" {
		return nil
	}
	post, err := s.RPC.Space.GetPost(ctx, &spacepb.PostID{PostId: r.PostId})
	if err != nil {
		return err
	}
	if post.AuthorId != p.UID(ctx) {
		return p.Forbidden
	}
	if post.Version != r.ExpectedVersion {
		return obsolete
	}
	return nil
}

func (s *Service) CheckPostPrivacy(ctx context.Context, r *assistantpb.PrivacyRequest) (*assistantpb.PrivacyReview, error) {
	if r.Visibility != "public" || !p.ValidText(r.Text, 4096) || r.DraftVersion < 1 ||
		r.PostId == "" && r.ExpectedVersion != 0 || r.PostId != "" && (!p.ValidID(r.PostId) || r.ExpectedVersion < 1) {
		return nil, p.Invalid
	}
	if err := s.privacyOwner(ctx, r); err != nil {
		return nil, err
	}
	out := basicPrivacy(r.Text)
	out.DraftVersion = r.DraftVersion
	if !r.Consent && r.PreviewId == "" {
		if r.RedactedText != "" {
			return nil, p.Invalid
		}
		if err := s.advance(ctx, r.DraftVersion, false, 0); err != nil {
			return nil, err
		}
		if !safeForReview(out.RedactedText) {
			out.RedactedText = ""
			out.Reason = "REDACTION_UNCERTAIN"
			return out, nil
		}
		next := proto.Clone(r).(*assistantpb.PrivacyRequest)
		next.Consent, next.PreviewId, next.RedactedText = true, p.ID("preview"), out.RedactedText
		if err := s.rememberPreview(ctx, r.DraftVersion, p.Digest(next), ""); err != nil {
			return nil, err
		}
		out.PreviewId = next.PreviewId
		out.Notice += "同意后仅将预览中的脱敏文字交给模型检查，已发送给供应商的内容无法收回。"
		return out, nil
	}
	if !r.Consent {
		out.RedactedText = ""
		out.Reason = "DECLINED"
		return out, s.advance(ctx, r.DraftVersion, true, 0)
	}
	if !p.ValidID(r.PreviewId) || r.RedactedText != out.RedactedText || !safeForReview(out.RedactedText) {
		out.RedactedText = ""
		out.Reason = "REDACTION_UNCERTAIN"
		return out, nil
	}
	if _, err := s.checkPreview(ctx, r.DraftVersion, p.Digest(r), true); err != nil {
		return nil, err
	}
	validate := func(check context.Context) error {
		if err := s.checkDraft(check, r.DraftVersion); err != nil {
			return err
		}
		return s.privacyOwner(check, r)
	}
	var output privacyOutput
	err := s.inferJSON(ctx, privacyInstructions, map[string]string{"text": out.RedactedText}, &output, validate)
	if err != nil {
		if stale := validate(ctx); stale != nil {
			return nil, stale
		}
		switch p.Code(err) {
		case "AI_CONTEXT_STALE", "UNAUTHENTICATED", "NOT_FOUND", "FORBIDDEN":
			return nil, err
		}
		p.Result("PostPrivacyInference", err)
		out.Reason = p.Code(err)
		return out, nil
	}
	if !output.findings(r.Text, out) {
		p.Count("model_invalid_output")
		out.Reason = "MODEL_INVALID_OUTPUT"
		return out, nil
	}
	out.BasicOnly, out.Notice = false, privacyScope
	return out, nil
}
