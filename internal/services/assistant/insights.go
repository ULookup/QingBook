package assistant

import (
	"context"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	p "qingbook/internal/platform"
	assistantpb "qingbook/internal/services/assistant/proto"
	messagepb "qingbook/internal/services/message/proto"
)

const (
	noSummary            = "这段时间没有可总结的消息。"
	noEvidence           = "当前可查范围没有足够依据。"
	summaryInstructions  = `按时间顺序整理本群未读文字。选出可代表结论的关键原话，按主题去重，分为 confirmed 已确定、changed 有变更、pending 待讨论。疑问、提议、分歧归入 pending，不视为正式变更。不推测发言者、日期或地点，不承诺任何操作。保留原文数字。每项 text 必须逐字摘录一条消息中连续的关键原话，不加引号或改写，保留条件和否定词，附这一条消息的原始编号，格式 {"points":[{"category":"pending","text":"原文连续摘录","sources":[1]}]}。没有依据时 points 为空。`
	questionInstructions = `根据 messages 中的文字回答 question。挑选直接回答问题的原文，每项 text 必须逐字摘录同一条消息中连续的文字，不要改写、补字或加引号，每项只附该消息编号。不得引用提问本身。报名与截止条件须有明确原话。冲突说法分别摘录并标为 pending，不以最后发言定论。格式 {"points":[{"category":"answer","text":"原文连续摘录","sources":[1]}]}，category 只能是 answer 或 pending。没有依据时 points 为空。`
)

type evidenceInput struct {
	Question string         `json:"question,omitempty"`
	Messages []numberedText `json:"messages"`
}

type evidenceOutput struct {
	Points []struct {
		Category string `json:"category"`
		Text     string `json:"text"`
		Sources  []int  `json:"sources"`
	} `json:"points"`
}

func evidenceFrame(question string, items []*messagepb.Item) evidenceInput {
	in := evidenceInput{Question: privateSpan.ReplaceAllString(question, "〔提及或链接〕")}
	for i, it := range items {
		in.Messages = append(in.Messages, numberedText{ID: i + 1, Text: sourceText(it)})
	}
	return in
}

var tentative = regexp.MustCompile(`(?i)[?？]|要不|建议|不如|能否|是否|考虑|可不可以|暂定|\b(?:maybe|perhaps|suggest|could we|shall we)\b`)

// The model selects a relevant excerpt, but the server renders the source
// sentence. In particular, selecting "周五截止" from "不是周五截止，而是周四截止"
// must never reverse the answer. Ambiguous or invented quotes are discarded.
func excerpt(source, quote string) string {
	if !p.ValidText(quote, 500) || !strings.Contains(source, quote) {
		return ""
	}
	quote = strings.TrimSpace(quote)
	if source == quote {
		return quote
	}
	if strings.Count(source, quote) > 1 {
		return ""
	}
	i := strings.Index(source, quote)
	const stops = "。！？!?；;\n"
	start := strings.LastIndexAny(source[:i], stops)
	if start >= 0 {
		_, size := utf8.DecodeRuneInString(source[start:])
		start += size
	} else {
		start = 0
	}
	end := i + len(quote)
	last, _ := utf8.DecodeLastRuneInString(quote)
	if !strings.ContainsRune(stops, last) {
		if j := strings.IndexAny(source[end:], stops); j >= 0 {
			end += j
		} else {
			end = len(source)
		}
	}
	sentence := strings.TrimSpace(source[start:end])
	if !p.ValidText(sentence, 500) {
		return ""
	}
	return sentence
}

func supportedPoints(question bool, out evidenceOutput, items []*messagepb.Item) []*assistantpb.AIPoint {
	var points []*assistantpb.AIPoint
	seen := make(map[string]bool)
	for _, point := range out.Points {
		if len(point.Sources) != 1 || point.Sources[0] < 1 || point.Sources[0] > len(items) {
			continue
		}
		if question {
			if point.Category != "answer" && point.Category != "pending" {
				continue
			}
		} else if !slices.Contains([]string{"confirmed", "changed", "pending"}, point.Category) {
			continue
		}
		item := items[point.Sources[0]-1]
		source := sourceText(item)
		text := excerpt(source, point.Text)
		key := strings.TrimRight(text, "。.！!")
		if key == "" || seen[key] {
			continue
		}
		seen[key] = true
		if item.ReplyTo != "" || tentative.MatchString(source) {
			point.Category = "pending"
		}
		points = append(points, &assistantpb.AIPoint{Category: point.Category, Text: text, SourceIds: []string{item.MessageId}})
	}
	if question && len(points) > 0 {
		points = checkDeadlines(points, items, seen)
	}
	return points
}

var (
	deadlineLabel = regexp.MustCompile(`(?i)截止|截至|最晚|\bdeadline\b`)
	deadlineTime  = regexp.MustCompile(`(?i)(?:星期|礼拜|周)[一二三四五六日天]|\d{1,2}[:：]\d\d|\d{1,2}[点时月日号]|\b(?:monday|tuesday|wednesday|thursday|friday|saturday|sunday)\b`)
)

// When two otherwise identical deadline statements differ only in time,
// show both originals even if the model chose just the latest statement.
// Keep different events separate and never create an answer from no citation.
func checkDeadlines(points []*assistantpb.AIPoint, items []*messagepb.Item, seen map[string]bool) []*assistantpb.AIPoint {
	for _, point := range points {
		if !deadlineLabel.MatchString(point.Text) || !deadlineTime.MatchString(point.Text) {
			continue
		}
		original := strings.TrimRight(point.Text, "。.！!")
		key := deadlineTime.ReplaceAllString(original, "#")
		for _, item := range items {
			text := strings.TrimRight(strings.TrimSpace(sourceText(item)), "。.！!")
			if text == original || !p.ValidText(text, 500) || !deadlineTime.MatchString(text) || deadlineTime.ReplaceAllString(text, "#") != key {
				continue
			}
			point.Category = "pending"
			if !seen[text] {
				seen[text] = true
				points = append(points, &assistantpb.AIPoint{Category: "pending", Text: text, SourceIds: []string{item.MessageId}})
			}
		}
	}
	return points
}

func (s *Service) SummarizeGroup(ctx context.Context, r *assistantpb.GroupSummaryRequest) (*assistantpb.AIRecord, error) {
	return s.groupInsight(ctx, r, r.OperationId, &assistantpb.AIRecord{Kind: "summary", ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch}, nil)
}

func (s *Service) AskGroup(ctx context.Context, r *assistantpb.GroupQuestion) (*assistantpb.AIRecord, error) {
	return s.askGroup(ctx, r, nil)
}

// Group answers are grounded in complete source sentences and current
// activity cards. Only progress is safe to send before verification.
func (s *Service) AskGroupStream(r *assistantpb.GroupQuestion, stream assistantpb.Assistant_AskGroupStreamServer) error {
	result, err := s.askGroup(stream.Context(), r, func(stage string, version int64) error {
		if stage == "searching" {
			if err := stream.SetHeader(metadata.Pairs("x-qingbook-ai-version", strconv.FormatInt(version, 10))); err != nil {
				return err
			}
		}
		return stream.Send(&assistantpb.GroupUpdate{Body: &assistantpb.GroupUpdate_Progress{Progress: stage}})
	})
	if err != nil {
		return err
	}
	return stream.Send(&assistantpb.GroupUpdate{Body: &assistantpb.GroupUpdate_FinalRecord{FinalRecord: result}})
}

func (s *Service) askGroup(ctx context.Context, r *assistantpb.GroupQuestion, progress func(string, int64) error) (*assistantpb.AIRecord, error) {
	if !p.ValidText(r.Question, 500) {
		return nil, p.Invalid
	}
	return s.groupInsight(ctx, r, r.OperationId, &assistantpb.AIRecord{Kind: "question", ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, Question: r.Question}, progress)
}

func (s *Service) groupInsight(ctx context.Context, req proto.Message, op string, result *assistantpb.AIRecord, progress func(string, int64) error) (*assistantpb.AIRecord, error) {
	claim, old, err := s.reserveAI(ctx, op, req)
	if err != nil || old != nil {
		return old, err
	}
	defer s.releaseAI(ctx, claim)
	version, err := s.groupVersion(ctx, result.ConversationId, result.MembershipEpoch)
	if err != nil {
		return nil, err
	}
	c, err := s.settings(ctx, false)
	if err != nil {
		return nil, err
	}
	if progress != nil {
		if err = progress("searching", version); err != nil {
			return nil, err
		}
	}
	result.WindowEnd = p.Now()
	q := &messagepb.GroupSourceQuery{ConversationId: result.ConversationId, MembershipEpoch: result.MembershipEpoch, GroupVersion: version, Purpose: result.Kind, AsOf: result.WindowEnd}
	isQuestion := result.Kind == "question"
	var chosen []evidence
	instructions := summaryInstructions
	if isQuestion {
		instructions = questionInstructions
		chosen, err = s.questionEvidence(ctx, q, result)
	} else {
		chosen, err = s.unreadEvidence(ctx, q, result)
	}
	if err != nil {
		return nil, err
	}
	if len(chosen) == 0 {
		result.Notice = noSummary
		if isQuestion {
			result.Answer, result.Notice = noEvidence, noEvidence
		}
		return result, nil
	}
	if progress != nil {
		if err = progress("verifying", version); err != nil {
			return nil, err
		}
	}
	// Cut whole low-priority messages, then restore chronological order.
	n := sort.Search(len(chosen), func(i int) bool {
		items := bindEvidence(new(assistantpb.AIRecord), chosen[:i+1])
		return !fitsJSON(c.Settings, instructions, evidenceFrame(result.Question, items))
	})
	if n == 0 {
		return nil, tooLarge
	}
	result.Partial = result.Partial || n < len(chosen)
	items := bindEvidence(result, chosen[:n])
	valid := func(work context.Context) error {
		return s.verifyGroup(work, result.ConversationId, result.MembershipEpoch, version, result.SourceIds)
	}
	var out evidenceOutput
	if len(items) > 0 {
		if err = s.inferConfigured(ctx, c, instructions, evidenceFrame(result.Question, items), &out, valid); err != nil {
			return nil, err
		}
		if out.Points == nil {
			return nil, failed
		}
	}
	official, err := s.officialPoints(ctx, result)
	if err != nil {
		return nil, err
	}
	result.Points = append(official, supportedPoints(isQuestion, out, items)...)
	if err = valid(ctx); err != nil {
		return nil, err
	}
	if len(result.Points) == 0 {
		result.Notice = noEvidence
		if isQuestion {
			result.Answer = noEvidence
		}
		return result, nil
	}
	labels := map[string]string{"confirmed": "已确定", "changed": "有变更", "pending": "待讨论"}
	if isQuestion {
		labels["pending"] = "待确认"
	}
	var lines []string
	for _, point := range result.Points {
		label := labels[point.Category]
		if label != "" {
			lines = append(lines, "【"+label+"】"+point.Text)
		} else {
			lines = append(lines, point.Text)
		}
	}
	result.Answer = strings.Join(lines, "\n")
	result.Notice = "仅反映生成时的内容，正式安排以最新活动卡为准。"
	return s.saveAI(ctx, claim, result)
}
