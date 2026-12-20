package assistant

import (
	"cmp"
	"context"
	"regexp"
	"slices"
	"strings"
	"time"

	assistantpb "qingbook/internal/services/assistant/proto"
	calendarpb "qingbook/internal/services/calendar/proto"
	messagepb "qingbook/internal/services/message/proto"
)

// Keep only the highest scoring text and its explicit card reference.
// Scope and visibility are enforced by Message before scoring.
type evidence struct {
	item   *messagepb.Item
	linked *messagepb.Item
	score  int
}

func linkCards(page *messagepb.GroupSources) map[string]*messagepb.Item {
	out := map[string]*messagepb.Item{}
	for _, it := range page.LinkedCards {
		out[it.MessageId] = it
	}
	return out
}

func (s *Service) unreadEvidence(ctx context.Context, q *messagepb.GroupSourceQuery, result *assistantpb.AIRecord) ([]evidence, error) {
	page, err := s.RPC.Message.GetGroupSources(ctx, q)
	if err != nil {
		return nil, err
	}
	result.WindowStart = page.Since
	result.Partial = page.Unread > int64(len(page.Messages))
	links := linkCards(page)
	var chosen []evidence
	for i := len(page.Messages) - 1; i >= 0; i-- {
		it := page.Messages[i]
		if it.Type == "text" || it.Activity != nil {
			chosen = append(chosen, evidence{item: it, linked: links[it.ReplyTo]})
		}
	}
	return chosen, nil
}

var (
	askWhen          = regexp.MustCompile(`(?i)时间|几点|何时|哪天|什么时候|日期|\b(?:when|time|date)\b`)
	hasTime          = regexp.MustCompile(`(?i)[0-9]{1,2}[:：点时月日号]|[周星期][一二三四五六日天]|明天|后天|今天|\b(?:am|pm|today|tomorrow|monday|tuesday|wednesday|thursday|friday|saturday|sunday)\b`)
	askWhere         = regexp.MustCompile(`(?i)地点|场地|哪里|在哪|哪儿|地址|位置|\b(?:where|location|place)\b`)
	hasPlace         = regexp.MustCompile(`(?i)门|楼|馆|场|室|路|街|厅|集合|地铁|\b(?:gate|park|station|street|road|room)\b`)
	deadlineQuestion = regexp.MustCompile(`(?i)截止|报名|最晚|\b(?:deadline|registration|sign.?up)\b`)
)

// Reuse the local Chinese bigram / word tokenizer. Relative recency is the
// tie breaker for retrieval, never proof that a later assertion is true.
func relevance(question string) func(string) int {
	keywords := terms(question)
	when, where, deadline := askWhen.MatchString(question), askWhere.MatchString(question), deadlineQuestion.MatchString(question)
	return func(text string) int {
		n := 0
		lower := strings.ToLower(text)
		for term := range keywords {
			if strings.Contains(lower, term) {
				n += 3
			}
		}
		if deadline {
			if deadlineQuestion.MatchString(text) {
				n += 3
			}
		} else if when && hasTime.MatchString(text) || where && hasPlace.MatchString(text) {
			n++
		}
		return n
	}
}

func (s *Service) questionEvidence(ctx context.Context, q *messagepb.GroupSourceQuery, result *assistantpb.AIRecord) ([]evidence, error) {
	rank := relevance(result.Question)
	var chosen []evidence
	for {
		page, err := s.RPC.Message.GetGroupSources(ctx, q)
		if err != nil {
			return nil, err
		}
		result.WindowStart = page.Since
		links := linkCards(page)
		for _, it := range page.Messages {
			score := 0
			switch {
			case it.Type == "text":
				score = rank(it.Text)
			case it.Activity != nil:
				// Cards are compared locally using official fields only.
				card, err := s.activity(ctx, q.ConversationId, q.MembershipEpoch, &assistantpb.AISource{MessageId: it.MessageId, ActivityId: it.Activity.ActivityId})
				if err != nil {
					return nil, err
				}
				score = rank(activityText(card, true))
				if deadlineQuestion.MatchString(result.Question) && !deadlineQuestion.MatchString(card.Appointment.Description) {
					score = 0
				}
			}
			if score > 0 {
				chosen = append(chosen, evidence{item: it, linked: links[it.ReplyTo], score: score})
			}
		}
		slices.SortFunc(chosen, func(a, b evidence) int {
			if a.score != b.score {
				return cmp.Compare(b.score, a.score)
			}
			return cmp.Compare(b.item.Seq, a.item.Seq)
		})
		if len(chosen) > 20 {
			chosen = chosen[:20]
			result.Partial = true
		}
		if page.NextBefore == 0 {
			break
		}
		q.BeforeSeq, q.ThroughSeq = page.NextBefore, page.ThroughSeq
	}
	return chosen, nil
}

// Activity metadata is resolved inside the service, never sent to the model.
func activityText(card *calendarpb.Schedule, includeDetails bool) string {
	a := card.Appointment
	loc, err := time.LoadLocation(a.TimeZone)
	if err != nil {
		loc = time.UTC
	}
	start := time.UnixMilli(a.StartTime).In(loc)
	end := time.UnixMilli(a.EndTime).In(loc)
	label := "正式安排"
	if card.Status == "cancelled" {
		label = "已取消"
	}
	fields := []string{label, a.Title, start.Format("2006-01-02 15:04 MST") + " 至 " + end.Format("2006-01-02 15:04 MST"), a.Location}
	if includeDetails {
		fields = append(fields, a.Description)
	}
	return strings.Join(slices.DeleteFunc(fields, func(v string) bool { return v == "" }), " · ")
}

func addSource(result *assistantpb.AIRecord, it *messagepb.Item) {
	if slices.Contains(result.SourceIds, it.MessageId) {
		return
	}
	ref := &assistantpb.AISource{MessageId: it.MessageId, ServerTime: it.ServerTime, Seq: it.Seq}
	if it.Activity != nil {
		ref.ActivityId = it.Activity.ActivityId
	}
	result.Sources = append(result.Sources, ref)
	result.SourceIds = append(result.SourceIds, it.MessageId)
}

func bindEvidence(out *assistantpb.AIRecord, chosen []evidence) []*messagepb.Item {
	ordered := slices.Clone(chosen)
	slices.SortFunc(ordered, func(a, b evidence) int { return cmp.Compare(a.item.Seq, b.item.Seq) })
	var messages []*messagepb.Item
	out.SourceCount = int32(len(ordered))
	for _, v := range ordered {
		addSource(out, v.item)
		if v.linked != nil {
			addSource(out, v.linked)
		}
		if v.item.Type == "text" {
			messages = append(messages, v.item)
		}
		if out.FromTime == 0 || v.item.ServerTime < out.FromTime {
			out.FromTime = v.item.ServerTime
		}
		out.ToTime = max(out.ToTime, v.item.ServerTime)
	}
	return messages
}

func (s *Service) officialPoints(ctx context.Context, out *assistantpb.AIRecord) ([]*assistantpb.AIPoint, error) {
	var points []*assistantpb.AIPoint
	for _, src := range out.Sources {
		if src.ActivityId == "" {
			continue
		}
		card, err := s.activity(ctx, out.ConversationId, out.MembershipEpoch, src)
		if err != nil {
			return nil, err
		}
		src.ActivityVersion = card.Version
		if out.Kind == "question" && deadlineQuestion.MatchString(out.Question) && !deadlineQuestion.MatchString(card.Appointment.Description) {
			continue
		}
		category := "confirmed"
		if card.Version > 1 || card.Status == "cancelled" {
			category = "changed"
		}
		points = append(points, &assistantpb.AIPoint{Category: category, Text: activityText(card, out.Kind == "question"), SourceIds: []string{src.MessageId}})
	}
	return points, nil
}
