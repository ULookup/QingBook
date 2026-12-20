package assistant

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"

	p "qingbook/internal/platform"
	assistantpb "qingbook/internal/services/assistant/proto"
	spacepb "qingbook/internal/services/space/proto"
)

const commentInstructions = `按主题整理单串公开评论。每条只写有原话依据的一个观点或待回答的问题。对立观点和少数意见分别列出，不推测多数或共识，不给作者贴标签。保留原文数字。缺少上文时不解读依赖上文的回复。按 {"points":[{"category":"view","text":"简短要点","sources":["C1"]}]} 输出。category 为 view、support、oppose 或 question。sources 必须是输入中的评论代号，不能出现在正文。没有依据返回空数组。`

type commentInput struct {
	ID     string `json:"id"`
	Parent string `json:"parent,omitempty"`
	Text   string `json:"text"`
}

type commentOutput struct {
	Points []struct {
		Category string   `json:"category"`
		Text     string   `json:"text"`
		Sources  []string `json:"sources"`
	} `json:"points"`
}

// The prefix contains the newest authorized comments. Links to older
// parents are omitted if the parent did not fit in this request.
func commentFrame(rows []*spacepb.AIComment) map[string][]commentInput {
	aliases := make(map[string]string, len(rows))
	for i, row := range rows {
		aliases[row.CommentId] = fmt.Sprintf("C%d", i+1)
	}
	items := make([]commentInput, len(rows))
	for i, row := range rows {
		items[i] = commentInput{ID: aliases[row.CommentId], Parent: aliases[row.ParentCommentId],
			Text: privateSpan.ReplaceAllString(row.Text, "〔提及或链接〕")}
	}
	return map[string][]commentInput{"comments": items}
}

func commentVersion(postVersion string, rows []*spacepb.AIComment) string {
	var b strings.Builder
	b.WriteString(postVersion)
	for _, row := range rows {
		fmt.Fprintf(&b, ";%s/%s/%s", row.CommentId, row.ParentCommentId, row.SourceVersion)
	}
	return p.Hash([]byte(b.String()))
}

// Check the exact original input, including uncited material. A new page of
// comments is neither a replacement for these sources nor a reason to expire
// a valid historical result.
func (s *Service) validateCommentRecord(ctx context.Context, result *assistantpb.AIRecord) error {
	if len(result.SourceIds) == 0 || result.Kind != "comments" || result.RootCommentId == "" {
		return p.Missing
	}
	src, err := s.RPC.Space.GetSpaceAISources(ctx, &spacepb.SpaceAIQuery{
		PostId: result.PostId, RootCommentId: result.RootCommentId, CommentIds: result.SourceIds, VerifyOnly: true,
	})
	if err != nil {
		return err
	}
	if len(src.Comments) != len(result.SourceIds) || commentVersion(src.SourceVersion, src.Comments) != result.SourceVersion {
		return obsolete
	}
	return nil
}

var unsupportedConsensus = regexp.MustCompile(`(?i)全体|所有人|大家都|一致(?:同意|认为|赞成|反对)|达成共识|多数人|大部分人|一边倒|全票|\b(?:everyone|unanimous\w*|majority|consensus)\b|\bC[0-9]+\b`)

func verifiedPoints(output commentOutput, rows []*spacepb.AIComment) []*assistantpb.AIPoint {
	lookup := make(map[string]*spacepb.AIComment, len(rows))
	for i, row := range rows {
		lookup[fmt.Sprintf("C%d", i+1)] = row
	}
	var points []*assistantpb.AIPoint
	for _, point := range output.Points {
		if !slices.Contains([]string{"view", "support", "oppose", "question"}, point.Category) ||
			!p.ValidText(point.Text, 500) || unsupportedConsensus.MatchString(point.Text) || privateSpan.MatchString(point.Text) {
			continue
		}
		item := &assistantpb.AIPoint{Category: point.Category, Text: point.Text}
		var evidence []string
		for _, ref := range point.Sources {
			row := lookup[ref]
			if row == nil || slices.Contains(item.SourceIds, row.CommentId) {
				break
			}
			item.SourceIds = append(item.SourceIds, row.CommentId)
			evidence = append(evidence, privateSpan.ReplaceAllString(row.Text, " "))
		}
		if len(item.SourceIds) == 0 || len(item.SourceIds) != len(point.Sources) {
			continue
		}
		// Precise times and amounts must appear in the cited comments.
		numbers := fixedFigures.FindAllString(strings.Join(evidence, "\n"), -1)
		if slices.ContainsFunc(fixedFigures.FindAllString(point.Text, -1), func(num string) bool { return !slices.Contains(numbers, num) }) {
			continue
		}
		points = append(points, item)
	}
	return points
}

func (s *Service) SummarizeComments(ctx context.Context, r *assistantpb.CommentSummaryRequest) (*assistantpb.AIRecord, error) {
	if !p.ValidID(r.OperationId) || !p.ValidID(r.PostId) || !p.ValidID(r.RootCommentId) {
		return nil, p.Invalid
	}
	claim, saved, err := s.reserveAI(ctx, r.OperationId, r)
	if saved != nil || err != nil {
		return saved, err
	}
	defer s.releaseAI(ctx, claim)
	src, err := s.RPC.Space.GetSpaceAISources(ctx, &spacepb.SpaceAIQuery{PostId: r.PostId, RootCommentId: r.RootCommentId})
	if err != nil {
		return nil, err
	}
	out := &assistantpb.AIRecord{Kind: "comments", PostId: r.PostId, RootCommentId: r.RootCommentId, Partial: src.Partial,
		Notice: "可用材料不足，请查看原讨论。"}
	if len(src.Comments) == 0 {
		return out, nil
	}
	c, err := s.settings(ctx, false)
	if err != nil {
		return nil, err
	}
	count := sort.Search(len(src.Comments), func(i int) bool {
		return !fitsJSON(c.Settings, commentInstructions, commentFrame(src.Comments[:i+1]))
	})
	if count < len(src.Comments) {
		out.Partial = true
	}
	if count == 0 {
		out.Notice = "最新一条评论已超出输入上限，请查看原讨论。"
		return out, nil
	}
	used := src.Comments[:count]
	out.SourceVersion = commentVersion(src.SourceVersion, used)
	out.ToTime, out.FromTime, out.SourceCount = used[0].CreatedAt, used[count-1].CreatedAt, int32(count)
	for _, row := range used {
		out.SourceIds = append(out.SourceIds, row.CommentId)
	}
	validate := func(check context.Context) error {
		err := s.validateCommentRecord(check, out)
		if revoked(err) {
			return obsolete
		}
		return err
	}
	var output commentOutput
	if err = s.inferConfigured(ctx, c, commentInstructions, commentFrame(used), &output, validate); err != nil {
		return nil, err
	}
	if output.Points == nil {
		return nil, failed
	}
	out.Points = verifiedPoints(output, used)
	if len(out.Points) == 0 {
		return out, nil
	}
	out.Notice = "仅反映生成时的评论，请以原讨论为准。"
	if out.Partial {
		out.Notice = "仅整理生成时部分可用评论，请查看原讨论。"
	}
	return s.saveAI(ctx, claim, out)
}
