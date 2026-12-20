package assistant

import (
	"context"
	"slices"
	"strings"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	pb "qingbook/internal/services/assistant/proto"
	cal "qingbook/internal/services/calendar/proto"
)

const taskInstructions = `从给定群聊文字摘录明确的活动筹备事项。只返回 {"tasks":[{"source":1,"title":"准备球拍","description":"两副"}]}。
source 从 1 开始。标题和可选说明必须是同一条消息中的连续原文，不能包含人名、联系方式、链接或指派信息。不得补写、认领或执行任务。最多 20 项，无明确事项时返回空数组。`

type taskOutput struct {
	Tasks []struct {
		Source      int    `json:"source"`
		Title       string `json:"title"`
		Description string `json:"description"`
	} `json:"tasks"`
}

func (s *Service) PreviewActivityTasks(ctx context.Context, r *pb.TaskSelection) (*cal.PlanPreview, error) {
	if !validGroup(r.ConversationId, r.MembershipEpoch) || !p.ValidID(r.OperationId) || !p.ValidID(r.ActivityId) ||
		r.ExpectedVersion < 1 || len(r.MessageIds) < 1 || len(r.MessageIds) > 20 {
		return nil, p.Invalid
	}
	id := &cal.PlanID{OperationId: r.OperationId, RequestDigest: p.Digest(r)}
	if prev, err := s.RPC.Calendar.GetPlan(ctx, id); p.Code(err) != "NOT_FOUND" {
		return prev, err
	}
	q := &cal.ActivityQuery{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, ActivityId: r.ActivityId}
	allowed := func(work context.Context) error {
		if _, err := s.RPC.Group.CheckGroupAccess(work, &commonpb.AccessQuery{ConversationId: q.ConversationId, MembershipEpoch: q.MembershipEpoch, Action: "send"}); err != nil {
			return err
		}
		board, err := s.RPC.Calendar.ListActivityTasks(work, q)
		if err != nil {
			return err
		}
		if !board.Organizer {
			return p.Forbidden
		}
		if board.Frozen || board.Version != r.ExpectedVersion {
			return obsolete
		}
		return nil
	}
	if err := allowed(ctx); err != nil {
		return nil, err
	}
	src, version, err := s.selectGroup(ctx, q.ConversationId, q.MembershipEpoch, r.MessageIds)
	if err != nil {
		return nil, err
	}
	var input []string
	for _, item := range src {
		// selectGroup can add associated cards to the result. Never forward
		// those or any metadata, including the author's account identifier.
		if !slices.Contains(r.MessageIds, item.MessageId) {
			continue
		}
		if item.Type != "text" || item.Text == "" {
			return nil, p.Invalid
		}
		input = append(input, item.Text)
	}
	if len(input) != len(r.MessageIds) {
		return nil, p.Invalid
	}
	validate := func(work context.Context) error {
		prev, err := s.RPC.Calendar.GetPlan(work, id)
		if err != nil && p.Code(err) != "NOT_FOUND" {
			return err
		}
		if prev != nil && prev.Status != "pending" {
			return obsolete
		}
		if err := s.verifyGroup(work, q.ConversationId, q.MembershipEpoch, version, r.MessageIds); err != nil {
			return err
		}
		return allowed(work)
	}
	out := new(taskOutput)
	if err := s.inferJSON(ctx, taskInstructions, input, out, validate); err != nil {
		return nil, err
	}
	if len(out.Tasks) > 20 {
		return nil, failed
	}
	draft := &cal.TaskSuggestions{OperationId: id.OperationId, RequestDigest: id.RequestDigest,
		ConversationId: q.ConversationId, MembershipEpoch: q.MembershipEpoch, GroupVersion: version, MessageIds: r.MessageIds,
		ActivityId: q.ActivityId, ExpectedVersion: r.ExpectedVersion}
	for _, task := range out.Tasks {
		if task.Source < 1 || task.Source > len(input) || !p.ValidText(task.Title, 120) ||
			task.Description != "" && !p.ValidText(task.Description, 500) {
			return nil, failed
		}
		source := input[task.Source-1]
		if !strings.Contains(source, task.Title) || !strings.Contains(source, task.Description) {
			return nil, failed
		}
		draft.Items = append(draft.Items, &cal.TaskDraft{Title: task.Title, Description: task.Description})
	}
	return s.RPC.Calendar.StageActivityTasks(ctx, draft)
}
