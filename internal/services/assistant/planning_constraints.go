package assistant

import (
	"context"
	"time"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	assistantpb "qingbook/internal/services/assistant/proto"
	calendarpb "qingbook/internal/services/calendar/proto"
	"qingbook/internal/services/calendar/schedule"
)

const constraintInstructions = `把用户输入解析成一次约时间的约束。只返回 {"from":"带当地偏移的RFC3339","to":"带当地偏移的RFC3339","duration_minutes":60,"weekdays":[0,6],"earliest_start":0,"latest_end":0,"preferred_start":0,"missing":[]}。
范围不超过14天，星期日为0，星期六为6。没有星期限制用空数组。每天时间均为从午夜起的分钟数，不限填0。偏好为软约束。
相对日期以输入中的当地时间为准。缺少范围填空字符串，缺少时长填0。未确定的字段放入missing，不猜测。`

func (s *Service) ParseTimeConstraints(ctx context.Context, r *assistantpb.TimePreference) (*calendarpb.TimeConstraints, error) {
	loc, err := schedule.Zone(r.TimeZone)
	if err != nil || !p.ValidText(r.Text, 1000) || r.ConversationId == "" && r.MembershipEpoch != 0 {
		return nil, p.Invalid
	}
	result := &calendarpb.TimeConstraints{TimeZone: r.TimeZone}
	var validate func(context.Context) error
	if r.ConversationId != "" {
		validate = func(work context.Context) error {
			if _, err := s.RPC.Group.CheckGroupAccess(work, &commonpb.AccessQuery{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, Action: "send"}); err != nil {
				return err
			}
			ai, err := s.RPC.Group.GetGroupAI(work, &commonpb.Scope{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch})
			if err != nil {
				return err
			}
			if !ai.GroupEnabled || result.GroupVersion != 0 && ai.GroupVersion != result.GroupVersion {
				return p.Forbidden
			}
			result.GroupVersion = ai.GroupVersion
			return nil
		}
		if err = validate(ctx); err != nil {
			return nil, err
		}
	}
	input := map[string]string{"text": r.Text, "time_zone": r.TimeZone, "now": time.Now().In(loc).Format(time.RFC3339)}
	var out struct {
		From      string   `json:"from"`
		To        string   `json:"to"`
		Duration  int32    `json:"duration_minutes"`
		Weekdays  []int32  `json:"weekdays"`
		Earliest  int32    `json:"earliest_start"`
		Latest    int32    `json:"latest_end"`
		Preferred int32    `json:"preferred_start"`
		Missing   []string `json:"missing"`
	}
	if err = s.inferJSON(ctx, constraintInstructions, input, &out, validate); err != nil {
		return nil, err
	}
	result.DurationMinutes, result.Weekdays = out.Duration, out.Weekdays
	result.EarliestStart, result.LatestEnd, result.PreferredStart = out.Earliest, out.Latest, out.Preferred
	if result.FromTime, err = schedule.ParseLocal(out.From, loc); err != nil {
		result.Missing = append(result.Missing, "from_time")
	}
	if result.ToTime, err = schedule.ParseLocal(out.To, loc); err != nil {
		result.Missing = append(result.Missing, "to_time")
	}
	if out.Duration < 1 {
		result.Missing = append(result.Missing, "duration_minutes")
	}
	if len(result.Missing) == 0 {
		if _, err = schedule.ValidateRange(result); err != nil {
			return nil, p.Invalid
		}
		if len(out.Missing) > 0 {
			result.Missing = []string{"constraints"}
		}
	}
	return result, nil
}
