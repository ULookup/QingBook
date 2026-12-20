package assistant

import (
	"context"
	"slices"
	"strings"
	"time"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	assistantpb "qingbook/internal/services/assistant/proto"
	calendarpb "qingbook/internal/services/calendar/proto"
	"qingbook/internal/services/calendar/schedule"
)

const eventInstructions = `从选中消息提取活动字段。仅返回 {"fields":[{"field":"location","value":"东门","source":1,"quote":"东门集合","tentative":false}],"missing":[]}。
source 是该条消息的编号，quote 为逐字摘录。field 仅限 title、start_time、end_time、location、description、time_zone，非时间值取原文片段，预算与报名截止仅写入 description。
按消息自己的发送时间和给定时区换算相对日期，起止时间使用带当地偏移的 RFC3339。没有明确日期、上下午、时长或结束时间时不能猜测，缺失字段列入 missing。
冲突值分开列出，问题、假设、未确定的提议标记 tentative。change 模式不假定任何原活动信息，无法确定绝对时刻的改期建议（例如“晚半小时”）原样摘录，标记 tentative。绝不执行操作。`

type eventText struct {
	Number int    `json:"number"`
	Sent   string `json:"sent"`
	Text   string `json:"text"`
}

type eventOutput struct {
	Fields []struct {
		Field     string `json:"field"`
		Value     string `json:"value"`
		Source    int    `json:"source"`
		Quote     string `json:"quote"`
		Tentative bool   `json:"tentative"`
	} `json:"fields"`
	Missing []string `json:"missing"`
}

func (s *Service) PreviewEvent(ctx context.Context, r *assistantpb.EventSelection) (*calendarpb.PlanPreview, error) {
	if !p.ValidID(r.OperationId) || len(r.MessageIds) < 1 || len(r.MessageIds) > 20 || r.Kind == "save" && len(r.MessageIds) > 5 ||
		(r.Kind != "save" && r.Kind != "publish" && r.Kind != "change") ||
		(r.Kind == "change" && !p.ValidID(r.ActivityId)) || (r.Kind != "change" && r.ActivityId != "") ||
		(r.Kind != "save" && r.Preferences != nil) || schedule.ValidatePreferences(r.Preferences) != nil {
		return nil, p.Invalid
	}
	var zone *time.Location
	var err error
	if r.TimeZone != "" {
		zone, err = schedule.Zone(r.TimeZone)
		if err != nil {
			return nil, err
		}
	}
	id := &calendarpb.PlanID{OperationId: r.OperationId, RequestDigest: p.Digest(r)}
	if previous, err := s.RPC.Calendar.GetPlan(ctx, id); p.Code(err) != "NOT_FOUND" {
		return previous, err
	}
	items, version, err := s.selectGroup(ctx, r.ConversationId, r.MembershipEpoch, r.MessageIds)
	if err != nil {
		return nil, err
	}
	draft := &calendarpb.EventDraft{OperationId: r.OperationId, RequestDigest: id.RequestDigest, Kind: r.Kind, ConversationId: r.ConversationId,
		MembershipEpoch: r.MembershipEpoch, GroupVersion: version, ActivityId: r.ActivityId, Preferences: r.Preferences}
	var input struct {
		Kind     string      `json:"kind"`
		Zone     string      `json:"time_zone"`
		Messages []eventText `json:"messages"`
	}
	input.Kind, input.Zone = r.Kind, r.TimeZone
	var textIDs []string
	for _, item := range items {
		draft.MessageIds = append(draft.MessageIds, item.MessageId)
		if item.Activity != nil {
			if !slices.Contains(draft.ActivityIds, item.Activity.ActivityId) {
				draft.ActivityIds = append(draft.ActivityIds, item.Activity.ActivityId)
			}
			continue
		}
		if item.Type != "text" || item.Text == "" || !slices.Contains(r.MessageIds, item.MessageId) {
			return nil, p.Invalid
		}
		sent := ""
		if zone != nil {
			sent = time.UnixMilli(item.ServerTime).In(zone).Format(time.RFC3339)
		}
		input.Messages = append(input.Messages, eventText{len(textIDs) + 1, sent, item.Text})
		textIDs = append(textIDs, item.MessageId)
	}
	if len(draft.ActivityIds) > 0 && r.Kind != "change" {
		// A structured association always wins. Its contents never go to the model.
		return s.RPC.Calendar.StageEvent(ctx, draft)
	}
	if len(textIDs) == 0 {
		return nil, p.Invalid
	}
	check := func(work context.Context) error {
		current, err := s.RPC.Calendar.GetPlan(work, &calendarpb.PlanID{OperationId: r.OperationId})
		if err != nil && p.Code(err) != "NOT_FOUND" {
			return err
		}
		if current.GetStatus() == "cancelled" {
			return obsolete
		}
		if err := s.verifyGroup(work, r.ConversationId, r.MembershipEpoch, version, draft.MessageIds); err != nil {
			return err
		}
		switch r.Kind {
		case "publish":
			_, err := s.RPC.Group.CheckGroupAccess(work, &commonpb.AccessQuery{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, Action: "send"})
			return err
		case "change":
			current, err := s.RPC.Calendar.CheckActivityEdit(work, &calendarpb.ActivityQuery{ConversationId: r.ConversationId, MembershipEpoch: r.MembershipEpoch, ActivityId: r.ActivityId})
			if err != nil {
				return err
			}
			if draft.ExpectedVersion != 0 && draft.ExpectedVersion != current.Version {
				return obsolete
			}
			draft.ExpectedVersion = current.Version
		}
		return nil
	}
	if err = check(ctx); err != nil {
		return nil, err
	}
	out := new(eventOutput)
	if err = s.inferJSON(ctx, eventInstructions, input, out, check); err != nil {
		return nil, err
	}
	if err = extractEvent(draft, zone, input.Messages, textIDs, out); err != nil {
		return nil, err
	}
	return s.RPC.Calendar.StageEvent(ctx, draft)
}

func askEvent(d *calendarpb.EventDraft, field string) {
	if !slices.Contains(d.Missing, field) {
		d.Missing = append(d.Missing, field)
	}
}

// Only unambiguous, supported fields are prefilled. A change never prefills
// any field, since it must be checked against the current activity first.
func extractEvent(d *calendarpb.EventDraft, zone *time.Location, messages []eventText, ids []string, out *eventOutput) error {
	if len(out.Fields) > 60 {
		return failed
	}
	values := map[string][]string{}
	for _, f := range out.Fields {
		if f.Source < 1 || f.Source > len(messages) || !p.ValidText(f.Quote, 500) ||
			!strings.Contains(messages[f.Source-1].Text, f.Quote) || !p.ValidText(f.Value, 2000) {
			return failed
		}
		switch f.Field {
		case "title", "location", "description", "time_zone":
			if !strings.Contains(f.Quote, f.Value) {
				return failed
			}
		case "start_time", "end_time":
			if d.Kind == "change" && strings.Contains(f.Quote, f.Value) {
				// An explicitly quoted relative change can be reviewed as a
				// proposal even without an absolute time in the source.
				if _, err := time.Parse(time.RFC3339, f.Value); err != nil {
					f.Tentative = true
					break
				}
			}
			if zone == nil {
				continue
			}
			if _, err := schedule.ParseLocal(f.Value, zone); err != nil {
				askEvent(d, f.Field)
				continue
			}
		default:
			return failed
		}
		source := messages[f.Source-1].Text
		if strings.ContainsAny(source, "?？") || strings.Contains(source, "也许") || strings.Contains(source, "要不") {
			f.Tentative = true
		}
		d.Candidates = append(d.Candidates, &calendarpb.FieldCandidate{Field: f.Field, Value: f.Value, MessageId: ids[f.Source-1], Quote: f.Quote, Tentative: f.Tentative})
		if !f.Tentative && !slices.Contains(values[f.Field], f.Value) {
			values[f.Field] = append(values[f.Field], f.Value)
		}
	}
	if d.Kind == "change" {
		return nil
	}
	for _, field := range out.Missing {
		switch field {
		case "title", "start_time", "end_time", "date", "period", "duration", "time_zone", "location", "description":
			if field != "time_zone" || zone == nil {
				askEvent(d, field)
			}
		default:
			return failed
		}
	}
	a := new(calendarpb.Appointment)
	d.Appointment = a
	if zone == nil {
		askEvent(d, "time_zone")
	} else {
		a.TimeZone = zone.String()
	}
	for _, key := range []string{"title", "location", "start_time", "end_time", "time_zone"} {
		v := values[key]
		if len(v) > 1 {
			askEvent(d, key)
			continue
		}
		if len(v) == 0 {
			if key != "location" && key != "time_zone" {
				askEvent(d, key)
			}
			continue
		}
		switch key {
		case "title":
			a.Title = v[0]
		case "location":
			a.Location = v[0]
		case "start_time":
			a.StartTime, _ = schedule.ParseLocal(v[0], zone)
		case "end_time":
			a.EndTime, _ = schedule.ParseLocal(v[0], zone)
		case "time_zone":
			if v[0] != a.TimeZone {
				askEvent(d, key)
			}
		}
	}
	a.Description = strings.Join(values["description"], "\n")
	if a.EndTime <= a.StartTime {
		askEvent(d, "end_time")
	}
	if d.Kind == "save" && d.Preferences == nil {
		askEvent(d, "preferences")
	}
	if len(d.Missing) == 0 && schedule.ValidateAppointment(a) != nil {
		return failed
	}
	return nil
}
