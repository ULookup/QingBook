package assistant

import (
	"context"
	"encoding/json"
	"regexp"
	"strings"
	"time"

	p "qingbook/internal/platform"
	assistantpb "qingbook/internal/services/assistant/proto"
	calendarpb "qingbook/internal/services/calendar/proto"
	"qingbook/internal/services/calendar/schedule"
	configcenterpb "qingbook/internal/services/config-center/proto"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var toolRejected = status.Error(codes.FailedPrecondition, "TOOL_REJECTED")

type tool struct {
	Type     string `json:"type"`
	Function spec   `json:"function"`
}
type spec struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	Parameters  params `json:"parameters"`
}
type params struct {
	Type       string              `json:"type"`
	Properties map[string]property `json:"properties"`
	Required   []string            `json:"required"`
	Additional bool                `json:"additionalProperties"`
}
type property struct {
	Type string   `json:"type"`
	Enum []string `json:"enum,omitempty"`
}

func function(name, desc string, props map[string]property, required ...string) tool {
	if required == nil {
		required = []string{}
	}
	return tool{"function", spec{name, desc, params{"object", props, required, false}}}
}

// These are model-facing capabilities, not RPC names supplied by the
// caller. There is no generic dispatch, user ID parameter or write tool.
func toolset(availability bool) []tool {
	str := property{Type: "string"}
	tools := []tool{
		function("current_time", "查看本会话时区的当前日期和时间。", map[string]property{}),
		function("prepare_schedule", "信息明确后预览个人日程。start、end 用带时区偏移的 RFC3339，time_zone 必须是当前 IANA 时区。提醒提前分钟数，关闭时为 0。", map[string]property{
			"title": str, "start": str, "end": str, "time_zone": str, "location": str, "note": str,
			"reminder": {Type: "string", Enum: []string{"none", "in_app"}}, "minutes_before": {Type: "integer"},
		}, "title", "start", "end", "time_zone", "reminder", "minutes_before"),
		function("prepare_memory", "仅当用户要求长期记住时，提议保存一条简短事实，不包含密钥或凭据。", map[string]property{"text": str}, "text"),
	}
	if availability {
		tools = append(tools, function("check_availability", "按授权查询本人指定时间段是否空闲，仅返回忙或闲。start、end 用带偏移 RFC3339。", map[string]property{"start": str, "end": str}, "start", "end"))
	}
	return tools
}

type scheduleArgs struct {
	Title    string `json:"title"`
	Start    string `json:"start"`
	End      string `json:"end"`
	Zone     string `json:"time_zone"`
	Location string `json:"location"`
	Note     string `json:"note"`
	Reminder string `json:"reminder"`
	Minutes  *int32 `json:"minutes_before"`
}

func instant(value string, loc *time.Location) (int64, bool) {
	t, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return 0, false
	}
	_, offset := t.Zone()
	_, actual := t.In(loc).Zone()
	return t.UnixMilli(), offset == actual && t.Nanosecond()%1000000 == 0
}

var (
	hourText   = regexp.MustCompile(`(?:^|[^0-9])(?:0?[1-9]|1[0-2]|[一二三四五六七八九十两]|十[一二])\s*[点時时]`)
	periodText = regexp.MustCompile(`凌晨|清晨|早晨|早上|上午|中午|下午|晚上|傍晚|夜里|夜间|晚间|(?i:am|pm)`)
)

func makeDraft(a scheduleArgs, question string, loc *time.Location) (*assistantpb.AssistantAction, string) {
	if hourText.MatchString(question) && !periodText.MatchString(question) {
		return nil, "请确认是上午还是下午，并说明结束时间或时长，以及是否需要站内提醒。"
	}
	start, ok := instant(a.Start, loc)
	end, okEnd := instant(a.End, loc)
	if !ok || !okEnd || a.Zone != loc.String() || a.Minutes == nil || a.Reminder != "none" && a.Reminder != "in_app" {
		return nil, "请确认日程的日期、起止时间、时区和提醒方式。"
	}
	entry := &calendarpb.Appointment{Title: a.Title, StartTime: start, EndTime: end, TimeZone: a.Zone, Location: a.Location}
	prefs := &calendarpb.Preferences{Remind: a.Reminder == "in_app", MinutesBefore: *a.Minutes, Note: a.Note}
	if schedule.ValidateAppointment(entry) != nil || schedule.ValidatePreferences(prefs) != nil || start <= p.Now() {
		return nil, "请确认有效的未来起止时间、日程标题和提醒设置。"
	}
	return &assistantpb.AssistantAction{Kind: "create_schedule", Appointment: entry, Preferences: prefs}, "请核对日程草案，确认后才会加入个人日历。"
}

func parseArgs(raw string, v any) error {
	if len(raw) > 8192 || !strings.HasPrefix(strings.TrimSpace(raw), "{") || p.DecodeJSON(strings.NewReader(raw), v) != nil {
		return toolRejected
	}
	return nil
}

// A proposal is terminal for this turn. Its server-issued ID and immutable
// fields are never put back into model input as a callable confirmation.
func (s *Service) runTool(ctx context.Context, r *assistantpb.AssistantRequest, loc *time.Location, call functionCall) (string, *assistantpb.AssistantAction, bool, error) {
	switch call.Name {
	case "current_time":
		if parseArgs(call.Arguments, &struct{}{}) != nil {
			return "", nil, false, toolRejected
		}
		return time.Now().In(loc).Format(time.RFC3339), nil, false, nil
	case "check_availability":
		var a struct {
			Start string `json:"start"`
			End   string `json:"end"`
		}
		if !r.AllowCalendarRead || parseArgs(call.Arguments, &a) != nil {
			return "", nil, false, toolRejected
		}
		from, ok := instant(a.Start, loc)
		to, okEnd := instant(a.End, loc)
		if !ok || !okEnd || from < 1 || to <= from || to-from > 14*24*time.Hour.Milliseconds() {
			return "", nil, false, toolRejected
		}
		page, err := s.RPC.Calendar.CheckAvailability(ctx, &calendarpb.CalendarQuery{FromTime: from, ToTime: to, Limit: 1})
		if err != nil {
			return "", nil, false, err
		}
		body, _ := json.Marshal(map[string]bool{"busy": page.Busy})
		return string(body), nil, false, nil
	case "prepare_schedule":
		var a scheduleArgs
		if parseArgs(call.Arguments, &a) != nil {
			return "", nil, false, toolRejected
		}
		action, answer := makeDraft(a, r.Text, loc)
		return answer, action, true, nil
	case "prepare_memory":
		var a struct {
			Text string `json:"text"`
		}
		if parseArgs(call.Arguments, &a) != nil || !p.ValidText(a.Text, 512) {
			return "", nil, false, toolRejected
		}
		return "请核对这条记忆，确认后才会长期保存。", &assistantpb.AssistantAction{Kind: "save_memory", Memory: a.Text}, true, nil
	default:
		return "", nil, false, toolRejected
	}
}

func (s *Service) converse(ctx context.Context, c *configcenterpb.ModelConfig, r *assistantpb.AssistantRequest, loc *time.Location, f *frame, valid func(context.Context) error) (*assistantpb.AssistantTurn, error) {
	t := &assistantpb.AssistantTurn{ThreadId: r.ThreadId, OperationId: r.OperationId, Question: r.Text}
	seen := map[string]bool{}
	for round := 0; round <= int(c.Settings.ToolRounds); round++ {
		if round == int(c.Settings.ToolRounds) {
			f.tools = nil
		}
		in, err := f.build(c.Settings)
		if err != nil {
			return nil, err
		}
		m, err := s.guarded(ctx, c, in, valid)
		if err != nil {
			return nil, err
		}
		if len(m.Calls) == 0 {
			t.Answer = m.Content
			return t, nil
		}
		if len(in.Tools) == 0 || len(seen)+len(m.Calls) > 8 {
			return nil, toolRejected
		}
		f.exchange = append(f.exchange, m)
		for _, call := range m.Calls {
			if call.Type != "function" || !p.ValidID(call.ID) || seen[call.ID] ||
				(len(m.Calls) > 1 && (call.Function.Name == "prepare_schedule" || call.Function.Name == "prepare_memory")) {
				return nil, toolRejected
			}
			seen[call.ID] = true
			result, action, terminal, err := s.runTool(ctx, r, loc, call.Function)
			if err != nil {
				return nil, err
			}
			p.Count("tool_" + call.Function.Name)
			t.Tools = append(t.Tools, call.Function.Name)
			if terminal {
				t.Answer, t.Action = result, action
				if action != nil {
					action.ActionId = p.ID("action")
					action.Version = 1
					action.Status = "pending"
					action.ExpiresAt = time.Now().Add(10 * time.Minute).UnixMilli()
				}
				return t, nil
			}
			f.exchange = append(f.exchange, message{Role: "tool", CallID: call.ID, Content: result})
		}
	}
	return nil, toolRejected
}
