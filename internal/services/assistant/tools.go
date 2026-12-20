package assistant

import (
	"context"
	"regexp"
	"slices"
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
	Type      string   `json:"type"`
	Enum      []string `json:"enum,omitempty"`
	MinLength int      `json:"minLength,omitempty"`
	MaxLength int      `json:"maxLength,omitempty"`
	Minimum   int      `json:"minimum,omitempty"`
	Maximum   int      `json:"maximum,omitempty"`
	Format    string   `json:"format,omitempty"`
	Pattern   string   `json:"pattern,omitempty"`
	Default   any      `json:"default,omitempty"`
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
	}
	if availability {
		tools = append(tools, function("check_availability", "按授权查询本人指定时间段是否空闲，仅返回忙或闲。start、end 用带偏移 RFC3339。多个独立时段可在同一轮分别调用。", map[string]property{"start": str, "end": str}, "start", "end"))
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
	if len(raw) > maxToolArgs || !strings.HasPrefix(strings.TrimSpace(raw), "{") || p.DecodeJSON(strings.NewReader(raw), v) != nil {
		return toolRejected
	}
	return nil
}

type toolInput struct {
	availability *calendarpb.CalendarQuery
	schedule     *scheduleArgs
}

// Authorization comes from the exact catalog in this model request. The
// provider cannot introduce a different tool or replay an earlier call ID.
func acceptCall(call toolCall, seen map[string]bool, offered []tool) bool {
	if call.Type != "function" || !p.ValidID(call.ID) || seen[call.ID] {
		return false
	}
	if !slices.ContainsFunc(offered, func(t tool) bool {
		return t.Type == call.Type && t.Function.Name == call.Function.Name
	}) {
		return false
	}
	seen[call.ID] = true
	return true
}

// Check the whole batch before making even a read-only calendar request.
func validateTools(calls []toolCall, seen map[string]bool, offered []tool, calendar bool, loc *time.Location) ([]toolInput, error) {
	if len(calls) == 0 || len(seen)+len(calls) > 8 || len(calls) > maxToolCalls {
		return nil, toolRejected
	}
	inputs := make([]toolInput, len(calls))
	for i, call := range calls {
		if !acceptCall(call, seen, offered) {
			return nil, toolRejected
		}
		raw := call.Function.Arguments
		switch call.Function.Name {
		case "current_time":
			if parseArgs(raw, &struct{}{}) != nil {
				return nil, toolRejected
			}
		case "check_availability":
			var a struct {
				Start string `json:"start"`
				End   string `json:"end"`
			}
			if !calendar || parseArgs(raw, &a) != nil {
				return nil, toolRejected
			}
			from, ok := instant(a.Start, loc)
			to, okEnd := instant(a.End, loc)
			if !ok || !okEnd || from < 1 || to <= from || to-from > 14*24*time.Hour.Milliseconds() {
				return nil, toolRejected
			}
			inputs[i].availability = &calendarpb.CalendarQuery{FromTime: from, ToTime: to, Limit: 1}
		case "prepare_schedule":
			var a scheduleArgs
			if len(calls) != 1 || parseArgs(raw, &a) != nil {
				return nil, toolRejected
			}
			inputs[i].schedule = &a
		default:
			return nil, toolRejected
		}
	}
	return inputs, nil
}

func (s *Service) converseStream(ctx context.Context, c *configcenterpb.ModelConfig, r *assistantpb.AssistantRequest, loc *time.Location, f *frame, valid func(context.Context) error, emit emitUpdate) (*assistantpb.AssistantTurn, error) {
	f.stream = emit != nil
	t := &assistantpb.AssistantTurn{ThreadId: r.ThreadId, OperationId: r.OperationId, Question: r.Text}
	seen := map[string]bool{}
	maxRounds := int(c.Settings.ToolRounds)
	if f.history != nil {
		maxRounds = min(maxRounds, 2)
	}
	for round := 0; round <= maxRounds; round++ {
		if round == maxRounds || f.history != nil && (len(f.history.prior) >= maxHistoryHits || !historyTimeLeft(ctx)) {
			f.tools = nil
		}
		in, err := f.build(c.Settings)
		if err != nil {
			return nil, err
		}
		if round > 0 {
			stage := "thinking"
			if f.history != nil && len(f.history.prior) > 0 {
				stage = "verifying"
			}
			if err = emit.stage(stage); err != nil {
				return nil, err
			}
		}
		m, err := s.guardedResponse(ctx, c, in, valid, emit.roundPreview(f.history != nil))
		if err != nil {
			return nil, err
		}
		if len(m.Calls) == 0 {
			t.Answer = m.Content
			if f.history != nil {
				t.Answer, err = f.history.finish(m.Content)
				if err != nil {
					return nil, err
				}
			}
			return t, nil
		}
		if f.history != nil {
			if len(m.Calls) != 1 || !acceptCall(m.Calls[0], seen, in.Tools) {
				return nil, toolRejected
			}
			if round+1 == maxRounds {
				in.Tools = nil // budget the next request without a tool catalog
			}
			if err = f.history.read(ctx, s, loc, &in, m, c.Settings.ContextBytes, emit); err != nil {
				return nil, err
			}
			// Never put internal tools in AssistantTurn.tools or tools_used.
			f.exchange = append(f.exchange, in.Messages[len(in.Messages)-2:]...)
			continue
		}
		inputs, err := validateTools(m.Calls, seen, in.Tools, r.AllowCalendarRead, loc)
		if err != nil {
			return nil, err
		}
		if ctx.Err() != nil {
			return nil, modelFailure(ctx)
		}
		// One update per validated batch. Parallel workers never write
		// stream frames or expose individual calendar windows.
		stage := "tool"
		if inputs[0].schedule != nil {
			stage = "preparing_schedule"
		} else if slices.ContainsFunc(inputs, func(in toolInput) bool { return in.availability != nil }) {
			stage = "checking_calendar"
		}
		if err = emit.stage(stage); err != nil {
			return nil, err
		}
		for _, call := range m.Calls {
			p.Count("tool_" + call.Function.Name)
			t.Tools = append(t.Tools, call.Function.Name)
		}
		// Validation makes a proposal exclusive. It terminates the turn
		// without putting its ID or immutable fields back into model input.
		if draft := inputs[0].schedule; draft != nil {
			action, answer := makeDraft(*draft, r.Text, loc)
			t.Answer, t.Action = answer, action
			if action != nil {
				action.ActionId = p.ID("action")
				action.Version = 1
				action.Status = "pending"
				action.ExpiresAt = time.Now().Add(10 * time.Minute).UnixMilli()
			}
			return t, nil
		}
		results, err := s.readBatch(ctx, m.Calls, inputs, loc)
		if err != nil {
			return nil, err
		}
		f.exchange = append(f.exchange, m)
		f.exchange = append(f.exchange, results...)
	}
	return nil, toolRejected
}
