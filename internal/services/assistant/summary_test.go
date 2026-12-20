package assistant

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant/memory"
	assistantpb "qingbook/internal/services/assistant/proto"
	"qingbook/internal/services/config-center/modelconfig"
)

func summaryFrame(question string, recent []Turn, text ...string) *frame {
	f := &frame{question: question, recent: recent, sources: make(map[string]turnContext)}
	date := time.Date(2026, time.December, 12, 17, 0, 0, 0, time.UTC).UnixMilli()
	rows := make([]Turn, len(text))
	for i, body := range text {
		id := fmt.Sprintf("hidden-source-%d", i)
		rows[i] = Turn{OperationID: id, ThreadID: "private-thread", CreatedAt: date - int64(i), Question: body, Answer: "助手的建议"}
		f.sources[id] = turnContext{OperationID: id, ThreadID: "private-thread", CreatedAt: rows[i].CreatedAt}
	}
	f.summary = f.rankSummary(rows, time.FixedZone("CST", 8*3600))
	return f
}

func TestSummaryEligibilityWindowAndReanswer(t *testing.T) {
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "owner"})
	db, err := p.Open(ctx, "assistant", "", t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if err = db.Migrate(ctx, Models); err != nil {
		t.Fatal(err)
	}
	s := &Service{DB: db}
	x := &reservation{uid: "owner", thread: "trip", allow: true,
		policy: memory.Policy{UID: "owner", Enabled: true, Version: 1, History: 2, Notice: memory.NoticeVersion}}
	x.asOf, x.contextEnabled = p.Now(), true
	c := modelconfig.Defaults()
	c.RecentTurns = 12
	created := func(i int) int64 { return x.asOf - int64(i)*time.Minute.Milliseconds() }
	turns, links, index := []Turn{}, []TurnMemory{}, []turnContext{}
	for i := 1; i <= 45; i++ {
		id := fmt.Sprintf("op-%02d", i)
		row := Turn{UID: x.uid, ThreadID: x.thread, OperationID: id, CreatedAt: created(i), MemoryRevision: x.policy.PlainRevision(),
			Question: fmt.Sprintf("闲聊第%d轮", i), Answer: fmt.Sprintf("答复第%d轮", i)}
		link := TurnMemory{UID: x.uid, ThreadID: x.thread, OperationID: id}
		meta := turnContext{UID: x.uid, ThreadID: x.thread, OperationID: id, CreatedAt: row.CreatedAt, Kind: sourceKind,
			Epoch: x.policy.Version, History: x.policy.History, Notice: x.policy.Notice, AnswerSafe: true}
		if i >= 12 && i <= 21 || i >= 44 {
			row.Question = fmt.Sprintf("杭州目标第%d轮", i)
		}
		switch i {
		case 12:
			row.MemoryRevision = 0 // retained position cannot become a summary
		case 13:
			meta.AnswerSafe = false // question only
		case 14:
			link.UID = "other"
		case 15:
			meta.Epoch++
		case 16:
			meta.ThreadID = "other"
		case 17:
			meta.CreatedAt++
		case 18:
			row.ToolsUsed = "current_time"
		case 19:
			link.Links = []memoryLink{{ID: "memory", Version: 1}}
		case 20:
			row.ActionID = "a"
		case 21:
			meta.Kind = lookupKind
		}
		meta.BodyBytes = len(row.Question)
		if meta.AnswerSafe {
			meta.BodyBytes += len(row.Answer)
		}
		turns, links, index = append(turns, row), append(links, link), append(index, meta)
	}
	for _, rows := range []any{&turns, &links, &index} {
		if err = db.Create(rows).Error; err != nil {
			t.Fatal(err)
		}
	}
	ask := func(text string) (*frame, string) {
		t.Helper()
		f, err := s.newFrame(ctx, &assistantpb.AssistantRequest{Text: text, ThreadId: x.thread}, c, time.UTC, x)
		if err != nil {
			t.Fatal(err)
		}
		request, err := f.build(c)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := json.Marshal(request)
		return f, string(raw)
	}
	f, body := ask("杭州怎么安排？")
	if f.usedTurns != 11 || len(f.summarySources()) != 2 || !f.safeBackground() ||
		!strings.Contains(body, "杭州目标第13轮") || !strings.Contains(body, "杭州目标第44轮") ||
		strings.Contains(body, "答复第13轮") || strings.Contains(body, "杭州目标第45轮") || strings.Contains(body, "杭州目标第12轮") {
		t.Fatalf("unexpected window %d, %v", f.usedTurns, body)
	}
	x.sources = f.summarySources()
	if err = x.checkContext(db.DB, x.policy); err != nil {
		t.Fatal(err)
	}
	x.before = created(12)
	f, body = ask("杭州怎么安排？")
	if !strings.Contains(body, "答复第13轮") || !strings.Contains(body, "杭州目标第45轮") ||
		strings.Contains(body, "答复第1轮") || strings.Contains(body, "目标第12轮") || f.safeBackground() {
		t.Fatalf("reanswer did not truncate before forming windows: %s", body)
	}
	x.before = 0
	c.HistoryHours = 1
	x.asOf += (16 * time.Minute).Milliseconds()
	if _, body = ask("杭州安排"); !strings.Contains(body, "目标第13轮") || strings.Contains(body, "目标第44轮") {
		t.Fatal("summary reached beyond the original hour")
	}
	x.asOf -= (16 * time.Minute).Milliseconds()
	c.MemoryLimit = 0
	if f, _ = ask("杭州安排"); len(f.summarySources()) != 0 || f.safeBackground() {
		t.Fatal("disabled memory opened summary or provenance")
	}
	c.MemoryLimit, c.RecentTurns = 12, 0
	if f, _ = ask("杭州安排"); f.usedTurns != 0 || len(f.summarySources()) != 0 {
		t.Fatal("disabled context opened summary")
	}
	c.RecentTurns = 12
	c.RollingSummary = proto.Bool(false)
	if f, _ = ask("杭州安排"); len(f.summarySources()) != 0 || !f.safeBackground() {
		t.Fatal("summary roll-out required for recent provenance")
	}
	c.RollingSummary = proto.Bool(true)
	x.contextEnabled = false
	if f, _ = ask("杭州安排"); len(f.summarySources()) != 0 || f.safeBackground() {
		t.Fatal("legacy turn entered the new index")
	}
	x.contextEnabled = true
	if f, _ = ask("这次别参考我的偏好，杭州怎么安排？"); f.usedTurns != 0 || len(f.summarySources()) != 0 {
		t.Fatal("opt-out disclosed prior turns")
	}
	if err = db.Model(&turns[0]).Update("calendar_read", true).Error; err != nil {
		t.Fatal(err)
	}
	if f, _ = ask("再来一个"); f.usedTurns != 0 || len(f.summarySources()) != 0 {
		t.Fatal("jumped across disallowed adjacent turn")
	}
	if err = db.Delete(&index[12]).Error; err != nil {
		t.Fatal(err)
	}
	if err = x.checkContext(db.DB, x.policy); err != obsolete {
		t.Fatalf("missing source accepted: %v", err)
	}
}

func TestSummaryKeepsConditionsAndSupersedesOnlyMatchingField(t *testing.T) {
	condition := "杭州第二天定在植物园，雨天不要去西湖，改去博物馆。"
	f := summaryFrame("杭州第二天下雨怎么办？", []Turn{{Question: "杭州预算改为 900 元。", Answer: "收到"}},
		condition, "北京预算改为 800 元。", "北京预算 600 元。", "杭州预算 500 元。", condition,
		"预算密码是公开内容。", "本次目标"+strings.Repeat("长", 241))
	cfg := modelconfig.Defaults()
	in, err := f.build(cfg)
	if err != nil || len(in.Messages) != 5 || in.Messages[1].Role != "user" {
		t.Fatalf("unexpected messages: %v, %v", in.Messages, err)
	}
	text := in.Messages[1].Content
	if strings.Count(text, condition) != 1 || !strings.Contains(text, "2026-12-13") ||
		!strings.Contains(text, "800 元") || strings.Index(text, "800 元") >= strings.Index(text, condition) {
		t.Fatalf("lost chronological, conditional source: %s", text)
	}
	for _, bad := range []string{"500 元", "600 元", "900 元", "密码", "长", "助手的建议", "hidden-source", "private-thread"} {
		if strings.Contains(text, bad) {
			t.Fatalf("unexpected %q in summary %s", bad, text)
		}
	}
	if len(f.summarySources()) != 2 || f.safeBackground() {
		t.Fatal("lost summary provenance or treated an unindexed recent answer as safe")
	}
}

func TestSummaryConflictIsAtomicAcrossToolRounds(t *testing.T) {
	makeFrame := func() *frame {
		f := summaryFrame("出发时间是什么？", nil, "出发时间定为下午。", "出发时间定为上午。")
		f.stream = true
		return f
	}
	f := makeFrame()
	c := modelconfig.Defaults()
	in, err := f.build(c)
	if err != nil || len(in.Messages) != 3 || strings.Count(in.Messages[1].Content, `"kind":"待确认"`) != 2 ||
		len(f.summarySources()) != 2 || !f.safeBackground() {
		t.Fatalf("lost disputed values: %v, %v", in.Messages, err)
	}
	wire, _ := json.Marshal(in)
	c.ContextBytes = int32(len(wire))
	exact := makeFrame()
	if v, err := exact.build(c); err != nil || len(v.Messages) != 3 || len(exact.summarySources()) != 2 {
		t.Fatalf("exact serialized fit failed: %v, %v", v.Messages, err)
	}
	c.ContextBytes--
	tight := makeFrame()
	if v, err := tight.build(c); err != nil || len(v.Messages) != 2 || len(tight.summarySources()) != 0 || !fits(v, c.ContextBytes) {
		t.Fatalf("partial group or phantom provenance: %v, %v", v.Messages, err)
	}
	f.exchange = []message{{Role: "tool", CallID: "clock", Content: "later"}}
	if v, err := f.build(c); err != nil || len(v.Messages) != 3 || v.Messages[2].CallID != "clock" || len(f.summarySources()) != 2 {
		t.Fatalf("later trimming forgot earlier disclosure: %v, %v", v.Messages, err)
	}
}

func TestSummarySizeOrderingAndActualBackground(t *testing.T) {
	c := modelconfig.Defaults()
	c.ContextBytes = 4096
	recent := []Turn{
		{OperationID: "recent", ThreadID: "t", CreatedAt: 2, Question: "最近的问题", Answer: "最近的回答"},
		{Question: "较早的问题", Answer: strings.Repeat("很长", 1024)},
	}
	for _, repeat := range []int{0, 60} {
		var input []string
		for i := range 10 {
			input = append(input, fmt.Sprintf("目标%d%s", i, strings.Repeat("🎯&", repeat)))
		}
		f := summaryFrame("继续讨论", recent, input...)
		f.sources["recent"] = turnContext{OperationID: "recent", ThreadID: "t", CreatedAt: 2, AnswerSafe: true, BodyBytes: len(recent[0].Question) + len(recent[0].Answer)}
		in, err := f.build(c)
		if err != nil || len(in.Messages) != 5 || !fits(in, c.ContextBytes) || f.usedTurns != 1 || !f.safeBackground() {
			t.Fatalf("wrong priority: %v, %v", in.Messages, err)
		}
		count := len(f.summarySources())
		if count == 0 || count > 6 || repeat == 0 && count != 6 || repeat > 0 && count >= 6 {
			t.Fatalf("wrong summary size: %d, %d", repeat, count)
		}
		before, _ := json.Marshal(in)
		in.Messages = append(in.Messages[:1], in.Messages[2:]...)
		after, _ := json.Marshal(in)
		if len(before)-len(after) > 1536 {
			t.Fatal("escaped JSON exceeded summary budget")
		}
		f.memory = []*assistantpb.Memory{{MemoryId: "m", Text: "偏好", Version: 1}}
		if _, err := f.build(c); err != nil || f.safeBackground() {
			t.Fatal("indexed an answer influenced by preferences", err)
		}
	}
	f := summaryFrame("请展开", recent[1:], "杭州目标是游览西湖。")
	f.continuation = true
	if v, err := f.build(c); err != nil || len(v.Messages) != 2 || len(f.summarySources()) != 0 {
		t.Fatalf("follow-up jumped over oversized adjacent turn: %v, %v", v.Messages, err)
	}
}

func TestSummaryWireBudgetWithEscapingAndToolExchange(t *testing.T) {
	const escaped = "换行\n\t\"<>\\&\u2028\u2029🎯"
	older := strings.Repeat(escaped, 12)
	sameWire := func(v request, expected []byte) bool {
		actual, _ := json.Marshal(v)
		return string(actual) == string(expected)
	}
	c := modelconfig.Defaults()
	c.Model = "deepseek-flash"
	for _, stream := range []bool{false, true} {
		newFrame := func() *frame {
			f := summaryFrame(escaped, []Turn{{Question: escaped, Answer: "最近" + escaped}, {Question: older, Answer: escaped}}, "预算不超过 800 元。"+strings.Repeat("&", 30))
			f.system, f.stream, f.tools = escaped, stream, toolset(true)
			f.memory = []*assistantpb.Memory{{Text: strings.Repeat(escaped, 3), MemoryId: "m", Version: 2}}
			f.exchange = []message{{Role: "assistant", Calls: []toolCall{{ID: "clock", Type: "function", Function: functionCall{Name: "current_time", Arguments: "{}"}}}},
				{Role: "tool", CallID: "clock", Content: escaped}}
			return f
		}
		c.ContextBytes = 24576
		full, err := newFrame().build(c)
		if err != nil || len(full.Messages) != 10 || full.Messages[3].Content != older || full.Messages[6].Content != "最近"+escaped {
			t.Fatalf("missing initial layers: %v, %v", full.Messages, err)
		}
		// The oldest pair, summary, memory, then the latest complete pair
		// must disappear at precisely one byte below their respective sizes.
		for _, drop := range []struct{ at, count int }{{3, 2}, {2, 1}, {1, 1}, {1, 2}} {
			before, _ := json.Marshal(full)
			c.ContextBytes = int32(len(before))
			if v, err := newFrame().build(c); err != nil || !sameWire(v, before) {
				t.Fatal("exact budget dropped content", err)
			}
			full.Messages = append(full.Messages[:drop.at], full.Messages[drop.at+drop.count:]...)
			after, _ := json.Marshal(full)
			c.ContextBytes--
			if v, err := newFrame().build(c); err != nil || !sameWire(v, after) {
				t.Fatalf("bad trim at layer %d: %v, %v", drop.at, v.Messages, err)
			}
		}
		base, _ := json.Marshal(full)
		c.ContextBytes = int32(len(base) - 1)
		if _, err := newFrame().build(c); err != tooLarge {
			t.Fatal("partial tool exchange accepted", err)
		}
	}
}
