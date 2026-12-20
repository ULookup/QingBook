package assistant

import (
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	p "qingbook/internal/platform"
)

const (
	historyRenderVersion = 1
	maxHistoryHits       = 8
)

// These are the only fields visible to the provider.
type historyHit struct {
	Ref     string `json:"ref"`
	Date    string `json:"date"`
	Speaker string `json:"speaker"`
	Text    string `json:"text"`
}

// Refs cover ALL disclosed excerpts, not only the subset selected at the end.
// No generated text, search keywords or duplicate quotes survive a clear.
type historyRef struct {
	OperationID   string
	CreatedAt     int64
	Speaker, Date string
	Start, End    int
	Digest        string
}

type historyCard struct {
	Refs        []historyRef
	Use         []int // one-based positions in Refs
	Partial     bool
	Slots       []historySlot
	ClarifyPlan bool
}

type historySlot struct {
	Period          string
	Ref, Start, End int // zero ref for free time, offsets within the quote otherwise
}

func (c *historyCard) remember(m historyMatch, date string) {
	c.Refs = append(c.Refs, historyRef{OperationID: m.OperationID, CreatedAt: m.CreatedAt, Speaker: m.Speaker,
		Date: date, Start: m.Start, End: m.End, Digest: p.Hash([]byte(m.Text))})
}

func (c historyCard) restore(lookup turnContext, idx map[string]turnContext, turns map[string]Turn) (string, bool) {
	if lookup.Scope != "thread" && lookup.Scope != "other_threads" {
		return "", false
	}
	quotes := make([]string, len(c.Refs))
	for i, ref := range c.Refs {
		src, ok := idx[ref.OperationID]
		if !ok || src.CreatedAt != ref.CreatedAt || src.History != lookup.History || src.Epoch != lookup.Epoch ||
			src.Notice != lookup.Notice || (lookup.Scope == "thread") != (src.ThreadID == lookup.ThreadID) {
			return "", false
		}
		row, ok := turns[ref.OperationID]
		if !ok {
			return "", false
		}
		var text string
		switch ref.Speaker {
		case "user":
			text = row.Question
		case "assistant":
			if !src.AnswerSafe {
				return "", false
			}
			text = row.Answer
		default:
			return "", false
		}
		chars := []rune(text)
		if ref.Start < 0 || ref.End <= ref.Start || ref.End > len(chars) || ref.End-ref.Start > 240 {
			return "", false
		}
		quotes[i] = string(chars[ref.Start:ref.End])
		if p.Hash([]byte(quotes[i])) != ref.Digest {
			return "", false
		}
	}
	return c.render(quotes)
}

func evidenceNumber(ref string, n int) int {
	if len(ref) != 2 || ref[0] != 'H' || ref[1] < '1' || ref[1] > '8' || int(ref[1]-'0') > n {
		return 0
	}
	return int(ref[1] - '0')
}

// A model can select source indices, never supply the actual displayed text.
func (c *historyCard) choose(raw string, plan bool, quotes []string) (string, error) {
	var choice struct {
		Use   []string          `json:"use"`
		Basis []string          `json:"basis"`
		Slots []json.RawMessage `json:"slots"`
	}
	if len(quotes) != len(c.Refs) || len(quotes) > maxHistoryHits || len(raw) > 4096 || p.DecodeJSON(strings.NewReader(raw), &choice) != nil {
		return "", failed
	}
	ids := choice.Use
	if choice.Basis != nil || choice.Slots != nil {
		if !plan || ids != nil || len(choice.Basis) == 0 || len(choice.Slots) < 1 || len(choice.Slots) > 3 {
			return "", failed
		}
		ids = choice.Basis
	}
	if ids == nil || len(ids) > 3 {
		return "", failed
	}
	for _, id := range ids {
		n := evidenceNumber(id, len(quotes))
		if n == 0 || slices.Contains(c.Use, n) {
			return "", failed
		}
		c.Use = append(c.Use, n)
	}
	if len(choice.Slots) > 0 {
		if err := c.chooseSlots(choice.Slots, quotes); err != nil {
			return "", err
		}
	}
	text, ok := c.render(quotes)
	if !ok {
		return "", failed
	}
	return text, nil
}

func (c historyCard) render(quotes []string) (string, bool) {
	if len(c.Refs) != len(quotes) || len(c.Use) > 3 || len(c.Slots) > 3 || len(c.Slots) > 0 && c.ClarifyPlan {
		return "", false
	}
	var lines []string
	if len(c.Slots) > 0 {
		plan, ok := c.renderSlots(quotes)
		if !ok {
			return "", false
		}
		lines = append(lines, "重排建议", plan, "出发前请核对开放时间和预约要求。", "", "历史依据")
	}
	if len(c.Use) == 0 {
		lines = append(lines, "在这次可查的助手历史里没有找到足够依据。")
	}
	for i, n := range c.Use {
		if n < 1 || n > len(c.Refs) || slices.Contains(c.Use[:i], n) {
			return "", false
		}
		ref := c.Refs[n-1]
		if _, err := time.Parse(time.DateOnly, ref.Date); err != nil {
			return "", false
		}
		who := "你说过"
		if ref.Speaker == "assistant" {
			who = "助手当时回复"
		} else if ref.Speaker != "user" {
			return "", false
		}
		lines = append(lines, fmt.Sprintf("%s %s『%s』", ref.Date, who, quotes[n-1]))
	}
	if c.ClarifyPlan {
		lines = append(lines, "这些记录不足以确定可用地点，请确认后再安排。")
	} else if len(c.Use) > 1 && len(c.Slots) == 0 {
		lines = append(lines, "如有不同说法，请确认以哪一条为准。")
	}
	if c.Partial {
		lines = append(lines, "只检查了部分记录，请缩小日期或补充关键词。")
	}
	return strings.Join(lines, "\n"), true
}

var (
	unsafePlan = regexp.MustCompile(`不|别去|勿去|无法|取消|撤销|撤回|避开|跳过|关闭|闭馆|暂停|暂缓|待定|待确认|未定|未确认|冲突|否决|作废|放弃|排除|改天|没定|禁止|舍弃|另议|[?？]`)
	placeName  = regexp.MustCompile(`^[\p{Han}\p{L}0-9· -]{0,28}(馆|园|景区|古镇|书店|剧院|影院|咖啡店|商场|展厅|中心|广场|公园|乐园|故居|寺|湖|山|街|桥|岛|塔)$`)
	rainChoice = regexp.MustCompile(`雨天|下雨|雨雪|有雨`)
	planChange = regexp.MustCompile(`(?:改|换)[为去到成选约]|调整为|变更为|更正为|取代|替代`)
	planDay    = regexp.MustCompile(`第([0-9一二三四五六七八九十两])[天日]`)
)

// A selected place can be superseded later in the same quote or in a
// newer user correction, even if the model omitted that correction from
// its basis. When the day cannot be disambiguated, ask instead of guessing.
func (c historyCard) disputedPlace(quotes []string, index int, place, tail string) bool {
	if unsafePlan.MatchString(quotes[index]) || rainChoice.MatchString(tail) || planChange.MatchString(tail) {
		return true
	}
	chosen := c.Refs[index]
	day := tripDay(quotes[index])
	for i, other := range quotes {
		if i == index {
			continue
		}
		if _, after, found := strings.Cut(other, place); found {
			if unsafePlan.MatchString(other) || planChange.MatchString(after) || rainChoice.MatchString(after) {
				return true
			}
			continue
		}
		ref := c.Refs[i]
		if ref.Speaker != "user" || ref.CreatedAt < chosen.CreatedAt || ref.OperationID == chosen.OperationID {
			continue
		}
		if another := tripDay(other); day > 0 && another > 0 && day != another {
			continue
		}
		if planChange.MatchString(other) || unsafePlan.MatchString(other) {
			return true
		}
	}
	return false
}

func tripDay(text string) int {
	m := planDay.FindAllStringSubmatch(text, 2)
	if len(m) != 1 {
		return 0
	}
	r, _ := utf8.DecodeRuneInString(m[0][1])
	switch {
	case r >= '0' && r <= '9':
		return int(r - '0')
	case r == '两':
		return 2
	default:
		return slices.Index([]rune("零一二三四五六七八九十"), r)
	}
}

func (c *historyCard) chooseSlots(raw []json.RawMessage, quotes []string) error {
	periods := map[string]bool{}
	for _, part := range raw {
		var s struct {
			Period string  `json:"period"`
			Choice string  `json:"choice"`
			Ref    *string `json:"ref"`
			Place  *string `json:"place"`
		}
		if p.DecodeJSON(strings.NewReader(string(part)), &s) != nil || periods[s.Period] || periodName(s.Period) == "" {
			return failed
		}
		periods[s.Period] = true
		slot := historySlot{Period: s.Period}
		switch s.Choice {
		case "free":
			if s.Ref != nil || s.Place != nil {
				return failed
			}
		case "visit":
			if s.Ref == nil || s.Place == nil {
				return failed
			}
			n := evidenceNumber(*s.Ref, len(quotes))
			if n == 0 || !slices.Contains(c.Use, n) {
				return failed
			}
			sentence, place := quotes[n-1], *s.Place
			if !p.ValidText(place, 32) || utf8.RuneCountInString(place) < 2 || strings.Count(sentence, place) != 1 ||
				(c.Refs[n-1].Speaker == "assistant" && s.Period != "optional") {
				return failed
			}
			slot.Ref = n
			at := strings.Index(sentence, place)
			slot.Start = utf8.RuneCountInString(sentence[:at])
			slot.End = slot.Start + utf8.RuneCountInString(place)
			if !placeName.MatchString(place) || strings.TrimSpace(place) != place ||
				c.disputedPlace(quotes, n-1, place, sentence[at+len(place):]) {
				c.ClarifyPlan = true
			}
		default:
			return failed
		}
		c.Slots = append(c.Slots, slot)
	}
	if c.ClarifyPlan {
		c.Slots = nil
	}
	return nil
}

func periodName(period string) string {
	switch period {
	case "morning":
		return "上午"
	case "afternoon":
		return "下午"
	case "optional":
		return "备选"
	}
	return ""
}

func (c historyCard) renderSlots(quotes []string) (string, bool) {
	seen := map[string]bool{}
	var lines []string
	for _, slot := range c.Slots {
		name := periodName(slot.Period)
		if name == "" || seen[name] {
			return "", false
		}
		seen[name] = true
		if slot.Ref == 0 {
			if slot.Start != 0 || slot.End != 0 {
				return "", false
			}
			lines = append(lines, name+"留空休息。")
			continue
		}
		n := slot.Ref
		if n < 1 || n > len(quotes) || !slices.Contains(c.Use, n) || c.Refs[n-1].Speaker == "assistant" && slot.Period != "optional" {
			return "", false
		}
		chars := []rune(quotes[n-1])
		if slot.Start < 0 || slot.End <= slot.Start || slot.End > len(chars) || slot.End-slot.Start < 2 || slot.End-slot.Start > 32 {
			return "", false
		}
		place := string(chars[slot.Start:slot.End])
		if !placeName.MatchString(place) {
			return "", false
		}
		lines = append(lines, name+"可以去"+place+"。")
	}
	return strings.Join(lines, "\n"), true
}
