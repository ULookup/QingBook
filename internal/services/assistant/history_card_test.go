package assistant

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
	"unicode/utf8"
)

func sampleCard(quotes ...string) historyCard {
	var c historyCard
	for i, q := range quotes {
		speaker, id := "user", "one"
		if i == 1 {
			speaker, id = "assistant", "two"
		}
		c.remember(historyMatch{OperationID: id, Speaker: speaker, Text: q, End: utf8.RuneCountInString(q), CreatedAt: 100}, "2026-12-10")
	}
	return c
}

func TestHistoryCardStrictSelection(t *testing.T) {
	quotes := []string{"杭州去博物馆。", "杭州也可以去美术馆。"}
	for _, raw := range []string{
		`原话`, `{}`, `{"use":null}`, `{"use":[null]}`,
		`{"use":["H0"]}`, `{"use":["H3"]}`, `{"use":["H01"]}`, `{"use":["h1"]}`,
		`{"use":["H1","H1"]}`, `{"use":["H1"],"answer":"正文"}`, `{"use":["H1"],"use":[]}`,
		`{"Use":["H1"]}`, `{"use":["H1"]}{}`, `{"basis":["H1"]}`,
		`{"use":["H1"],"slots":[]}`, `{"use":[],"basis":["H1"],"slots":[{"period":"morning","choice":"free"}]}`,
		`{"basis":[],"slots":[{"period":"morning","choice":"free"}]}`,
		`{"basis":["H1"],"slots":[{}]}`, `{"basis":["H1"],"slots":[null]}`,
		`{"basis":["H1"],"slots":[{"period":"morning","choice":"free","place":"博物馆"}]}`,
		`{"basis":["H1"],"slots":[{"period":"morning","choice":"free","choice":"free"}]}`,
		`{"basis":["H1"],"slots":[{"period":"morning","choice":"free"},{"period":"morning","choice":"free"}]}`,
		`{"basis":["H1"],"slots":[{"period":"evening","choice":"free"}]}`,
		`{"basis":["H2"],"slots":[{"period":"morning","choice":"visit","ref":"H2","place":"美术馆"}]}`,
		`{"basis":["H1"],"slots":[{"period":"optional","choice":"visit","ref":"H2","place":"美术馆"}]}`,
		`{"basis":["H1"],"slots":[{"period":"afternoon","choice":"visit","ref":"H1","place":"西湖"}]}`,
		`{"basis":["H1"],"slots":[{"period":"afternoon","choice":"visit","ref":"H1","place":"馆"}]}`,
		`{"basis":["H1"],"slots":[{"period":"afternoon","choice":"visit","ref":"H1","place":"博物馆","note":"已预约"}]}`,
		strings.Repeat(" ", 4096) + `{"use":[]}`,
	} {
		c := sampleCard(quotes...)
		if text, err := c.choose(raw, true, quotes); err != failed || text != "" {
			t.Errorf("invalid choice accepted: %q -> %q, %v", raw, text, err)
		}
	}
	c := sampleCard(quotes...)
	if _, err := c.choose(`{"basis":["H1"],"slots":[{"period":"morning","choice":"free"}]}`, false, quotes); err != failed {
		t.Fatal("plan created without permission")
	}
}

const visitMuseum = `{"basis":["H1"],"slots":[{"period":"morning","choice":"visit","ref":"H1","place":"博物馆"}]}`

func TestHistoryCardAvoidsWithdrawnPlaces(t *testing.T) {
	for _, quotes := range [][]string{
		{"杭州不去博物馆。"},
		{"杭州博物馆待确认。"},
		{"杭州博物馆，雨天去西湖。"},
		{"杭州去博物馆。后来改去美术馆。"},
		{"杭州避开博物馆。"},
		{"杭州去博物馆。", "杭州博物馆已闭馆。"},
		{"杭州去博物馆。", "杭州博物馆之行已撤销。"},
	} {
		c := sampleCard(quotes...)
		text, err := c.choose(visitMuseum, true, quotes)
		if err != nil || !c.ClarifyPlan || !strings.Contains(text, "请确认") || strings.Contains(text, "上午可以去") {
			t.Errorf("unsafe plan %q: %q, %v", quotes, text, err)
		}
	}
}

func TestHistoryCardChecksUnselectedCorrections(t *testing.T) {
	for correction, clarify := range map[string]bool{
		"杭州第1天改去美术馆。":     true,
		"杭州第一天从博物馆换去美术馆。": true,
		"杭州第一天取消了。":       true,
		"杭州第二天改去美术馆。":     false,
	} {
		quotes := []string{"杭州第一天去博物馆。", correction}
		c := sampleCard(quotes...)
		c.Refs[1].Speaker, c.Refs[1].CreatedAt = "user", c.Refs[0].CreatedAt+1
		text, err := c.choose(visitMuseum, true, quotes)
		if err != nil || c.ClarifyPlan != clarify || strings.Contains(text, "上午可以去") == clarify {
			t.Errorf("correction %q: %q, %v", correction, text, err)
		}
	}
	s := "杭州第一天去博物馆。后来换去美术馆。"
	if hit, skipped := historySentence(s, "杭州"); skipped || hit.Text != s {
		t.Fatal("correction separated from original destination")
	}
}

func TestHistoryCardRestoresByRuneAndRejectsDamage(t *testing.T) {
	const quote = "杭州🌦雨天去博物馆。"
	const prefix = "到站见。"
	const when = 100
	c := sampleCard(quote)
	c.Refs[0].Start = utf8.RuneCountInString(prefix)
	c.Refs[0].End += c.Refs[0].Start
	c.Partial = true
	first, err := c.choose(visitMuseum, true, []string{quote})
	if err != nil || !strings.Contains(first, "只检查了部分记录") || !strings.Contains(first, "上午可以去博物馆") {
		t.Fatalf("bad initial rendering: %q, %v", first, err)
	}
	data, err := json.Marshal(c)
	if err != nil || strings.Contains(string(data), "博物馆") || strings.Contains(string(data), "杭州") {
		t.Fatal("source text leaked into stored projection")
	}
	var restored historyCard
	if err := json.Unmarshal(data, &restored); err != nil {
		t.Fatal(err)
	}
	idx := map[string]turnContext{"one": {ThreadID: "other", CreatedAt: when, Epoch: 1, History: 3, Notice: 2}}
	turns := map[string]Turn{"one": {Question: prefix + quote}}
	lookup := turnContext{Scope: "other_threads", ThreadID: "current", Epoch: 1, History: 3, Notice: 2}
	if out, ok := restored.restore(lookup, idx, turns); !ok || out != first {
		t.Fatalf("restore mismatch: %q, %v", out, ok)
	}
	for _, damage := range []func(*historyCard){
		func(v *historyCard) { v.Refs[0].End = math.MaxInt },
		func(v *historyCard) { v.Refs[0].Digest = "" },
		func(v *historyCard) { v.Refs[0].Speaker = "assistant" },
		func(v *historyCard) { v.Refs[0].CreatedAt++ },
		func(v *historyCard) { v.Use = []int{1, 1} },
		func(v *historyCard) { v.Slots[0].Start, v.Slots[0].End = math.MaxInt, math.MinInt+2 },
		func(v *historyCard) { v.Slots[0].Ref = 8 },
		func(v *historyCard) { v.Slots[0].Period = "night" },
	} {
		var v historyCard
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		damage(&v)
		if text, ok := v.restore(lookup, idx, turns); ok || text != "" {
			t.Errorf("corrupt projection exposed: %q", text)
		}
	}
	turns["one"] = Turn{Question: prefix + strings.Replace(quote, "博物馆", "美术馆", 1)}
	if _, ok := restored.restore(lookup, idx, turns); ok {
		t.Fatal("accepted same-length replacement")
	}
}
