package assistant

import (
	"cmp"
	"context"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

type historyQuery struct {
	Query, Order string
	From, Until  int64
	Limit        int
}

// The model can only narrow an already established scope. Defaults apply
// strictly to omitted fields. In particular, an explicit zero is invalid.
func parseHistoryQuery(raw string, intent historyIntent, loc *time.Location) (historyQuery, error) {
	a := struct {
		Query string  `json:"query"`
		Order string  `json:"order"`
		From  *string `json:"from"`
		To    *string `json:"to"`
		Limit int     `json:"limit"`
	}{Order: "relevance", Limit: 3}
	if len(raw) > 1024 || parseArgs(raw, &a) != nil ||
		(intent.Scope != "thread" && intent.Scope != "other_threads") || intent.Notice != "" || intent.From >= intent.Until ||
		a.Limit < 1 || a.Limit > 5 || (a.From == nil) != (a.To == nil) ||
		(a.Order != "relevance" && a.Order != "newest" && a.Order != "oldest") ||
		!strings.Contains(intent.Topic, a.Query) || utf8.RuneCountInString(a.Query) > 32 || !historyKeyword(a.Query) {
		return historyQuery{}, toolRejected
	}
	q := historyQuery{Query: a.Query, Order: a.Order, Limit: a.Limit, From: intent.From, Until: intent.Until}
	if a.From != nil {
		start, err1 := time.ParseInLocation(time.DateOnly, *a.From, loc)
		end, err2 := time.ParseInLocation(time.DateOnly, *a.To, loc)
		q.From, q.Until = start.UnixMilli(), end.AddDate(0, 0, 1).UnixMilli()
		if err1 != nil || err2 != nil || start.Format(time.DateOnly) != *a.From || end.Format(time.DateOnly) != *a.To ||
			q.From >= q.Until || q.From < intent.From || q.Until > intent.Until {
			return historyQuery{}, toolRejected
		}
	}
	return q, nil
}

var historyFiller = regexp.MustCompile(`(?i)^(?:[的我你在里中呢吗啊了吧呀有是啥]|什么|怎么|哪里|哪个|哪天|如何|之前|以前|前面|关于|这[个件次些条]|那[个件次些条]|上次|时候|当时|聊过?|提到|说过?|讨论过?|记得|历史|记录|内容|事情|东西|全部|所有|其他|助手|会话|对话|聊天|一下|查找|搜索|请|帮我|找回|the|a|of|all|that|my|it|what|[[:space:][:punct:]，。？！])+$`)

func historyKeyword(key string) bool {
	if key != strings.TrimSpace(key) || historyFiller.MatchString(key) || !historySafe(key) {
		return false
	}
	letters := 0
	for _, r := range key {
		switch {
		case unicode.IsLetter(r), unicode.IsDigit(r):
			letters++
		case !strings.ContainsRune(" -_·+.", r) && !unicode.Is(unicode.So, r):
			return false
		}
	}
	return letters >= 2
}

type historyMatch struct {
	OperationID, Speaker, Text string
	CreatedAt                  int64
	Start, End                 int // half-open Unicode code point offsets in the original turn
}

const historyStops = "。！？!?\n"

var (
	historyCondition    = regexp.MustCompile(`如果|若是|只有|除非|前提|仅限|雨天|晴天|下雨`)
	historyContinuation = regexp.MustCompile(`^\s*(?:如果|若|只有|除非|前提|雨天|晴天|下雨|否则|不然|但|不过|而是|其实|(?:后来|现在|目前|最终)?(?:不去|取消|(?:改|换)[为去到成选约]|调整为|变更为|更正为|作废|撤销|撤回|暂缓|避开|跳过|不再|别去|已取消|待定))`)
)

func historyStart(text string, at int) int {
	if i := strings.LastIndexAny(text[:at], historyStops); i >= 0 {
		_, size := utf8.DecodeRuneInString(text[i:])
		return i + size
	}
	return 0
}

func historyEnd(text string, at int) int {
	if i := strings.IndexAny(text[at:], historyStops); i >= 0 {
		i += at
		_, size := utf8.DecodeRuneInString(text[i:])
		return i + size
	}
	return len(text)
}

// Keep qualifiers and corrections attached to the original quote. Never
// truncate the result or choose between ambiguous occurrences.
func historySentence(text, key string) (historyMatch, bool) {
	at := strings.Index(text, key)
	if at < 0 {
		return historyMatch{}, false
	}
	start, end := historyStart(text, at), historyEnd(text, at+len(key))
	if strings.Contains(text[end:], key) {
		return historyMatch{}, true
	}
	for start > 0 {
		_, size := utf8.DecodeLastRuneInString(text[:start])
		prev := historyStart(text, start-size)
		if !historyCondition.MatchString(text[prev:start]) {
			break
		}
		start = prev
	}
	for end < len(text) && historyContinuation.MatchString(text[end:]) {
		end = historyEnd(text, end)
	}
	sentence := strings.TrimSpace(text[start:end])
	length := utf8.RuneCountInString(sentence)
	if length > 240 {
		return historyMatch{}, true
	}
	start += strings.Index(text[start:end], sentence)
	from := utf8.RuneCountInString(text[:start])
	return historyMatch{Text: sentence, Start: from, End: from + length}, false
}

// terms emits adjacent Han pairs. A literal check for those pairs avoids
// allocating a word map for each candidate in a Chinese-only search.
func historyScore(keywords map[string]bool, text string) int {
	score := 0
	var words map[string]bool
	for k := range keywords {
		first, _ := utf8.DecodeRuneInString(k)
		hit := strings.Contains(text, k)
		if !unicode.Is(unicode.Han, first) {
			if words == nil {
				words = terms(text)
			}
			hit = words[k]
		}
		if hit {
			score++
		}
	}
	return score
}

// rows contain only authorized turns, with ineligible answers removed.
// Rank before deduplicating so a repeated statement uses the requested date.
func matchHistory(ctx context.Context, rows []Turn, intent historyIntent, query historyQuery, prior []historyMatch) ([]historyMatch, bool) {
	type ranked struct {
		historyMatch
		score int
	}
	var matches []ranked
	partial := false
	keywords := terms(intent.Topic)
	for _, row := range rows {
		if ctx.Err() != nil {
			return nil, false
		}
		if row.CreatedAt < query.From || row.CreatedAt >= query.Until {
			continue
		}
		add := func(role, text string) {
			m, skipped := historySentence(text, query.Query)
			partial = partial || skipped
			if m.Text == "" {
				return
			}
			m.OperationID, m.Speaker, m.CreatedAt = row.OperationID, role, row.CreatedAt
			score := 0
			if query.Order == "relevance" {
				score = historyScore(keywords, m.Text)
			}
			matches = append(matches, ranked{m, score})
		}
		add("user", row.Question)
		add("assistant", row.Answer)
	}
	slices.SortFunc(matches, func(a, b ranked) int {
		if query.Order == "relevance" {
			if a.score != b.score {
				return cmp.Compare(b.score, a.score)
			}
			if a.Speaker != b.Speaker {
				return cmp.Compare(b.Speaker, a.Speaker)
			}
		}
		if a.CreatedAt != b.CreatedAt {
			if query.Order == "oldest" {
				return cmp.Compare(a.CreatedAt, b.CreatedAt)
			}
			return cmp.Compare(b.CreatedAt, a.CreatedAt)
		}
		return cmp.Or(cmp.Compare(a.OperationID, b.OperationID), cmp.Compare(b.Speaker, a.Speaker), cmp.Compare(a.Start, b.Start))
	})
	seen := map[[2]string]bool{}
	for _, m := range prior {
		seen[[2]string{m.Speaker, m.Text}] = true
	}
	out := make([]historyMatch, 0, min(len(matches), query.Limit))
	for _, m := range matches {
		if ctx.Err() != nil {
			return nil, false
		}
		key := [2]string{m.Speaker, m.Text}
		if seen[key] {
			continue
		}
		// The full source already passed the guard at commit. Recheck
		// only the candidate excerpts that might leave this process.
		if !historySafe(m.Text) {
			continue
		}
		if len(out) == query.Limit || len(out)+len(prior) >= maxHistoryHits {
			return out, true
		}
		seen[key] = true
		out = append(out, m.historyMatch)
	}
	return out, partial
}
