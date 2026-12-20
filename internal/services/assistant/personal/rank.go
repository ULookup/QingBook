package personal

import (
	"cmp"
	"math"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Lexical matching backs up vectors for names, numbers and exact phrases.
// Adjacent Han characters work without a tokenizer.
func terms(text string) map[string]bool {
	out := map[string]bool{}
	var prev rune
	var word []rune
	flush := func() {
		if len(word) > 1 || len(word) == 1 && unicode.IsDigit(word[0]) {
			out[string(word)] = true
		}
		word = word[:0]
	}
	for _, r := range text {
		if unicode.Is(unicode.Han, r) {
			flush()
			if prev != 0 {
				out[string([]rune{prev, r})] = true
			}
			prev = r
		} else {
			prev = 0
			if unicode.IsLetter(r) || unicode.IsNumber(r) {
				word = append(word, r)
			} else {
				flush()
			}
		}
	}
	flush()
	for _, stop := range []string{"喜欢", "我喜", "我的", "偏好", "我爱", "平时", "习惯", "通常", "一般", "我想", "希望", "自己", "prefer", "like", "my", "the", "and", "for", "to", "me"} {
		delete(out, stop)
	}
	return out
}

type match struct {
	Candidate
	lexical   int
	required  bool
	relevance float64
}

var weekday = regexp.MustCompile(`(周|星期|礼拜)([一二三四五六日天])`)

func day(text string) string {
	if parts := weekday.FindStringSubmatch(text); parts != nil {
		return strings.ReplaceAll(parts[2], "天", "日")
	}
	return ""
}

var bedtime = regexp.MustCompile(`[该才想]睡|几点睡|睡觉|睡下|上床|就寝|入睡|晚间|半夜|bedtime`)
var brew = regexp.MustCompile(`壶|冲|器具|用具|设备|咖啡机|器材|制作|brew|make|maker`)

var commuting = regexp.MustCompile(`通勤|上班|下班|commut`)
var roomFeature = regexp.MustCompile(`住什么房|房型|房间|卫浴|客房|浴室|床型|床房|room`)
var locationOnly = regexp.MustCompile(`只.{0,3}(地段|位置|距离)|配置一样|条件一样|到站|远近`)
var overnight = regexp.MustCompile(`夜间|夜里|晚间|每晚|睡眠时长|overnight`)
var archiving = regexp.MustCompile(`备份|归档|压缩|存档|打包|archive|backup`)
var availability = regexp.MustCompile(`日程|有(事|空|时间)|没空|方便|安排|固定|任务|计划|要(交|做)|预约|闲暇|available|free|schedule`)

// Match the narrowest requested subject. Broader preferences are useful
// for open-ended choices, not when the user asks about one attribute.
func relevance(q string, keys []string, c Candidate, lexical int, recurring bool) (float64, bool) {
	key := c.Key
	if recurring {
		return 3, true
	}
	switch c.Topic {
	case "food":
		if prefix(key, "food.avoid") {
			return 3, true
		}
		if key == "food.style" && slices.ContainsFunc(keys, func(k string) bool { return prefix(k, "food.cooking") }) {
			return 1, false
		}
		if prefix(key, "food.preference") || key == "food" {
			return 1, false
		}
	case "drink":
		if key == "drink.caffeine" && (slices.Contains(keys, "drink.coffee") || slices.Contains(keys, "drink.tea") && strings.Contains(q, "点")) {
			return 3, true
		}
		if prefix(key, "drink.coffee") && coffee.MatchString(q) {
			if key == "drink.coffee.brew" && brew.MatchString(q) {
				return 2, false
			}
			if sugar.MatchString(q) {
				if strings.HasSuffix(key, ".sugar") {
					return 3, true
				}
				return 0, false
			}
		}
	case "schedule":
		if key == "schedule.sleep.nap" && overnight.MatchString(q) && !slices.Contains(keys, key) {
			return 0, false
		}
		if key == "schedule.sleep.wake" && bedtime.MatchString(q) && !slices.Contains(keys, "schedule.sleep.wake") {
			return 0, false
		}
		if key == "schedule.sleep" && !bedtime.MatchString(q) && (slices.Contains(keys, "schedule.sleep.wake") || slices.Contains(keys, "schedule.sleep.nap")) {
			return 0, false
		}
		if len(keys) > 1 && slices.Contains(keys, "schedule") && !slices.Contains(keys, key) {
			return 0, false
		}
	case "study":
		// The user's general learning method is independent from a
		// specific foreign-language skill or vocabulary technique.
		if key == "study" && studyMethod.MatchString(q) {
			return 2, false
		}
		if (key == "study") != slices.Contains(keys, "study") {
			return 0, false
		}
	case "tech":
		// A generic command-line question does not need a user's commit
		// conventions or debugging setup.
		if prefix(key, "tech.tools") && key != "tech.tools" && !slices.Contains(keys, key) {
			return 0, false
		}
	case "work":
		if key == "work.format" && slices.Contains(keys, "work.writing") && strings.Contains(q, "比较像") {
			return 0, false
		}
	case "sport":
		if prefix(key, "sport.run") && slices.ContainsFunc(keys, func(k string) bool { return prefix(k, "sport.run") }) {
			return 2, false
		}
	case "files":
		if key == "files.archive" && (slices.Contains(keys, "hobby.photo.organization") || slices.Contains(keys, "files.notes")) && !archiving.MatchString(q) {
			return 0, false
		}
	case "travel":
		// A conditional commute must not be recalled on a normal day,
		// and a long-distance preference does not govern the commute.
		weather := slices.Contains(keys, "travel.commute.weather")
		if weather || slices.Contains(keys, "travel.commute") {
			both := weather && compareConditions.MatchString(q)
			if prefix(key, "travel.transport") || !both && prefix(key, "travel.commute") && (key == "travel.commute.weather") != weather {
				return 0, false
			}
		}
		location := slices.Contains(keys, "travel.hotel.location")
		if location && prefix(key, "travel.commute") && !commuting.MatchString(q) {
			return 0, false
		}
		if key == "travel.hotel" && location && (!roomFeature.MatchString(q) || locationOnly.MatchString(q)) ||
			key == "travel.hotel.location" && !location && roomFeature.MatchString(q) {
			return 0, false
		}
		if key == "travel.sightseeing" && slices.Contains(keys, "travel.itinerary") {
			return 1, false
		}
	}
	for _, k := range keys {
		if key != k && prefix(k, key) {
			return 1, false
		}
		if !prefix(key, k) {
			continue
		}
		if strings.Contains(k, ".") || key == k {
			return 2, strings.HasSuffix(key, ".avoid")
		}
		if k == "schedule" && day(q) != "" {
			continue
		}
		if lexical > 0 || c.Similarity >= .52 {
			return .5, false
		}
	}
	return 0, false
}

// Multiple drinks may be compared in one question. Keep each named
// scope. A default must never conflict with a scoped sweetness setting.
func scopeCoffee(q string, current map[string]Candidate) {
	if !coffee.MatchString(q) {
		return
	}
	const general = "drink.coffee.sugar"
	_, hasDefault := current[general]
	var named, specific bool
	for _, kind := range coffeeType {
		if kind.match.MatchString(q) {
			named = true
			_, available := current["drink.coffee."+kind.key+".sugar"]
			specific = specific || available
		}
	}
	if specific && !strings.Contains(q, "普通咖啡") {
		delete(current, general)
	}
	if named || hasDefault {
		for _, kind := range coffeeType {
			if !kind.match.MatchString(q) {
				key := "drink.coffee." + kind.key
				delete(current, key)
				delete(current, key+".sugar")
			}
		}
	}
}

var (
	studyMethod       = regexp.MustCompile(`学习习惯|学新|入门方式|教学|学习方式|学习方法|study habits?`)
	compareConditions = regexp.MustCompile(`分开|分别|对比|各(选|说|列|推荐)|正常.{0,8}(雨|雪)|compare|both`)
	choiceMade        = regexp.MustCompile(`已(经)?(决定|定|选|用)|确定(用|选|要)|这(次|回|单)(我)?(要|用|选|按|改|喝|吃)|只想(听|看|喝|吃|用)|\b(already chose|decided on|this time use)\b`)
)

// Honor a choice in the current request without suppressing an
// independent preference asked for in another clause. For example,
// "use SQLite, show it in my usual language" fixes the database only.
func fixedChoices(q string) []string {
	if !choiceMade.MatchString(q) {
		return nil
	}
	var fixed, ambiguous, requested []string
	for _, clause := range split.Split(q, -1) {
		if explicitPreference.MatchString(clause) {
			requested = append(requested, specific(fieldsIn(clause))...)
		} else if choiceMade.MatchString(clause) && !strings.ContainsAny(clause, "?？") {
			keys := specific(fieldsIn(clause))
			if len(keys) == 1 {
				fixed = append(fixed, keys[0])
			} else {
				ambiguous = append(ambiguous, keys...)
			}
		}
	}
	// Only a choice that mentions multiple attributes needs a second
	// clause to disambiguate which one the user wants help with.
	for _, key := range ambiguous {
		if !slices.Contains(requested, key) {
			fixed = append(fixed, key)
		}
	}
	return fixed
}

// Rank works only on the caller's already authorized, current facts. Apply
// the same subject gate to both retrieval paths and direct constraints.
func Rank(query string, intent Intent, candidates []Candidate, limit int) []string {
	if !intent.Recall || intent.Skip || intent.Clarify || limit <= 0 {
		return nil
	}
	q := normalize(query)
	keys := specific(fieldsIn(q))
	fixed := fixedChoices(q)
	week := day(q)
	if !availability.MatchString(q) && (len(keys) != 1 || keys[0] != "schedule") {
		week = ""
	}
	words := terms(q)
	// For an explicit question about one's own habits with no recognized
	// field, allow only strong semantic matches near the best hit. Without
	// an encoder the safe fallback here is an empty result.
	semanticOnly := len(intent.Topics) == 0
	best := .55
	current := map[string]Candidate{}
	for _, c := range candidates {
		if c.ID == "" || c.Key == "" || c.Topic != topic(c.Key) || slices.Contains(fixed, c.Key) ||
			!semanticOnly && !slices.Contains(intent.Topics, c.Topic) && (week == "" || day(c.Text) != week) {
			continue
		}
		if old, ok := current[c.Key]; !ok || old.UpdatedAt < c.UpdatedAt || old.UpdatedAt == c.UpdatedAt && c.ID > old.ID {
			current[c.Key] = c
		}
	}
	scopeCoffee(q, current)
	if semanticOnly {
		for _, c := range current {
			if c.Similarity <= 1 && c.Similarity > best {
				best = c.Similarity
			}
		}
		limit = min(limit, 3)
	}
	var found []match
	for _, c := range current {
		text := normalize(c.Text)
		if text == "" || utf8.RuneCountInString(text) > 128 || unsafe(text) || transient(text) || enumeration.MatchString(text) ||
			slices.ContainsFunc(intent.Forget, func(k string) bool { return k == "*" || prefix(c.Key, k) }) {
			continue
		}
		if math.IsNaN(c.Similarity) || c.Similarity < 0 || c.Similarity > 1 {
			c.Similarity = 0
		}
		lexical := 0
		for term := range terms(text) {
			if words[term] {
				lexical++
			}
		}
		value, required := .5, false
		if semanticOnly {
			if c.Similarity < .55 || c.Similarity < best-.04 {
				continue
			}
		} else {
			value, required = relevance(q, keys, c, lexical, week != "" && day(text) == week)
		}
		if value == 0 {
			continue
		}
		// A verified field match is an exact keyword hit even if the
		// current question uses a synonym and vectors are unavailable.
		if value >= 1 {
			lexical++
		}
		found = append(found, match{c, lexical, required, value})
	}
	slices.SortFunc(found, func(a, b match) int {
		return cmp.Or(cmp.Compare(b.lexical, a.lexical), cmp.Compare(b.relevance, a.relevance), cmp.Compare(b.UpdatedAt, a.UpdatedAt), strings.Compare(a.ID, b.ID))
	})
	for i := range found {
		if i >= 16 {
			found[i].lexical = 0
		}
	}
	slices.SortFunc(found, func(a, b match) int {
		if a.required != b.required {
			if a.required {
				return -1
			}
			return 1
		}
		score := func(m match) float64 { return m.relevance + m.Similarity + float64(min(m.lexical, 4))*.08 }
		return cmp.Or(cmp.Compare(score(b), score(a)), cmp.Compare(b.UpdatedAt, a.UpdatedAt), strings.Compare(a.ID, b.ID))
	})
	limit = min(limit, 12)
	var out []string
	seen := map[string]bool{}
	for _, m := range found {
		if !m.required && (m.lexical == 0 && m.Similarity == 0 || len(out) >= 6 && len(intent.Topics) == 1) {
			continue
		}
		if slices.Contains(out, m.ID) || seen[m.Text] {
			continue
		}
		out = append(out, m.ID)
		seen[m.Text] = true
		if len(out) == limit {
			break
		}
	}
	return out
}
