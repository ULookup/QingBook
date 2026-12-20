package personal

import (
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"
)

const maxFacts = 3

var (
	singleExclusion = regexp.MustCompile(`^我的?忌口(?:是|只有|就是)([\p{Han}]{1,6}?)(?:这一样|这一个)?$`)
	mildFood        = regexp.MustCompile(`^我(?:平时|日常|一般|通常|从来)?(?:吃饭|点餐|点菜|吃菜)?(?:都|只)?(?:选|吃|要|点)不辣的?$`)
	meetingTime     = regexp.MustCompile(`^我(更|最)?(喜欢|习惯|偏爱|通常|一般|倾向)(在)?(上午|早上|下午|晚上|中午)(开会|安排会议)$`)
	coffee          = regexp.MustCompile(`咖啡|美式|拿铁|卡布奇诺|摩卡|手冲|冷萃|coffee|americano|latte|espresso|cappuccino|mocha`)
	coffeeType      = []field{
		slot("americano", "美式|americano"),
		slot("latte", "拿铁|latte"),
		slot("mocha", "摩卡|mocha"),
		slot("cappuccino", "卡布奇诺|cappuccino"),
		slot("espresso", "浓缩|espresso"),
	}
	sugar      = regexp.MustCompile(`糖|甜度|不甜|加甜|sugar|sweet`)
	avoid      = regexp.MustCompile(`^(?:(?:我|这人|也|还|平时|平常|向来|通常|一般|一直|从来|从小|以后|再也|不会|绝对|从|就)*(?:不吃|不碰|不放|不加|忌口|不喜欢吃)|(?:i )?(?:avoid|never eat|don't eat|do not eat|dislike|hate|no) )`)
	retraction = regexp.MustCompile(`我(现在|以后|已经|从现在起)?(可以吃|能吃|不再忌口|不再避开|恢复吃)|i (can eat|no longer avoid)`)
	contextual = anyOf(
		`饭后|饭前|[早中晚]上|[上中下]午|周[一二三四五六日天末]|工作日|之前|之后|点以后|点前|点后|在家|出差|下雨|在外|的时候`,
		`时我|仅在|除了|除非|只在|但|不过|而且|因为|所以`,
		`\b(if|when|after|before|unless|except|during|weekends?|morning|night|at home|but)\b`,
	)
	split       = regexp.MustCompile(`[。；;！!，,]|以及|并且|还有|同时`)
	conjunction = regexp.MustCompile(`和|、|或|及|跟|还有|也不吃| and | or `)
	remember    = regexp.MustCompile(`^(?:(?:请|麻烦|帮我|请你)?记住|记一下|记下|please remember|remember)(?:一下|我的偏好)?[，, ]*`)
)

// Only canonicalize complete, unqualified statements. A noun in a longer
// sentence is not evidence of a restriction on that ingredient.
var ingredients = []struct{ key, name, aliases string }{
	{"spicy", "辣", "辣|辣椒|辛辣|辣的|辛辣食物|辣的食物|spicy|spicy food|chili"},
	{"cilantro", "香菜", "香菜|芫荽|cilantro|coriander"},
	{"peanut", "花生", "花生|花生米|peanuts?"},
	{"onion", "洋葱", "洋葱|onions?"},
	{"garlic", "蒜", "蒜|大蒜|garlic"},
	{"seafood", "海鲜", "海鲜|seafood"},
	{"beef", "牛肉", "牛肉|beef"},
	{"pork", "猪肉", "猪肉|pork"},
	{"lamb", "羊肉", "羊肉|lamb"},
	{"egg", "鸡蛋", "鸡蛋|eggs?"},
	{"mushroom", "蘑菇", "蘑菇|mushrooms?"},
	{"nuts", "坚果", "坚果|nuts?"},
	{"meat", "肉", "肉|肉类|meat"},
}

var restrictions = func() []field {
	var out []field
	for _, i := range ingredients {
		out = append(out, slot("food.avoid."+i.key, "^(?:"+i.aliases+")$"))
	}
	return out
}()

func coffeeKey(text string) string {
	text = englishAccent.ReplaceAllString(text, "$1")
	if !coffee.MatchString(text) {
		return ""
	}
	key := "drink.coffee"
	for _, kind := range coffeeType {
		if kind.match.MatchString(text) {
			if key != "drink.coffee" {
				return ""
			} // multiple scopes
			key += "." + kind.key
		}
	}
	if sugar.MatchString(text) {
		key += ".sugar"
	}
	return key
}

// An exclusion can refer to an ingredient through a whole food phrase.
// Keep the wrapper anchored so a qualifier cannot be silently discarded.
var containing = regexp.MustCompile(`^含有?([\p{Han}]{1,6})的(?:食物|食品|菜肴|菜)$`)
var ingredientName = regexp.MustCompile(`^(?:[\p{Han}]{2,6}|[a-z]{3,16}(?: [a-z]{3,16})?)$`)
var notIngredient = regexp.MustCompile(`[我你这那的了时要能不才让去就请说想喜欢过用再]|之前|之后|有点|\b(the|any|this|that|some|it|when|after|today|before)\b`)

func restriction(noun string, explicit bool) Fact {
	noun = containing.ReplaceAllString(strings.TrimSpace(noun), "$1")
	for i, item := range restrictions {
		if item.match.MatchString(noun) {
			text := "我不吃" + ingredients[i].name
			if ingredients[i].key == "spicy" {
				text = "我平时不吃辣"
			}
			return fact(item.key, text)
		}
	}
	// An explicit short exclusion can name an ingredient outside the
	// synonym list. Keep independent fields without recording raw nouns
	// as schema identifiers. Never infer this from a bare mention.
	if explicit && ingredientName.MatchString(noun) && !notIngredient.MatchString(noun) {
		id := sha256.Sum256([]byte(noun))
		text := "我不吃" + noun
		if noun[0] < 128 {
			text = "I avoid " + noun
		}
		return fact("food.avoid.item."+hex.EncodeToString(id[:12]), text)
	}
	return Fact{}
}

func fact(key, text string) Fact {
	return Fact{Topic: topic(key), Key: key, Text: strings.TrimSpace(text)}
}

func simpleFacts(text string) []Fact {
	clean := strings.Trim(strings.TrimSpace(text), "。.!！ ")
	clean = remember.ReplaceAllString(clean, "")
	if mildFood.MatchString(clean) {
		return []Fact{restriction("辣", false)}
	}
	if m := singleExclusion.FindStringSubmatch(clean); m != nil {
		if f := restriction(m[1], true); f.Key != "" {
			return []Fact{f}
		}
	}
	if meetingTime.MatchString(clean) {
		return []Fact{fact("schedule.meeting.time", clean)}
	}
	if utf8.RuneCountInString(clean) > 96 || contextual.MatchString(normalize(clean)) {
		return nil
	}
	var out []Fact
	for _, part := range split.Split(clean, -1) {
		q := normalize(part)
		if q == "" || !stable.MatchString(q) && !change.MatchString(q) {
			return nil
		}
		var facts []Fact
		if coffee := coffeeKey(q); strings.HasSuffix(coffee, ".sugar") {
			facts = []Fact{fact(coffee, part)}
		} else if prefix := avoid.FindString(q); prefix != "" {
			for _, noun := range conjunction.Split(strings.TrimPrefix(q, prefix), -1) {
				if f := restriction(noun, strings.HasSuffix(prefix, "不吃") || strings.Contains(prefix, "eat ")); f.Key != "" {
					facts = append(facts, f)
				} else {
					facts = nil
					break
				}
			}
		}
		if len(facts) == 0 {
			if !self.MatchString(q) {
				return nil
			}
			key := preferred(fieldsIn(q))
			if key == "" || key == "schedule" || key == "drink" {
				return nil
			}
			if key == "drink.coffee" {
				key = coffeeKey(q)
			}
			if key == "food" {
				key = "food.preference"
			}
			facts = []Fact{fact(key, part)}
		}
		for _, f := range facts {
			if f.Key == "" || len(out) == maxFacts || slices.ContainsFunc(out, func(old Fact) bool { return old.Key == f.Key }) {
				return nil
			}
			out = append(out, f)
		}
	}
	return out
}
