package personal

import (
	"slices"
	"strings"
	"unicode/utf8"
)

// ExtractionInstructions constrains the model to recognized fields in
// the current statement. The allowlist contains no user-supplied strings.
func ExtractionInstructions(text string) string {
	var keys []string
	for _, sentence := range sentences(text) {
		for _, key := range specific(fieldsIn(normalize(sentence))) {
			keys = distinct(keys, key)
		}
	}
	return `仅返回 JSON 对象 {"facts":[{"topic":"drink","key":"drink.coffee.brew","value":"手冲壶","condition":"在家","evidence":"我通常在家用手冲壶做咖啡","stable":true}]}。示例原句为“我通常在家用手冲壶做咖啡”。
仅选用户亲口明确表达、未来仍适用的本人习惯或偏好，最多三条。第三人、引文、命令、猜测、否定的推断、临时情况和隐私全部放弃。不确定返回 {"facts":[]}。
evidence 逐字复制 text 中的完整一句，包含逗号前后的内容，不能重写、调换或省略主语、否定和条件。value 是体现偏好的原文连续片段。condition 必须原样摘出时间、场合等适用条件，如“每周四”“出差”“在家”，没有条件填空字符串。仅长期有效才填 stable=true。key 选最具体的适用字段，topic 取 key 首段。允许字段为 ` + strings.Join(keys, ", ")
}

func sentences(text string) []string {
	return strings.FieldsFunc(text, func(r rune) bool { return strings.ContainsRune("。！!；;", r) })
}

// Validate accepts only independently verifiable evidence. Model-supplied
// values never become prompt text: the complete original statement does.
func Validate(text string, candidates []Extraction) []Fact {
	if !Analyze(text).Extract {
		return nil
	}
	// The server chooses boundaries, never model-generated character offsets.
	// Do not split at commas: a qualifier can precede the preference.
	source := sentences(text)
	var out []Fact
	for _, c := range candidates {
		quote := strings.Trim(strings.TrimSpace(c.Evidence), "。！!；;")
		if !c.Stable || quote == "" || utf8.RuneCountInString(quote) > 128 || c.Topic != topic(c.Key) {
			continue
		}
		i := slices.IndexFunc(source, func(s string) bool { return strings.TrimSpace(s) == quote })
		if i < 0 {
			continue
		}
		snippet := strings.TrimSpace(source[i])
		q := normalize(snippet)
		if !self.MatchString(q) || !stable.MatchString(q) || !slices.Contains(specific(fieldsIn(q)), c.Key) ||
			!utf8.ValidString(c.Value) || strings.TrimSpace(c.Value) == "" || !strings.Contains(snippet, c.Value) ||
			!strings.Contains(snippet, c.Condition) || contextual.MatchString(q) && !contextual.MatchString(normalize(c.Condition)) ||
			slices.ContainsFunc(out, func(f Fact) bool { return f.Key == c.Key || f.Text == snippet }) {
			continue
		}
		out = append(out, fact(c.Key, snippet))
		if len(out) == maxFacts {
			break
		}
	}
	return out
}
