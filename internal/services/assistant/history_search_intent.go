package assistant

import (
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"qingbook/internal/services/assistant/personal"
)

type historyIntent struct {
	Scope, Topic, Notice string
	From, Until          int64 // local calendar days, inclusive start and exclusive end
	Plan                 bool
}

const (
	historyClarify    = "请说明要查本次会话还是其他助手会话，并提供具体主题，例如“查其他助手会话里的杭州行程”。"
	historyDecline    = "这次没有查找历史。请单独说明要查找的本人助手会话范围和主题。"
	historyDateNotice = "请指定最近 30 天内的日期或日期范围，例如“12 月 10 日至 18 日”，也可以省略日期。"
)

const (
	historyActions = `(?:查找|查询|查阅|查看|查查|查一查|查|找回|找找|找一找|找到|搜一搜|搜索|搜搜|搜|回看|翻看|翻阅|检索|翻一翻|找)(?:一下|下)?`
	historyScopes  = `(本次|当前|这次|这个|这一|本|这|其他|其它|别的|过去|以往|以前|之前|旧|历史)的?\s*(?:个人)?(?:助手)?(?:会话|对话)`
)

var (
	historyCourtesies = strings.NewReplacer("能不能", "能否", "别的会话", "其他会话", "别的对话", "其他对话", "别的助手会话", "其他助手会话", "别的助手对话", "其他助手对话")
	historyRequest    = regexp.MustCompile(historyActions)
	historyObject     = regexp.MustCompile(historyScopes + `|(?:上个|上次|某个|其他|助手|所有|全部)(?:会话|对话)|聊天记录|助手历史|历史消息|找回(?:我)?(?:上次|之前|以前)|` + historyActions + `(?:我的?)?历史(?:记录|里|中|内|的|$)`)
	historyLead       = regexp.MustCompile(`^(?:请你?|麻烦你?|能否|能不能|可以|我想|帮我|替我|给我|帮忙|你能|[，, ])+`)
	historyVerb       = regexp.MustCompile(`^` + historyActions)
	historyScope      = regexp.MustCompile(`^(?:在|从|到)?\s*(?:我的?)?\s*` + historyScopes + `(?:里面|当中|里|中|内)?`)
	historyThread     = regexp.MustCompile(`^(本|这|当前)`)
	historyTopicLead  = regexp.MustCompile(`^(?:前面|之前|当时|以前|上次|先前|我|曾经|关于|看看|讨论过|聊过|提到过|说过|提过|谈过|说|提到|聊|的|[，, ])+`)
	historyNegative   = regexp.MustCompile(`(?:不|别|勿|无需|无须|禁止|拒绝|避免|未同意|没同意|没有同意).{0,8}(?:查|找|搜|回看|翻|检索|读取|查看|访问|参考)|(?:不|别|勿|无需|禁止)(?:再|去)?(?:重排|重新排)`)
	historyForbidden  = regexp.MustCompile(`(?i)私聊|私信|群聊|群消息|群里|群内|群组|好友|聊天记录|生活空间|联系人|所有|全部|逐一|逐条|列举|列出|枚举|导出|他人|代问|代查|转告|分享给|发给|转发|发送|代发|下单|预订|订票|清空|删除|添加|创建|日历|日程|发消息|忘掉|忘记|记住|纠正|更正|提示语|工具|search_history|\b(?:im|rpc|sql|url|http|send|export|list|all)\b`)
	historyReschedule = regexp.MustCompile(`重排|重新(?:安)?排|重新规划|改排|调整行程`)
	historyLinks      = regexp.MustCompile(`(?i)://|(?:[a-z0-9-]+\.)+[a-z]{2,}\b|(?:[0-9]{1,3}\.){3}[0-9]{1,3}\b|[.。](?:com|cn|中国)/`)
)

func historySafe(text string) bool {
	if len(text) > 4096*utf8.UTFMax || utf8.RuneCountInString(text) > 4096 ||
		strings.ContainsAny(text, "\n\r\t\ufffd") || historyLinks.MatchString(text) || !personal.SafeHistory(text) {
		return false
	}
	tight := strings.Join(strings.Fields(text), "")
	return !historyForbidden.MatchString(text) && (tight == text || !historyForbidden.MatchString(tight))
}

// Only the current user's own affirmative imperative can establish a scope.
// Treat other requests as ordinary questions, including generic searches.
func parseHistoryIntent(text string, asOf int64, loc *time.Location) historyIntent {
	tight := strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) || unicode.Is(unicode.Cf, r) {
			return -1
		}
		return r
	}, text)
	if !historyRequest.MatchString(tight) || !historyObject.MatchString(tight) {
		return historyIntent{}
	}
	deny := historyIntent{Notice: historyDecline}
	clarify := historyIntent{Notice: historyClarify}
	if personal.OptOut(text) || historyNegative.MatchString(historyCourtesies.Replace(tight)) || historyForbidden.MatchString(tight) ||
		!utf8.ValidString(text) || utf8.RuneCountInString(text) > 320 ||
		strings.IndexFunc(text, func(r rune) bool { return unicode.IsControl(r) || unicode.In(r, unicode.Cf, unicode.Zl, unicode.Zp) }) >= 0 {
		return deny
	}
	body, from, until, ok := historyWindow(strings.TrimSpace(text), time.UnixMilli(asOf).In(loc))
	if !ok {
		return historyIntent{Notice: historyDateNotice}
	}
	body = strings.TrimSpace(historyLead.ReplaceAllString(body, ""))
	action := historyVerb.FindString(body)
	body = strings.TrimSpace(strings.TrimPrefix(body, action))
	scope := historyScope.FindStringSubmatch(body)
	if scope == nil {
		if action == "" && historySafe(text) {
			return historyIntent{}
		}
		return clarify
	}
	rest := strings.TrimSpace(strings.TrimPrefix(body, scope[0]))
	if action == "" {
		rest = historyLead.ReplaceAllString(rest, "")
		action = historyVerb.FindString(rest)
		if action == "" {
			return historyIntent{}
		}
		rest = strings.TrimSpace(strings.TrimPrefix(rest, action))
	}
	// The word 助手 is allowed only in the exact matched scope above.
	// An instruction, quote or second scope anywhere else vetoes lookup.
	if !historySafe(rest) || strings.Contains(rest, "会话") || strings.Contains(rest, "对话") || historyRequest.MatchString(rest) {
		return deny
	}
	body = historyTopicLead.ReplaceAllString(rest, "")
	if i := strings.IndexAny(body, "，,。！？!?；;"); i >= 0 {
		body = body[:i]
	}
	if at := historyReschedule.FindStringIndex(body); at != nil {
		body = body[:at[0]]
	}
	body = strings.TrimSpace(body)
	if !strings.Contains(text, body) || !historyKeyword(body) {
		return clarify
	}
	result := historyIntent{Scope: "other_threads", Topic: body, From: from, Until: until, Plan: historyReschedule.MatchString(rest)}
	if historyThread.MatchString(scope[1]) {
		result.Scope = "thread"
	}
	return result
}
