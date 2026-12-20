package assistant

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Recognize one calendar restriction only. An unsupported or second date
// must never turn a date-bound lookup into a scan of the full month.
const (
	isoHistoryDate    = `[0-9]{4}-[0-9]{2}-[0-9]{2}`
	localHistoryDate  = `(?:[0-9]{4}\s*年\s*)?[0-9]{1,2}\s*月\s*[0-9]{1,2}\s*[日号]`
	singleHistoryDate = isoHistoryDate + `|` + localHistoryDate + `|前天|昨天|今天`
)

var (
	historyDates       = regexp.MustCompile(`(?:从|在)?\s*(?:((?:最)?近\s*(?:[0-9]{1,2}|[一二三四五六七八九十两])\s*天|近一周|[上本这]周[一二三四五六日天]?)|(` + singleHistoryDate + `)(?:\s*(?:至|到|~|～|—|-)\s*(` + singleHistoryDate + `|[0-9]{1,2}\s*[日号]))?)`)
	historyTimeWords   = regexp.MustCompile(`[0-9０-９零〇一二三四五六七八九十]{1,4}\s*(?:月|年|号|日|周|星期|时|点|[/.-][0-9])|(?:今|去|明|前|上|下|近|这|本|个)(?:周|星期|年|月)|[昨今明前后](?:天|日|晚|早)|前[几两]天|最近|近期|月初|月底|上旬|下旬|周[一二三四五六日末天]|星期|礼拜|天前|[0-9]+天|近[一二三四五六七八九十]+天`)
	historyIncomplete  = regexp.MustCompile(`^\s*(?:至|到|~|～|—|-|之前|以后|之后|以前|起|上午|中午|下午|晚上|凌晨|傍晚|末)`)
	historyChineseDate = regexp.MustCompile(`^(?:([0-9]{4})年)?(?:([0-9]{1,2})月)?([0-9]{1,2})[日号]$`)
)

func historyDay(raw string, today, base time.Time) (time.Time, bool) {
	switch raw {
	case "今天":
		return today, true
	case "昨天":
		return today.AddDate(0, 0, -1), true
	case "前天":
		return today.AddDate(0, 0, -2), true
	}
	loc := today.Location()
	if strings.Contains(raw, "-") {
		when, err := time.ParseInLocation(time.DateOnly, raw, loc)
		return when, err == nil && when.Format(time.DateOnly) == raw
	}
	parts := historyChineseDate.FindStringSubmatch(strings.Join(strings.Fields(raw), ""))
	if parts == nil {
		return time.Time{}, false
	}
	year, month := base.Year(), base.Month()
	if parts[2] != "" {
		m, _ := strconv.Atoi(parts[2])
		month = time.Month(m)
		year = today.Year()
		// A range from December into January can cross the year boundary.
		if month == time.December && today.Month() == time.January {
			year--
		}
	}
	if parts[1] != "" {
		year, _ = strconv.Atoi(parts[1])
	}
	d, _ := strconv.Atoi(parts[3])
	when := time.Date(year, month, d, 0, 0, 0, 0, loc)
	return when, when.Year() == year && when.Month() == month && when.Day() == d
}

func historyWindow(text string, now time.Time) (string, int64, int64, bool) {
	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	start, end := today.AddDate(0, 0, -29), today.AddDate(0, 0, 1)
	m := historyDates.FindStringSubmatch(text)
	if m != nil {
		var first, last time.Time
		switch {
		case m[1] == "":
			var ok bool
			first, ok = historyDay(m[2], today, today)
			if !ok {
				return "", 0, 0, false
			}
			last = first
			if m[3] != "" {
				last, ok = historyDay(m[3], today, first)
				if !ok {
					return "", 0, 0, false
				}
			}
		case strings.Contains(m[1], "周") && m[1] != "近一周":
			first = today.AddDate(0, 0, -(int(today.Weekday())+6)%7)
			last = today
			if strings.HasPrefix(m[1], "上") {
				last = first.AddDate(0, 0, -1)
				first = first.AddDate(0, 0, -7)
			}
			if days := []rune(m[1]); len(days) == 3 {
				offset := min(6, slices.Index([]rune("一二三四五六日天"), days[2]))
				first = first.AddDate(0, 0, offset)
				last = first
			}
		default:
			days := 7
			if m[1] != "近一周" {
				_, span, _ := strings.Cut(m[1], "近")
				span = strings.TrimSpace(strings.TrimSuffix(span, "天"))
				days, _ = strconv.Atoi(span)
				if span == "两" {
					days = 2
				} else if days == 0 {
					days = 1 + slices.Index([]rune("一二三四五六七八九十"), []rune(span)[0])
				}
			}
			if days < 1 {
				return "", 0, 0, false
			}
			first, last = today.AddDate(0, 0, 1-days), today
		}
		if last.Before(first) || last.Before(start) || last.After(today) {
			return "", 0, 0, false
		}
		if first.After(start) {
			start = first
		}
		end = last.AddDate(0, 0, 1)
		before, after, _ := strings.Cut(text, m[0])
		if historyIncomplete.MatchString(after) {
			return "", 0, 0, false
		}
		text = before + " " + after
	}
	if historyTimeWords.MatchString(text) {
		return "", 0, 0, false
	}
	return text, start.UnixMilli(), end.UnixMilli(), true
}
