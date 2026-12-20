//go:build deepseek

package tests

import (
	"encoding/base64"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"qingbook/internal/app"
	p "qingbook/internal/platform"
)

// Explicit opt-in only. This uses an isolated local cluster, fresh accounts
// and synthetic messages. Never print model responses or credentials.
func liveAssistant(t *testing.T) *fixture {
	t.Helper()
	key := os.Getenv("DEEPSEEK_API_KEY")
	if key == "" || os.Getenv("QS_TEST_HTTP") != "" {
		t.Fatal("requires DEEPSEEK_API_KEY and local test mode")
	}
	admin := p.Random(32)
	f := start(t, false, func(c *app.Config) {
		c.ConfigMasterKey = base64.StdEncoding.EncodeToString([]byte(p.Random(16)))
		c.ConfigAdminToken = admin
		c.ConfigReadToken = p.Random(32)
	})
	url := f.app.AdminURL + "/admin/v1/ai"
	management(t, "PUT", url, admin, obj{"expected_version": 0, "api_key": key, "settings": obj{
		"enabled": true, "model": "deepseek-flash", "endpoint": "https://api.deepseek.com/chat/completions",
	}}, 200)
	return f
}

// Request assertions must report failures to the current subtest.
func liveDevice(t *testing.T, d device) device {
	f := *d.fixture
	f.t = t
	d.fixture = &f
	return d
}

func TestDeepSeekAssistant(t *testing.T) {
	f := liveAssistant(t)
	owner, reader := f.register(), f.register()
	_, a, b := allowCompletion(t, owner, reader)
	thread := reader.do("StartAssistantThread", nil)["thread_id"].(string)
	turn := reader.do("AskAssistant", ask(thread, "请只回复汉字“你好”。"))
	if !strings.Contains(turn["answer"].(string), "你好") {
		t.Fatal("unexpected assistant output")
	}
	message := owner.send(a, "下周一之前不要付款。")
	src := with(b, obj{"message_id": message["message_id"]})
	translation := reader.do("TranslateMessage", operation(with(src, obj{"target_language": "en"})))
	if !strings.Contains(strings.ToLower(translation["answer"].(string)), "monday") {
		t.Fatal("weekday was lost")
	}
	owner.do("SetGroupAI", operation(with(a, obj{"enabled": false, "expected_version": 1})))
	desktop := reader.desktop()
	rows := items(desktop.do("ListAIHistory", src), "records")
	if len(rows) != 1 || rows[0].(obj)["answer"] != translation["answer"] {
		t.Fatal("translation not available in history")
	}
}

func TestDeepSeekAssistantStream(t *testing.T) {
	f := liveAssistant(t)
	reader := f.register()
	ws := reader.socket(f.url)
	if err := ws.SetReadDeadline(time.Now().Add(45 * time.Second)); err != nil {
		t.Fatal("cannot set stream deadline")
	}
	id := p.ID("request")
	q := ask("live-stream", "请只回复汉字“你好”。")
	if err := ws.WriteJSON(obj{"protocol_version": 1, "request_id": id, "operation": "AskAssistantStream", "payload": q}); err != nil {
		t.Fatal("cannot send stream request")
	}
	var preview strings.Builder
	writing := false
	for seq := 1; ; {
		var frame obj
		if err := ws.ReadJSON(&frame); err != nil {
			t.Fatal("stream ended before the final response")
		}
		if frame["request_id"] != id {
			continue
		}
		payload, ok := frame["payload"].(obj)
		if !ok || frame["operation"] != "AskAssistantStream" {
			t.Fatal("invalid stream envelope")
		}
		if code, final := frame["code"]; final {
			text, _ := payload["answer"].(string)
			if code != "OK" || frame["event"] != nil || payload["operation_id"] != q["operation_id"] ||
				!writing || preview.Len() == 0 || text != preview.String() || !strings.Contains(text, "你好") {
				t.Fatal("stream did not deliver a matching preview and final answer")
			}
			return
		}
		if frame["seq"] != float64(seq) {
			t.Fatal("stream events out of order")
		}
		switch {
		case seq == 1:
			if frame["event"] != "progress" || payload["stage"] != "thinking" {
				t.Fatal("missing thinking progress")
			}
		case frame["event"] == "progress":
			if writing || payload["stage"] != "writing" {
				t.Fatal("unexpected stream progress")
			}
			writing = true
		default:
			text, _ := payload["text"].(string)
			if frame["event"] != "delta" || text == "" || !writing && strings.TrimSpace(text) != "" {
				t.Fatal("unexpected stream event")
			}
			preview.WriteString(text)
		}
		seq++
	}
}

func TestDeepSeekGroup(t *testing.T) {
	f := liveAssistant(t)
	a, b := f.register(), f.register()
	_, sa, sb := allowCompletion(t, a, b)
	a.send(sa, "羽毛球赛报名周五 18:00 截止。")
	a.send(sa, "有没有人建议改到南门集合？")
	request := a.send(with(sa, obj{"mention_ids": []string{b.uid}}), "@队友 你能带两个球吗？")
	summary := b.do("SummarizeGroup", operation(sb))
	if len(items(summary, "points")) == 0 || summary["source_count"] != float64(3) {
		t.Fatal("missing summary")
	}
	answer := b.do("AskGroup", operation(with(sb, obj{"question": "球赛报名什么时候截止？"})))
	if !strings.Contains(answer["answer"].(string), "18:00") || len(items(answer, "points")) == 0 {
		t.Fatal("missing deadline or citation")
	}
	list := b.do("ListGroupRequests", sb)
	if one(t, list, "items")["message_id"] != request["message_id"] {
		t.Fatal("missing directed request")
	}
	check(t, len(items(b.do("ListAIHistory", sb), "records")), 2)
}

func TestDeepSeekPlanning(t *testing.T) {
	f := liveAssistant(t)
	a, b := f.register(), f.register()
	_, sa, sb := allowCompletion(t, a, b)
	zone, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	date := time.Now().In(zone).AddDate(0, 0, 2)
	start := time.Date(date.Year(), date.Month(), date.Day(), 14, 0, 0, 0, zone)
	text := fmt.Sprintf("羽毛球赛定于%s下午14:00至16:00，在东门集合。", start.Format("2006年1月2日"))
	msg := b.send(sb, text)
	t.Run("event", func(t *testing.T) {
		a := liveDevice(t, a)
		v := a.do("PreviewEvent", planSelection(sa, "publish", msg["message_id"]))
		if v["status"] != "pending" || len(items(v, "candidates")) == 0 {
			t.Fatal("no reviewable candidate")
		}
		event, ok := v["appointment"].(obj)
		if !ok || event["start_time"] != fmt.Sprint(start.UnixMilli()) || event["end_time"] != fmt.Sprint(start.Add(2*time.Hour).UnixMilli()) {
			t.Fatal("unexpected event time")
		}
		check(t, len(items(a.do("GetHistory", sa), "messages")), 1)
	})
	t.Run("time", func(t *testing.T) {
		b := liveDevice(t, b)
		constraints := b.do("ParseTimeConstraints", with(sb, obj{"time_zone": "Asia/Shanghai", "text": "后天下午一点到六点之间约两小时。"}))
		check(t, constraints["duration_minutes"], 120)
		if constraints["from_time"] == "0" || constraints["to_time"] == "0" {
			t.Fatal("time window missing")
		}
	})
}

func TestDeepSeekExpression(t *testing.T) {
	f := liveAssistant(t)
	a, b := f.register(), f.register()
	_, _, sb := allowCompletion(t, a, b)
	t.Run("rewrite", func(t *testing.T) {
		b := liveDevice(t, b)
		v := b.do("RewriteDraft", with(sb, obj{"text": "帮我把文件发过来", "style": "polite", "draft_version": 1}))
		if v["text"] == "" {
			t.Fatal("missing rewrite")
		}
	})
	t.Run("privacy", func(t *testing.T) {
		b := liveDevice(t, b)
		draft := obj{"draft_version": 2, "text": "每周三晚独自在家。", "visibility": "public"}
		v := b.do("CheckPostPrivacy", draft)
		if v["preview_id"] == "" {
			t.Fatal("missing redaction preview")
		}
		v = b.do("CheckPostPrivacy", privacyConsent(draft, v))
		if v["basic_only"] != false {
			t.Fatal("privacy review unavailable")
		}
	})
	spaceAI(a, true, 0)
	post := a.do("CreatePost", operation(obj{"visibility": "public", "text": "分享摄影路线，推荐沿湖步道。"}))
	t.Run("comments", func(t *testing.T) {
		a, b := liveDevice(t, a), liveDevice(t, b)
		root := a.do("CreateComment", operation(obj{"post_id": post["post_id"], "text": "沿湖步道风景好，建议从北门出发。"}))
		v := b.do("SummarizeComments", operation(obj{"post_id": post["post_id"], "root_comment_id": root["comment_id"]}))
		if len(items(v, "points")) == 0 {
			t.Fatal("no supported comment")
		}
	})
	t.Run("greeting", func(t *testing.T) {
		b := liveDevice(t, b)
		v := b.do("DraftSpaceGreeting", obj{"post_id": post["post_id"], "expected_version": 1, "selection_start": 2, "selection_end": 6, "intent": "询问适合的摄影路线", "draft_version": 3})
		if v["preview_id"] == "" || v["text"] == "" {
			t.Fatal("missing greeting preview")
		}
	})
}

func TestDeepSeekMemoryAndCompletion(t *testing.T) {
	f := liveAssistant(t)
	a, b := f.register(), f.register()
	_, _, sb := allowCompletion(t, a, b)
	thread := b.do("StartAssistantThread", nil)["thread_id"].(string)
	setAI(b, true)
	b.do("AskAssistant", ask(thread, "我平时不吃辣"))
	next := b.do("StartAssistantThread", nil)["thread_id"].(string)
	if next == thread {
		t.Fatal("thread was reused")
	}
	turn := b.do("AskAssistant", ask(next, "今晚吃什么？请先说明我的忌口，然后推荐一道适合我的菜。"))
	if !strings.Contains(turn["answer"].(string), "辣") {
		t.Fatal("missing authorized dietary preference in the new thread")
	}
	setAI(b, false)
	empty := b.do("StartAssistantThread", nil)["thread_id"].(string)
	unrelated := b.do("AskAssistant", ask(empty, "我有什么忌口？不知道就只说不知道。"))
	if strings.Contains(unrelated["answer"].(string), "不吃辣") {
		t.Fatal("unexpected recall after revocation")
	}
	v := b.do("CompleteGroup", with(sb, obj{"draft_version": 1, "text": "感谢大家参加今天的活动，祝大家"}))
	if v["text"] == "" {
		t.Fatal("empty completion")
	}
}

func TestDeepSeekLearning(t *testing.T) {
	f := liveAssistant(t)
	a := f.register()
	setAI(a, true)
	a.do("AskAssistant", ask("brew", brewingStatement))
	if err := f.app.Assistant.LearnOnce(t.Context()); err != nil {
		t.Fatal("cannot process a synthetic learning job")
	}
	if count := personalCount(t, &modelFixture{fixture: f}, a); count != 1 {
		t.Fatal("no verified preference after extraction")
	}
	answer := a.do("AskAssistant", ask("other", "我平时在家用什么冲咖啡？知道的话只说器具名称，不知道就说不清楚。"))
	if !strings.Contains(answer["answer"].(string), "手冲壶") {
		t.Fatal("missing equipment after extraction")
	}
	a.do("AskAssistant", ask("privacy", "忘掉我喝咖啡的习惯"))
	if count := personalCount(t, &modelFixture{fixture: f}, a); count != 0 {
		t.Fatal("expected the extracted preference to be removed")
	}
}
