package assistant

import (
	"encoding/json"
	"strings"
	"testing"

	messagepb "qingbook/internal/services/message/proto"
)

func TestEvidenceExcerpts(t *testing.T) {
	for _, tt := range []struct{ source, quote, want string }{
		{"先转达。报名不是周五截止，而是周四截止。请留意。", "周五截止", "报名不是周五截止，而是周四截止"},
		{"一条。下一条！第三条", "下一条！", "下一条！"},
		{"🏀明天集合\n注意：不在东门，在西门", "东门", "注意：不在东门，在西门"},
		{"改为周四。周五取消。", "周日", ""},
		{"我们周五见。周五不行。", "周五", ""},
		{strings.Repeat("长", 500) + "不能去", "能去", ""},
	} {
		if got := excerpt(tt.source, tt.quote); got != tt.want {
			t.Errorf("excerpt of %q = %q, want %q", tt.quote, got, tt.want)
		}
	}
}

func TestEvidenceConflictingDeadlines(t *testing.T) {
	items := []*messagepb.Item{
		{MessageId: "1", Text: "报名周四 18:00 截止。"},
		{MessageId: "2", Text: "报名周五 18:00 截止。"},
		{MessageId: "3", Text: "付款周三 18:00 截止。"},
	}
	var out evidenceOutput
	if err := json.Unmarshal([]byte(`{"points":[
		{"category":"answer","text":"周五","sources":[2]},
		{"category":"answer","text":"报名周五 18:00 截止。","sources":[2]},
		{"category":"answer","text":"16:00 截止","sources":[1]},
		{"category":"answer","text":"报名周四 18:00 截止。","sources":[999]}
	]}`), &out); err != nil {
		t.Fatal(err)
	}
	points := supportedPoints(true, out, items)
	if len(points) != 2 || points[0].SourceIds[0] != "2" || points[1].SourceIds[0] != "1" || points[0].Category != "pending" || points[1].Category != "pending" {
		t.Fatalf("did not present both deadlines for the same event: %v", points)
	}
	out.Points = out.Points[2:]
	if len(supportedPoints(true, out, items)) != 0 {
		t.Fatal("unsupported citations created an answer")
	}
}
