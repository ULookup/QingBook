package assistant

import (
	"encoding/json"
	"strings"
	"testing"

	p "qingbook/internal/platform"
	spacepb "qingbook/internal/services/space/proto"
)

func TestProtectedText(t *testing.T) {
	source := "请 @阿明 下周一之前不要支付 50 美元，见 https://example.test/path?q=1。"
	masked, restore, err := protectText(source)
	if err != nil || strings.Contains(masked, "阿明") || strings.Contains(masked, "example") || strings.Count(masked, "[[P") != 2 {
		t.Fatalf("protected text = %q, err = %v", masked, err)
	}
	translation := "Please [[P1]] do not pay $50 before next Monday. See [[P2]]."
	if got, err := restore(translation); err != nil || !strings.Contains(got, "@阿明") || !strings.Contains(got, "https://example.test/path?q=1") {
		t.Fatalf("restoration = %q, err = %v", got, err)
	}
	for _, edit := range [][2]string{{"not", ""}, {"50", "500"}, {"$", "€"}, {"before", "after"}, {"next", ""}, {"Monday", "Tuesday"},
		{"[[P1]]", "[[P2]]"}, {"[[P1]]", "[[P1]]X"}, {"[[P2]]", "[[P2]]/altered"}, {"[[P1]]", "@陌生人"}, {"[[P2]]", "[[P2]] [[P3]]"}, {"[[P1]]", "https://test.com [[P1]]"}} {
		if _, err := restore(strings.Replace(translation, edit[0], edit[1], 1)); err == nil {
			t.Errorf("accepted mutation %v", edit)
		}
	}
	for _, pair := range [][2]string{
		{"我周五不能到，最多出 50 元", "不好意思，周五我无法到场，最多出 50 元。"},
		{"如果可以的话，请在 14:30 UTC+8 之前交付 5 公斤", "If possible, deliver 5 kg before 14:30 UTC+8."},
		{"下周一之前不要付款", "Don't pay before next Monday."},
		{"报名周五截止", "Registration closes on Friday."},
		{"周五是报名截止日期", "The registration deadline is Friday."},
		{"明天下午 3 点开会", "Meeting tomorrow at 3 pm."},
		{"明天下午三点开会", "Meeting tomorrow at 3 pm."},
		{"最多出五十元", "At most 50 yuan."},
		{"周一付 50 美元，周二付 60 欧元", "Pay USD 50 on Monday, 60 EUR on Tuesday."},
		{"周一付 50 美元，周二付 60 欧元", "Pay $50 on Monday, €60 on Tuesday."},
		{"周一付 50 美元，周二付 60 欧元", "Pay USD50 on Monday, 60EUR on Tuesday."},
	} {
		_, verify, err := protectText(pair[0])
		if err != nil {
			t.Fatal(err)
		}
		if _, err := verify(pair[1]); err != nil {
			t.Errorf("rejected %q → %q: %v", pair[0], pair[1], err)
		}
	}
	for _, pair := range [][2]string{
		{"我周五不能到，最多出 50 元", "我周五能到，最多出 50 元"},
		{"报名周五截止", "Registration opens on Friday."},
		{"报名周五截止", "Registration closes on Thursday."},
		{"我周五不能到，最多出 50 元", "我周五不能到，出 50 元"},
		{"如果可以，今天见", "今天见"},
		{"14:30 UTC+8", "14:30 UTC+9"},
		{"只要 5 公斤", "只要 5 克"},
		{"下午三点", "下午五点"},
		{"最多出五十元", "最多出一百元"},
		{"周一付 50 美元，周二付 60 欧元", "Pay 50 EUR on Monday, 60 USD on Tuesday."},
		{"5 公斤和 6 克", "5 g and 6 kg"},
	} {
		_, verify, _ := protectText(pair[0])
		if _, err := verify(pair[1]); err == nil {
			t.Errorf("accepted %q → %q", pair[0], pair[1])
		}
	}
}

func TestBasicPrivacyUsesOriginalRuneOffsets(t *testing.T) {
	text := "🎨电话 １３８-００１３-８０００，邮箱 me@example.test，住幸福路12号3栋601室，微信 wx_12345，每周三晚独自在家。"
	review := basicPrivacy(text)
	if len(review.Findings) != 4 || !safeForReview(review.RedactedText) {
		t.Fatalf("unexpected review %v", review)
	}
	for _, raw := range []string{"１３８", "example", "幸福路", "601", "wx_12345"} {
		if strings.Contains(review.RedactedText, raw) {
			t.Errorf("unmasked %q", raw)
		}
	}
	hit := review.Findings[0]
	if got := string([]rune(text)[hit.Start:hit.End]); got != "１３８-００１３-８０００" {
		t.Fatalf("wrong replacement range %q", got)
	}
	var result privacyOutput
	if err := json.Unmarshal([]byte(`{"risks":[{"quote":"每周三晚独自在家","risk":"暴露规律独处时段","replacement":"有时在家"}]}`), &result); err != nil {
		t.Fatal(err)
	}
	if !result.findings(text, review) || len(review.Findings) != 5 {
		t.Fatal("missing combination risk")
	}
	hit = review.Findings[4]
	if got := string([]rune(text)[hit.Start:hit.End]); got != "每周三晚独自在家" {
		t.Fatalf("wrong combination offset %q", got)
	}
	routine := basicPrivacy("电话是 13800138000，住在 123 Main Street, Apt 6B，每周一 19:00-21:00 独自在家")
	if !safeForReview(routine.RedactedText) || strings.Contains(routine.RedactedText, "6B") || !strings.Contains(routine.RedactedText, "19:00-21:00") {
		t.Fatalf("incorrect redaction of routine %q", routine.RedactedText)
	}
	for _, unsafe := range []string{"电话一三八零零一三八零零零", "13\u200b800138000", "号码 1•3•8•0•0•1•3•8•0•0•0", "邮箱 m＠test.com", "幸福路12号"} {
		if safeForReview(unsafe) {
			t.Errorf("missed explicit identifier %q", unsafe)
		}
	}
}

func TestCommentEvidenceAndScope(t *testing.T) {
	rows := []*spacepb.AIComment{
		{CommentId: "reply", Text: "不赞成，@同伴", ParentCommentId: "root", SourceVersion: "1/1"},
		{CommentId: "root", Text: "赞成", SourceVersion: "1/0"},
	}
	frame := commentFrame(rows)["comments"]
	if frame[0].Parent != "C2" || strings.Contains(frame[0].Text, "同伴") || commentFrame(rows[:1])["comments"][0].Parent != "" {
		t.Fatalf("unscoped frame %+v", frame)
	}
	version := commentVersion("post", rows)
	rows[0].SourceVersion = "3/1"
	if commentVersion("post", rows) == version {
		t.Fatal("grant version was ignored")
	}
	var output commentOutput
	if err := json.Unmarshal([]byte(`{"points":[
		{"category":"view","text":"所有人一致同意","sources":["C2"]},
		{"category":"oppose","text":"不赞成","sources":["C1"]},
		{"category":"support","text":"赞成","sources":["C2","C3"]},
		{"category":"question","text":"编造了时间 17:30","sources":["C1"]},
		{"category":"question","text":"有疑问","sources":[]}]}`), &output); err != nil {
		t.Fatal(err)
	}
	points := verifiedPoints(output, rows)
	if len(points) != 1 || points[0].SourceIds[0] != "reply" {
		t.Fatalf("unverified evidence %v", points)
	}
}

func TestExpressionPreviewExpiresAndBindsDraft(t *testing.T) {
	ctx := p.WithIdentity(t.Context(), p.Identity{UID: "caller", Session: "phone"})
	db, err := p.Open(ctx, "assistant", "", t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if err = db.Migrate(ctx, Models); err != nil {
		t.Fatal(err)
	}
	s := &Service{DB: db}
	if err := s.advance(ctx, 1, false, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.rememberPreview(ctx, 1, "proof", "v"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.checkPreview(ctx, 1, "changed", true); err != obsolete {
		t.Fatalf("changed draft: %v", err)
	}
	if _, err := s.checkPreview(ctx, 1, "proof", true); err != nil {
		t.Fatal(err)
	}
	if _, err := s.checkPreview(ctx, 1, "proof", true); err != obsolete {
		t.Fatalf("consent reused: %v", err)
	}
	if err := s.rememberPreview(ctx, 1, "proof", "v"); err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&ExpressionDraft{}).Where(p.Fields{"draft_scope": draftScope(ctx)}).Update("expires_at", 1).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := s.checkPreview(ctx, 1, "proof", false); err != obsolete {
		t.Fatalf("expired preview: %v", err)
	}
}
