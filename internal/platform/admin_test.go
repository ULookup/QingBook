package platform

import (
	"strings"
	"testing"
)

func TestManagementAndToolJSON(t *testing.T) {
	for _, input := range []string{`null`, `[]`, `{"text":null}`, `{"text":"a","text":"b"}`, `{"text":"a","te\u0078t":"b"}`, `{"TEXT":"a"}`, `{"text":"a","other":true}`, `{"text":"a"} {}`, `{"text":"a"`, `{"text":"a"}` + strings.Repeat(" ", 32<<10)} {
		var req struct {
			Text string `json:"text"`
		}
		if DecodeJSON(strings.NewReader(input), &req) == nil {
			t.Fatal("ambiguous JSON accepted")
		}
	}
	var ok struct {
		Text string `json:"text"`
	}
	if DecodeJSON(strings.NewReader(`{"text":"青书"}`), &ok) != nil || ok.Text != "青书" {
		t.Fatal("valid JSON rejected")
	}
}
