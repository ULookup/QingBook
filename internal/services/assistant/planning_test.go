package assistant

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	calendarpb "qingbook/internal/services/calendar/proto"
)

func TestPlanningReferencesAndConflicts(t *testing.T) {
	messages := []eventText{{Text: "羽毛球，东门集合"}, {Text: "南门集合"}}
	extract := func(kind, response string) (*calendarpb.EventDraft, error) {
		out := new(eventOutput)
		if err := json.Unmarshal([]byte(response), out); err != nil {
			t.Fatal(err)
		}
		d := &calendarpb.EventDraft{Kind: kind}
		return d, extractEvent(d, time.UTC, messages, []string{"id1", "id2"}, out)
	}
	fields := `{"fields":[{"field":"title","source":1,"value":"羽毛球","quote":"羽毛球"},{"field":"location","source":1,"value":"东门","quote":"东门集合"},{"field":"location","source":2,"value":"南门","quote":"南门集合"}]}`
	d, err := extract("publish", fields)
	if err != nil {
		t.Fatal(err)
	}
	if d.Appointment.Location != "" || len(d.Candidates) != 3 || d.Candidates[2].MessageId != "id2" || !slices.Contains(d.Missing, "location") || !slices.Contains(d.Missing, "end_time") {
		t.Fatalf("conflict or missing fields not reported %v", d)
	}
	d, err = extract("change", fields)
	if err != nil || d.Appointment != nil || len(d.Candidates) != 3 {
		t.Fatal("model selected an edit")
	}
	for _, bad := range []string{
		`{"fields":[{"field":"location","source":2,"value":"东门","quote":"东门集合"}]}`,
		`{"fields":[{"field":"location","source":1,"value":"南门","quote":"东门集合"}]}`,
		`{"fields":[{"field":"location","source":99,"value":"东门","quote":"东门集合"}]}`,
		`{"fields":[{"field":"confirm","source":1,"value":"东门","quote":"东门集合"}]}`,
	} {
		if _, err := extract("save", bad); err == nil {
			t.Fatalf("unverified evidence accepted %s", bad)
		}
	}
}
