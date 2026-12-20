package calendar

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	p "qingbook/internal/platform"
	pb "qingbook/internal/services/calendar/proto"
	"qingbook/internal/services/calendar/schedule"
)

func TestCandidateOrderingAndBoundaries(t *testing.T) {
	from := time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC).UnixMilli()
	hour := time.Hour.Milliseconds()
	c := &pb.TimeConstraints{TimeZone: "UTC", FromTime: from, ToTime: from + 5*hour, DurationMinutes: 60}
	busy := []busyInterval{{From: from, To: from + hour/2}, {From: from + hour/4, To: from + hour}}
	choices := candidateSlots(c, time.UTC, from, busy, 3)
	if len(choices) != 3 || choices[0].StartTime != from+hour {
		t.Fatalf("overlap or adjacency failure %v", choices)
	}
	exact := proto.CloneOf(c)
	exact.ToTime = from + 2*hour + 123
	only := candidateSlots(exact, time.UTC, from, []busyInterval{{From: from, To: from + hour + 123}}, 3)
	if len(only) != 1 || only[0].StartTime != from+hour+123 {
		t.Fatal("rounded away the only contiguous hour")
	}
	c.PreferredStart = 12 * 60
	choices = candidateSlots(c, time.UTC, from, busy, 3)
	for i, offset := range []int64{2 * hour, 3 * hour / 2, 5 * hour / 2} {
		if choices[i].StartTime != from+offset {
			t.Fatalf("incorrect preference order %v", choices)
		}
	}
	c.Weekdays = []int32{int32(time.Monday)}
	if len(candidateSlots(c, time.UTC, from, busy, 3)) != 0 {
		t.Fatal("ignored weekday")
	}
	c.Weekdays = []int32{int32(time.Saturday)}
	c.EarliestStart, c.LatestEnd = 11*60, 12*60
	choices = candidateSlots(c, time.UTC, from, busy, 3)
	if len(choices) != 1 || choices[0].EndTime != from+2*hour {
		t.Fatal("incorrect daily bounds")
	}
}

func TestSlotSelectionAcrossDST(t *testing.T) {
	zone, err := schedule.Zone("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2027, 11, 7, 0, 30, 0, 0, zone).UnixMilli()
	c := &pb.TimeConstraints{TimeZone: zone.String(), FromTime: start, ToTime: start + 4*time.Hour.Milliseconds(), DurationMinutes: 30, PreferredStart: 90}
	choices := candidateSlots(c, zone, start, nil, 3)
	if len(choices) != 3 || !choices[0].Ambiguous || !choices[1].Ambiguous || choices[0].LocalStart == choices[1].LocalStart {
		t.Fatalf("missing fold offsets %v", choices)
	}
	if err := checkWallTime(choices[0], choices[1], zone.String()); err == nil {
		t.Fatal("wrong offset accepted")
	}
	gap := &pb.TimeSlot{LocalStart: "2027-03-14T02:30:00-05:00", LocalEnd: "2027-03-14T03:30:00-04:00"}
	if err := checkWallTime(gap, choices[0], zone.String()); err == nil {
		t.Fatal("gap accepted")
	}
}

func TestActivityPatchUsesOnlyCheckedFields(t *testing.T) {
	a := &pb.Appointment{Title: "旧", StartTime: 1, EndTime: 1000, Location: "东门", TimeZone: "UTC", Description: "保留"}
	b := &pb.Appointment{Title: "新", StartTime: 600, Location: "南门"}
	selected, err := checkedChanges(a, b, []string{"location"})
	if err != nil {
		t.Fatal(err)
	}
	want := proto.CloneOf(a)
	want.Location = "南门"
	if !proto.Equal(want, selected) || a.Location != "东门" {
		t.Fatal("unchecked fields changed")
	}
	for _, mask := range [][]string{nil, {"location", "location"}, {"cancel"}, {"end_time"}, {"time_zone"}} {
		if _, err := checkedChanges(a, b, mask); err == nil {
			t.Fatalf("invalid change accepted %v", mask)
		}
	}
}

func TestProjectPlanningOnlyInvalidatesOriginalGrants(t *testing.T) {
	ctx := t.Context()
	db, err := p.Open(ctx, "calendar", "", t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	if err = db.Migrate(ctx, Models); err != nil {
		t.Fatal(err)
	}
	s := &Service{DB: db}
	for _, x := range []struct {
		id             string
		epoch, version int64
	}{
		{"old-policy", 1, 1}, {"old-member", 1, 3}, {"new", 2, 3}, {"manual", 2, 0},
	} {
		if err := db.Create(&Plan{UID: "v", CID: "g-1", Epoch: x.epoch, GroupVersion: x.version, OperationID: x.id, State: "pending", Draft: []byte("private")}).Error; err != nil {
			t.Fatal(err)
		}
	}
	checkDraft := func(id string, live bool) {
		t.Helper()
		var row Plan
		if err := db.Where(p.Fields{"operation_id": id}).Take(&row).Error; err != nil {
			t.Fatal(err)
		}
		if (len(row.Draft) != 0) != live || (row.State == "pending") != live {
			t.Fatalf("%s, state %s, bytes %d", id, row.State, len(row.Draft))
		}
	}
	for range 2 {
		if err := s.ProjectMembership(ctx, p.Event{Kind: "group_ai.changed", CID: "g-1", Version: 2}); err != nil {
			t.Fatal(err)
		}
	}
	checkDraft("old-policy", false)
	checkDraft("old-member", true)
	for _, id := range []string{"open", "mine"} {
		owner := "owner"
		if id == "mine" {
			owner = "v"
		}
		if err := db.Create(&Poll{PollID: id, CID: "g-1", Organizer: owner, Epoch: 1, Deadline: p.Now() + 60000, Details: []byte("poll")}).Error; err != nil {
			t.Fatal(err)
		}
		if err := db.Create(&PollVoter{PollID: id, UID: "v", Epoch: 1, Version: 1, Choices: 3}).Error; err != nil {
			t.Fatal(err)
		}
	}
	left := p.Event{Kind: "member.changed", CID: "g-1", Departed: "v", Epoch: 1, Time: p.Now()}
	if err := s.ProjectMembership(ctx, left); err != nil {
		t.Fatal(err)
	}
	checkDraft("old-member", false)
	checkDraft("new", true)
	checkDraft("manual", true)
	var votes []PollVoter
	if err := db.Find(&votes).Error; err != nil {
		t.Fatal(err)
	}
	if len(votes) != 1 || votes[0].PollID != "open" || votes[0].Choices != 0 {
		t.Fatal("old ballot or abandoned poll was retained")
	}
	if err := db.Model(&votes[0]).Updates(p.Fields{"epoch": 2, "choices": 1}).Error; err != nil {
		t.Fatal(err)
	}
	if err := s.ProjectMembership(ctx, left); err != nil {
		t.Fatal(err)
	}
	var current PollVoter
	if err := db.Take(&current).Error; err != nil || current.Choices != 1 {
		t.Fatal("late event removed new ballot", err)
	}
}
