package schedule

import (
	"testing"
	"time"

	pb "qingbook/internal/services/calendar/proto"
)

func TestLocalOffsetsAtTransitions(t *testing.T) {
	ny, err := Zone("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"2027-03-14T02:30:00-05:00", "2027-03-14T02:30:00-04:00", "2027-11-07T01:30:00", "2027-07-01T12:00:00-05:00"} {
		if _, err := ParseLocal(s, ny); err == nil {
			t.Errorf("accepted nonexistent or ambiguous offset %q", s)
		}
	}
	var earlier int64
	for i, s := range []string{"2027-11-07T01:30:00-04:00", "2027-11-07T01:30:00-05:00"} {
		at, err := ParseLocal(s, ny)
		if err != nil {
			t.Fatal(err)
		}
		slot := Slot(at, at+time.Hour.Milliseconds(), ny)
		if !slot.Ambiguous || slot.LocalStart != s {
			t.Fatalf("unmarked offset %v", slot)
		}
		if i == 1 && at-earlier != time.Hour.Milliseconds() {
			t.Fatal("fold collapsed")
		}
		earlier = at
	}
	if Slot(earlier+time.Hour.Milliseconds(), earlier+2*time.Hour.Milliseconds(), ny).Ambiguous {
		t.Fatal("ordinary time marked as ambiguous")
	}
}

func TestValidateRange(t *testing.T) {
	valid := func() *pb.TimeConstraints {
		return &pb.TimeConstraints{TimeZone: "UTC", FromTime: 1, ToTime: Fortnight + 1, DurationMinutes: 60}
	}
	if _, err := ValidateRange(valid()); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*pb.TimeConstraints){
		func(c *pb.TimeConstraints) { c.ToTime++ },
		func(c *pb.TimeConstraints) { c.Weekdays = []int32{0, 0} },
		func(c *pb.TimeConstraints) { c.DurationMinutes = 0 },
		func(c *pb.TimeConstraints) { c.TimeZone = "Local" },
		func(c *pb.TimeConstraints) { c.EarliestStart = 800; c.LatestEnd = 700 },
		func(c *pb.TimeConstraints) { c.PreferredStart = 1440 },
		func(c *pb.TimeConstraints) { c.Missing = []string{"date"} },
	} {
		c := valid()
		mutate(c)
		if _, err := ValidateRange(c); err == nil {
			t.Errorf("accepted %v", c)
		}
	}
}
