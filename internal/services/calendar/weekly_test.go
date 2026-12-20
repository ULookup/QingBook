package calendar

import (
	"testing"
	"time"
)

func TestWeeklyLocalOffsets(t *testing.T) {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		month        time.Month
		day, hour, n int
		want         string
	}{
		{time.March, 7, 9, 1, "2027-03-14T09:30:00-04:00"},
		{time.March, 7, 2, 1, "2027-03-14T03:30:00-04:00"},
		{time.March, 7, 2, 2, "2027-03-21T02:30:00-04:00"},
		{time.October, 31, 1, 1, "2027-11-07T01:30:00-04:00"},
		{time.October, 31, 1, 2, "2027-11-14T01:30:00-05:00"},
	} {
		first := time.Date(2027, tc.month, tc.day, tc.hour, 30, 0, 0, loc)
		got := weeklyTime(first, tc.n).Format(time.RFC3339)
		if got != tc.want {
			t.Errorf("week %d after %s = %s, want %s", tc.n, first, got, tc.want)
		}
	}
}
