package schedule

import (
	"slices"
	"time"

	p "qingbook/internal/platform"
	calendarpb "qingbook/internal/services/calendar/proto"
)

const Fortnight = int64(14 * 24 * time.Hour / time.Millisecond)

// ParseLocal checks that the supplied offset actually existed in this zone.
// time.Date normalizes skipped wall times and silently picks one side of a
// repeated hour, neither of which is acceptable for a confirmed schedule.
func ParseLocal(value string, zone *time.Location) (int64, error) {
	t, err := time.Parse(time.RFC3339, value)
	if err != nil || t.UnixMilli() < 1 || t.Nanosecond()%int(time.Millisecond) != 0 {
		return 0, p.Invalid
	}
	_, offset := t.Zone()
	_, actual := t.In(zone).Zone()
	if offset != actual {
		return 0, p.Invalid
	}
	return t.UnixMilli(), nil
}

// Check both adjacent offsets, including zones with non-hour transitions.
func repeated(t time.Time) bool {
	_, offset := t.Zone()
	for _, d := range []time.Duration{-24 * time.Hour, 24 * time.Hour} {
		_, other := t.Add(d).Zone()
		if other != offset {
			_, actual := t.Add(time.Duration(offset-other) * time.Second).Zone()
			if other == actual {
				return true
			}
		}
	}
	return false
}

func Slot(start, end int64, zone *time.Location) *calendarpb.TimeSlot {
	a, b := time.UnixMilli(start).In(zone), time.UnixMilli(end).In(zone)
	return &calendarpb.TimeSlot{StartTime: start, EndTime: end,
		LocalStart: a.Format(time.RFC3339Nano), LocalEnd: b.Format(time.RFC3339Nano), Ambiguous: repeated(a) || repeated(b)}
}

func ValidateRange(c *calendarpb.TimeConstraints) (*time.Location, error) {
	loc, err := Zone(c.GetTimeZone())
	if err != nil || c.FromTime <= 0 || c.ToTime <= c.FromTime || c.ToTime > 253402300799999 ||
		c.ToTime-c.FromTime > Fortnight || c.DurationMinutes < 1 ||
		int64(c.DurationMinutes)*time.Minute.Milliseconds() > c.ToTime-c.FromTime ||
		c.EarliestStart < 0 || c.EarliestStart >= 1440 || c.LatestEnd < 0 || c.LatestEnd > 1440 ||
		c.LatestEnd != 0 && c.EarliestStart >= c.LatestEnd || c.PreferredStart < 0 || c.PreferredStart >= 1440 ||
		len(c.Missing) > 0 || len(c.Weekdays) > 7 {
		return nil, p.Invalid
	}
	for i, d := range c.Weekdays {
		if d < 0 || d > 6 || slices.Contains(c.Weekdays[:i], d) {
			return nil, p.Invalid
		}
	}
	return loc, nil
}
