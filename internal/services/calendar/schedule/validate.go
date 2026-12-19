// Package schedule validates appointments and preferences at both entry points.
package schedule

import (
	"strings"
	"time"
	_ "time/tzdata" // scratch images have no system zoneinfo

	p "qingbook/internal/platform"
	calendarpb "qingbook/internal/services/calendar/proto"
)

// Zone rejects Go's process-relative "Local" and arbitrary zone file paths.
func Zone(name string) (*time.Location, error) {
	if name == "" || name == "Local" || len(name) > 128 || strings.ContainsAny(name, "\x00\\") {
		return nil, p.Invalid
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		return nil, p.Invalid
	}
	return loc, nil
}

func ValidateAppointment(a *calendarpb.Appointment) error {
	if a == nil || !p.ValidText(a.Title, 120) || a.StartTime < 1 || a.EndTime <= a.StartTime ||
		a.EndTime > 253402300799999 || a.Location != "" && !p.ValidText(a.Location, 300) ||
		a.Description != "" && !p.ValidText(a.Description, 2000) {
		return p.Invalid
	}
	_, err := Zone(a.TimeZone)
	return err
}

func ValidatePreferences(v *calendarpb.Preferences) error {
	if v == nil {
		return nil
	}
	if v.MinutesBefore < 0 || v.MinutesBefore > 30*24*60 || (!v.Remind && v.MinutesBefore != 0) || v.Note != "" && !p.ValidText(v.Note, 2000) {
		return p.Invalid
	}
	return nil
}
