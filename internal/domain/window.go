package domain

import (
	"errors"
	"fmt"
	"time"
)

// The windows of a ceiling.
const (
	WindowDay   = "day"
	WindowWeek  = "week"
	WindowMonth = "month"
)

// Window is one calendar window: Start is its first moment, End the first moment of the next one.
type Window struct {
	Start, End time.Time
	// Stamp is the window's first day as YYYYMMDD.
	Stamp string
}

// Zone reads a time zone name. An empty name and "Local" are refused: they would follow the machine.
func Zone(name string) (*time.Location, error) {
	if name == "" || name == "Local" {
		return nil, errors.New("domain: no time zone is named")
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		return nil, fmt.Errorf("domain: unknown time zone %q: %w", name, err)
	}
	return loc, nil
}

// WindowAt returns the window of this kind that holds the moment now. A week begins on Monday.
func WindowAt(kind string, now time.Time, loc *time.Location) (Window, error) {
	if loc == nil || now.IsZero() {
		return Window{}, errors.New("domain: a window needs a time and a zone")
	}
	y, m, d := now.In(loc).Date()
	// Dates are counted in UTC, where every day exists.
	first := time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
	var next func(time.Time) time.Time
	switch kind {
	case WindowDay:
		next = func(t time.Time) time.Time { return t.AddDate(0, 0, 1) }
	case WindowWeek:
		first = first.AddDate(0, 0, -((int(first.Weekday()) + 6) % 7))
		next = func(t time.Time) time.Time { return t.AddDate(0, 0, 7) }
	case WindowMonth:
		first = first.AddDate(0, 0, 1-d)
		next = func(t time.Time) time.Time { return t.AddDate(0, 1, 0) }
	default:
		return Window{}, fmt.Errorf("domain: unknown window %q", kind)
	}
	// Where clocks go back over midnight the local date returns to the day before. The window that has begun stays.
	for !now.Before(dayStart(next(first), loc)) {
		first = next(first)
	}
	return Window{Start: dayStart(first, loc), End: dayStart(next(first), loc), Stamp: first.Format("20060102")}, nil
}

// dayStart is the first moment whose local date is the given date or later. Midnight need not exist on that day,
// or it may come twice. date is that date at 00:00 UTC.
func dayStart(date time.Time, loc *time.Location) time.Time {
	// The earliest moment that reads 00:00 of the date, under any offset in use around it.
	var first time.Time
	for at := date.Add(-48 * time.Hour); !at.After(date.Add(48 * time.Hour)); at = at.Add(6 * time.Hour) {
		_, offset := at.In(loc).Zone()
		midnight := date.Add(-time.Duration(offset) * time.Second)
		if _, there := midnight.In(loc).Zone(); there == offset && (first.IsZero() || midnight.Before(first)) {
			first = midnight
		}
	}
	if !first.IsZero() {
		return first.In(loc)
	}
	// No moment reads 00:00: the clocks jumped over it. Search for the jump.
	before, after := date.Add(-48*time.Hour).Unix(), date.Add(48*time.Hour).Unix()
	for after-before > 1 {
		mid := before + (after-before)/2
		y, m, d := time.Unix(mid, 0).In(loc).Date()
		if time.Date(y, m, d, 0, 0, 0, 0, time.UTC).Before(date) {
			before = mid
		} else {
			after = mid
		}
	}
	return time.Unix(after, 0).In(loc)
}
