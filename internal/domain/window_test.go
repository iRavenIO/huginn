package domain

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWindowAt(t *testing.T) {
	utc := func(s string) time.Time {
		at, err := time.Parse(time.RFC3339, s)
		require.NoError(t, err)
		return at
	}
	for _, c := range []struct{ name, zone, kind, now, stamp, start, end string }{
		{"day", "UTC", "day", "2026-03-11T13:00:00Z", "20260311", "2026-03-11T00:00:00Z", "2026-03-12T00:00:00Z"},
		{"week from Monday, on a Sunday", "UTC", "week", "2026-03-15T23:59:59Z", "20260309", "2026-03-09T00:00:00Z", "2026-03-16T00:00:00Z"},
		{"week, on the Monday", "UTC", "week", "2026-03-16T00:00:00Z", "20260316", "2026-03-16T00:00:00Z", "2026-03-23T00:00:00Z"},
		{"week over the year's end", "UTC", "week", "2027-01-01T12:00:00Z", "20261228", "2026-12-28T00:00:00Z", "2027-01-04T00:00:00Z"},
		{"month over the year's end", "UTC", "month", "2026-12-31T23:59:59Z", "20261201", "2026-12-01T00:00:00Z", "2027-01-01T00:00:00Z"},
		{"ahead of UTC", "Asia/Tokyo", "day", "2026-12-31T15:00:00Z", "20270101", "2026-12-31T15:00:00Z", "2027-01-01T15:00:00Z"},
		{"a day of 23 hours", "Europe/Berlin", "day", "2026-03-29T12:00:00Z", "20260329", "2026-03-28T23:00:00Z", "2026-03-29T22:00:00Z"},
		{"a day of 25 hours", "Europe/Berlin", "day", "2026-10-25T12:00:00Z", "20261025", "2026-10-24T22:00:00Z", "2026-10-25T23:00:00Z"},
		{"a month over a change", "Europe/Berlin", "month", "2026-03-31T12:00:00Z", "20260301", "2026-02-28T23:00:00Z", "2026-03-31T22:00:00Z"},
		// Sao Paulo, 2018-11-04: the clocks went from 00:00 to 01:00.
		{"no midnight", "America/Sao_Paulo", "day", "2018-11-04T12:00:00Z", "20181104", "2018-11-04T03:00:00Z", "2018-11-05T02:00:00Z"},
		{"before no midnight", "America/Sao_Paulo", "day", "2018-11-04T02:59:59Z", "20181103", "2018-11-03T03:00:00Z", "2018-11-04T03:00:00Z"},
		// Samoa left out 2011-12-30.
		{"a day left out", "Pacific/Apia", "day", "2011-12-30T10:00:00Z", "20111231", "2011-12-30T10:00:00Z", "2011-12-31T10:00:00Z"},
		// Havana, 2025-11-02: the clocks go from 01:00 back to 00:00, so midnight comes twice.
		{"midnight twice", "America/Havana", "day", "2025-11-02T05:30:00Z", "20251102", "2025-11-02T04:00:00Z", "2025-11-03T05:00:00Z"},
		// Goose Bay, 2010-11-07: 00:01 went back to 23:01 of the day before.
		{"the date returns", "America/Goose_Bay", "day", "2010-11-07T03:30:00Z", "20101107", "2010-11-07T03:00:00Z", "2010-11-08T04:00:00Z"},
	} {
		loc, err := Zone(c.zone)
		require.NoError(t, err)
		w, err := WindowAt(c.kind, utc(c.now), loc)
		require.NoError(t, err)
		assert.Equal(t, c.stamp, w.Stamp, c.name)
		assert.Equal(t, c.start, w.Start.UTC().Format(time.RFC3339), c.name)
		assert.Equal(t, c.end, w.End.UTC().Format(time.RFC3339), c.name)
	}
}

// Every moment is inside its own window, and windows follow each other without a gap.
func TestWindowAt_Partition(t *testing.T) {
	for _, zone := range []string{"America/Santiago", "America/Havana", "Asia/Beirut", "Europe/Berlin", "Australia/Lord_Howe"} {
		loc, err := Zone(zone)
		require.NoError(t, err)
		for _, kind := range []string{WindowDay, WindowWeek, WindowMonth} {
			var last Window
			for at := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC); at.Year() < 2028; at = at.Add(15 * time.Minute) {
				if last.Stamp != "" && at.Before(last.End) && at.Minute() != 0 {
					continue
				}
				w, err := WindowAt(kind, at, loc)
				require.NoError(t, err)
				require.True(t, !at.Before(w.Start) && at.Before(w.End), "%s %s %s %v", zone, kind, at, w)
				if last.Stamp != "" && w.Stamp != last.Stamp {
					require.True(t, w.Start.Equal(last.End), "%s %s gap at %s", zone, kind, at)
				}
				last = w
			}
		}
	}
}

func TestZoneAndWindow_Refused(t *testing.T) {
	for _, name := range []string{"", "Local", "Mars/Olympus", "../etc/passwd"} {
		_, err := Zone(name)
		assert.Error(t, err, name)
	}
	_, err := WindowAt("year", time.Now(), time.UTC)
	assert.Error(t, err)
	_, err = WindowAt(WindowDay, time.Now(), nil)
	assert.Error(t, err)
	_, err = WindowAt(WindowDay, time.Time{}, time.UTC)
	assert.Error(t, err)
}
