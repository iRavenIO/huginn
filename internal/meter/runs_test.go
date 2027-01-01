package meter

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/iRavenIO/huginn/internal/meterkeys"
)

func TestRunCells(t *testing.T) {
	now := time.Date(2027, 1, 10, 12, 0, 0, 0, time.UTC)
	at := func(run string, used int64, from, to float64) spent {
		ago := func(h float64) time.Time { return now.Add(-time.Duration(h * float64(time.Hour))) }
		return spent{run, 100, used, ago(from), ago(to)}
	}
	got := runCells([]spent{
		at("long", 5, 50, 49.5), at("long", 7, 26, 25.5), at("long", 11, 2, 1.5), at("long", 1, 1.6, 1.6), // never a whole day's pause
		at("again", 40, 60, 59), at("again", 3, 30, 29), at("again", 2, 6, 5), // the first was another ceiling
		at("over", 9, 26, 25),
	}, now)
	sums := map[string]int64{}
	for _, c := range got {
		sums[c.Cell.ID] = c.Sum
		assert.Equal(t, int64(100), c.Cell.Limit)
		assert.Equal(t, meterkeys.KindRun, c.Cell.Kind)
	}
	assert.Equal(t, map[string]int64{"long": 24, "again": 5}, sums)
}
