package meter

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestPercent_RoundsDownAndHandlesTheEdges(t *testing.T) {
	for _, x := range []struct{ used, limit, want int64 }{
		{0, 100, 0},
		{0, 0, 0},
		{1, 0, 100},
		{1, 1000, 0},
		{999, 1000, 99},
		{1000, 1000, 100},
		{1999, 1000, 199},
		{2, 3, 66},
		{math.MaxInt64, math.MaxInt64, 100},
		{math.MaxInt64, 1, math.MaxInt64},
		{-1, 10, 0},
	} {
		assert.Equal(t, x.want, percent(x.used, x.limit), "%d of %d", x.used, x.limit)
	}
}
