package guards

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Many requests at once never hold more than the ceiling, and no more are sent than the try may send.
func TestCap_HeldAtOnce(t *testing.T) {
	c := NewCap(100, 1000)
	var taken atomic.Int64
	var wg sync.WaitGroup
	for range 200 {
		wg.Go(func() {
			if c.Raise(0, 30) {
				taken.Add(1)
			}
		})
	}
	wg.Wait()
	assert.Equal(t, int64(3), taken.Load())
	assert.False(t, c.Raise(30, 50), "a raise is counted too")
	c.Done(30, 5, true)
	assert.True(t, c.Raise(30, 50))
	_, cost, _ := c.Totals()
	assert.Equal(t, int64(5), cost)

	// What was not sent, as when the ceiling refused it, is not one of the requests; a free one that was sent is.
	few := NewCap(100, 2)
	require.True(t, few.Count())
	few.Done(0, 0, false)
	for range 2 {
		require.True(t, few.Count())
		few.Done(0, 0, true)
	}
	assert.False(t, few.Count())
	_, _, sent := few.Totals()
	assert.Equal(t, 2, sent)
}
