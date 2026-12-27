package places

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestPlaces(t *testing.T) {
	var p Places
	assert.True(t, p.Take("a"))
	assert.True(t, p.Take("a"))
	assert.False(t, p.Take("a"), "one member takes no more than two")
	assert.True(t, p.Take("b"))
	assert.True(t, p.Take("c"))
	assert.False(t, p.Take("d"), "there are four")
	p.Give("a")
	assert.True(t, p.Take("d"))
	for _, m := range []string{"a", "b", "c", "d"} {
		p.Give(m)
	}
	assert.Zero(t, p.Taken())
	assert.Empty(t, p.of, "a member who left is forgotten")
}

func TestPlaces_ManyAtOnce(t *testing.T) {
	var p Places
	var got atomic.Int64
	var all sync.WaitGroup
	for range 50 {
		all.Go(func() {
			if p.Take("a") {
				got.Add(1)
			}
		})
	}
	all.Wait()
	assert.EqualValues(t, OfOne, got.Load())
}
