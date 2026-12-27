//go:build integration

package meterkeys

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Two copies whose clocks do not agree count in the cache's minute, and never pass the limit together.
func TestProviderRate_TwoCopiesOneCount(t *testing.T) {
	r := newRig(t)
	other := *r.m
	other.clock = &fixed{at: r.clk.Now().Add(48 * time.Hour)}
	const limit = 10
	p := ProviderLimit{ID: "prv_1", RPM: n(limit)}
	var mu sync.Mutex
	taken, refused := map[int64]int{}, 0
	var wg sync.WaitGroup
	for i := range 4 * limit {
		m := r.m
		if i%2 == 1 {
			m = &other
		}
		wg.Go(func() {
			slot, err := m.Take(ctx, p, 1)
			mu.Lock()
			defer mu.Unlock()
			var busy *Busy
			if errors.As(err, &busy) {
				assert.Positive(t, busy.RetryAfter)
				assert.LessOrEqual(t, busy.RetryAfter, time.Minute)
				refused++
				return
			}
			if assert.NoError(t, err) {
				taken[slot.minute]++
			}
		})
	}
	wg.Wait()
	assert.Positive(t, refused)
	for minute, got := range taken {
		assert.LessOrEqual(t, got, limit, "minute %d", minute)
	}
}

func TestProviderRate_SpendAndCancel(t *testing.T) {
	r := newRig(t)
	at := r.clk.Now()
	r.m.ProviderTime = func() time.Time { return at }
	p := ProviderLimit{ID: "prv_1", RPM: n(2), TPM: n(100)}
	read := func() any {
		return r.lua(`return redis.call('HMGET', KEYS[1], 'r', 't')`, r.m.providerKey("prv_1"))
	}
	a, err := r.m.Take(ctx, p, 40)
	require.NoError(t, err)
	b, err := r.m.Take(ctx, p, 40)
	require.NoError(t, err)
	ok, after, err := r.m.Room(ctx, p, 1)
	require.NoError(t, err)
	assert.False(t, ok)
	assert.Equal(t, time.Minute, after)
	require.NoError(t, a.Spend(ctx, 90))
	require.NoError(t, a.Cancel(ctx), "counted once")
	assert.Equal(t, []any{"2", "130"}, read())
	require.NoError(t, b.Cancel(ctx))
	require.NoError(t, b.Cancel(ctx))
	assert.Equal(t, []any{"1", "90"}, read())

	// In a later minute only what was used past the estimate is added.
	c, err := r.m.Take(ctx, p, 5)
	require.NoError(t, err)
	at = at.Add(time.Minute)
	require.NoError(t, c.Cancel(ctx))
	assert.Equal(t, []any{"2", "95"}, read())
	d, err := r.m.Take(ctx, p, 5)
	require.NoError(t, err)
	at = at.Add(time.Minute)
	require.NoError(t, d.Spend(ctx, 25))
	assert.Equal(t, []any{"0", "20"}, read())

	// No limits, nothing counted.
	slot, err := r.m.Take(ctx, ProviderLimit{ID: "prv_2"}, 5)
	require.NoError(t, err)
	assert.Nil(t, slot)
	assert.NoError(t, slot.Spend(ctx, 1))
}

// A copy that died renews nothing: its calls leave the count after their lease. Those of a live copy stay.
func TestRate_ConcurrentHealsAfterCrash(t *testing.T) {
	r := newRig(t)
	other := *r.m
	subjects := []Subject{{Kind: KindUser, ID: "usr_1", Concurrent: n(2)}}
	admit := func(m *Meter, call string) (*Ticket, error) {
		return m.Admit(ctx, subjects, call, 1, r.clk.Now().Add(OpenLease))
	}
	_, err := admit(r.m, "cal_dead")
	require.NoError(t, err)
	live, err := admit(&other, "cal_live")
	require.NoError(t, err)
	var limited *Limited
	_, err = admit(&other, "cal_c")
	require.ErrorAs(t, err, &limited)
	r.clk.set(r.clk.Now().Add(OpenLease / 2))
	require.NoError(t, live.Renew(ctx, OpenLease))
	r.clk.set(r.clk.Now().Add(OpenLease / 2))
	_, err = admit(r.m, "cal_c")
	require.NoError(t, err, "the dead copy's call is let go")
	_, err = admit(r.m, "cal_d")
	require.ErrorAs(t, err, &limited, "the live copy's call still counts")

	require.NoError(t, live.Finish(ctx, 0))
	require.NoError(t, live.Renew(ctx, OpenLease), "a finished call stays finished")
	_, err = admit(r.m, "cal_d")
	require.NoError(t, err)
}

// A mark is taken away only when no cell is at its mark, and by one of those who ask.
func TestClearUnder(t *testing.T) {
	r := newRig(t)
	cells := r.cells(100, 1000)[:1]
	cells[0].WarnPercent = 80
	require.True(t, r.m.Raise(ctx, "ceiling.warn", "installation:-", 0))
	require.False(t, r.m.Raise(ctx, "ceiling.warn", "installation:-", 0))
	_, err := r.must(80, cells).Settle(ctx, 80)
	require.NoError(t, err)
	clear := func(cells []Cell, level string) bool {
		ok, err := r.m.ClearUnder(ctx, "ceiling.warn", "installation:-", level, cells, nil)
		require.NoError(t, err)
		return ok
	}
	assert.False(t, clear(cells, LevelWarn))
	marks, err := r.m.Marks(ctx)
	require.NoError(t, err)
	assert.Equal(t, []Mark{{Kind: "ceiling.warn", ID: "installation:-"}}, marks)
	require.NoError(t, r.c.Del(ctx, r.m.ReadyKey()))
	assert.False(t, clear(nil, LevelWarn), "the cells are not ready")
	require.NoError(t, r.c.Set(ctx, r.m.ReadyKey(), "1", time.Hour))
	cells[0].Limit = 101 // raised
	assert.True(t, clear(cells, LevelWarn))
	assert.False(t, clear(cells, LevelWarn))
}
