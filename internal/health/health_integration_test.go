//go:build integration

package health

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"
)

// copies gives two copies of a gateway that share one cache, under a word of the test's own.
func copies(t *testing.T) (*Store, *Store, cache.Client) {
	t.Helper()
	c := testkit.Stack(t).Cache()
	prefix := "hltest-" + ids.New("tst")
	t.Cleanup(func() {
		_, err := c.Run(context.Background(), cache.NewScript("for _, k in ipairs(redis.call('KEYS', ARGV[1])) do redis.call('DEL', k) end return 0"),
			nil, prefix+":*")
		assert.NoError(t, err)
	})
	return New(c, prefix), New(c, prefix), c
}

func report(t *testing.T, s *Store, r Result) Change {
	t.Helper()
	change, err := s.Report(t.Context(), "rte_a", r)
	require.NoError(t, err)
	return change
}

func state(t *testing.T, s *Store) State {
	t.Helper()
	require.NoError(t, s.Refresh(t.Context(), []string{"rte_a"}))
	return s.State("rte_a")
}

// pass lets the time a breaker stays open go by: its end is moved into the past of the cache's clock, so
// no test waits.
func pass(t *testing.T, s *Store, c cache.Client) {
	t.Helper()
	_, err := c.Run(t.Context(), cache.NewScript("redis.call('HSET', KEYS[1], 'open_until', 0) return 0"), []string{s.routeKey("rte_a")})
	require.NoError(t, err)
}

func openSeconds(t *testing.T, s *Store, c cache.Client) any {
	t.Helper()
	v, err := c.Run(t.Context(), cache.NewScript("local v = redis.call('HMGET', KEYS[1], 'open_until', 'open_seconds') "+
		"local n = redis.call('TIME') return tostring(math.floor((tonumber(v[1]) - n[1]*1000 - math.floor(n[2]/1000) + 500)/1000))"),
		[]string{s.routeKey("rte_a")})
	require.NoError(t, err)
	return v
}

var (
	ok     = Result{OK: true, FirstByte: -1, Total: 100 * time.Millisecond}
	failed = Result{FirstByte: -1, Total: -1}
)

func TestBreaker_OpensAfter5(t *testing.T) {
	a, b, _ := copies(t)
	for range 4 {
		assert.Empty(t, report(t, a, failed))
	}
	report(t, b, ok) // a success ends the row
	for _, s := range []*Store{a, b, a, b} {
		assert.Empty(t, report(t, s, failed))
	}
	assert.False(t, state(t, a).Open)
	assert.Equal(t, Opened, report(t, b, failed), "the fifth in a row, counted over both copies")
	assert.True(t, state(t, a).Open)
	assert.False(t, state(t, a).Due(a.clock.Now()))
	assert.Empty(t, report(t, a, failed), "told once")
}

func TestBreaker_OpensOnHalfOf20(t *testing.T) {
	a, b, c := copies(t)
	// All of it in one minute of the cache, else it starts again.
	minute := func() any {
		v, err := c.Run(t.Context(), cache.NewScript("return math.floor(redis.call('TIME')[1]/60)"), nil)
		require.NoError(t, err)
		return v
	}
	for {
		route := "rte_" + ids.New("tst")
		send := func(s *Store, r Result) Change {
			change, err := s.Report(t.Context(), route, r)
			require.NoError(t, err)
			return change
		}
		begun := minute()
		// 9 of 18 failed, never two in a row.
		for range 9 {
			send(a, ok)
			send(b, failed)
		}
		nineteenth, twentieth := send(a, ok), send(b, failed)
		last := send(a, failed)
		if minute() != begun {
			continue
		}
		assert.Empty(t, nineteenth)
		assert.Empty(t, twentieth, "half is not more than half")
		assert.Equal(t, Opened, last, "11 of 21")
		return
	}
}

func TestBreaker_OneProbe_ClosesOrDoubles(t *testing.T) {
	a, b, c := copies(t)
	for range 5 {
		report(t, a, failed)
	}
	assert.Equal(t, "30", openSeconds(t, a, c))
	pass(t, a, c)
	assert.True(t, state(t, b).Due(b.clock.Now()))
	assert.True(t, a.Probe(t.Context(), "rte_a"))
	assert.False(t, b.Probe(t.Context(), "rte_a"), "one call is let through, whichever copy it is")

	// A failure of a call that was no probe changes nothing.
	assert.Empty(t, report(t, b, failed))
	assert.Equal(t, "0", func() string { pass(t, a, c); return "0" }())
	assert.Empty(t, report(t, a, Result{Probe: true, FirstByte: -1, Total: -1}))
	assert.Equal(t, "60", openSeconds(t, a, c), "twice as long")

	pass(t, a, c)
	assert.True(t, b.Probe(t.Context(), "rte_a"), "the failed probe gave its turn back")
	assert.Equal(t, Closed, report(t, b, Result{OK: true, Probe: true, FirstByte: -1, Total: -1}))
	assert.False(t, state(t, a).Open)
	for range 4 {
		report(t, a, failed)
	}
	assert.Equal(t, Opened, report(t, a, failed))
	assert.Equal(t, "30", openSeconds(t, a, c), "a route that closed begins again")
}

// Whoever only looks sees whether the turn is free, and it stays free.
func TestMayProbe_TakesNoTurn(t *testing.T) {
	a, b, c := copies(t)
	keys := func() any {
		v, err := c.Run(t.Context(), cache.NewScript("return #redis.call('KEYS', ARGV[1])"), nil, a.prefix+":*")
		require.NoError(t, err)
		return v
	}
	assert.True(t, a.MayProbe(t.Context(), "rte_a"))
	assert.True(t, a.MayProbe(t.Context(), "rte_a"))
	assert.Equal(t, int64(0), keys())
	assert.True(t, b.Probe(t.Context(), "rte_a"))
	assert.False(t, a.MayProbe(t.Context(), "rte_a"))
	assert.Equal(t, int64(1), keys())
}

func TestBreaker_MaxTenMinutes(t *testing.T) {
	a, _, c := copies(t)
	for range 5 {
		report(t, a, failed)
	}
	for _, want := range []string{"60", "120", "240", "480", "600", "600"} {
		pass(t, a, c)
		report(t, a, Result{Probe: true, FirstByte: -1, Total: -1})
		assert.Equal(t, want, openSeconds(t, a, c))
	}
}

func TestHealth_AveragesSharesAndAuth(t *testing.T) {
	a, b, _ := copies(t)
	assert.Equal(t, State{}, state(t, a), "a route never tried is healthy")
	report(t, a, Result{OK: true, FirstByte: 100 * time.Millisecond, Total: 1000 * time.Millisecond})
	report(t, b, Result{OK: true, FirstByte: 200 * time.Millisecond, Total: 2000 * time.Millisecond})
	got := state(t, a)
	assert.Equal(t, int64(120), got.FirstByteMs)
	assert.Equal(t, int64(1200), got.TotalMs)
	assert.Equal(t, int64(2), got.Calls)
	report(t, a, Result{Auth: true, FirstByte: -1, Total: -1})
	assert.Equal(t, int64(1), state(t, a).Failed)
	assert.Equal(t, AuthOK, report(t, b, ok))
}

func TestHealth_SharedCountersAndAlertFlags(t *testing.T) {
	a, b, _ := copies(t)
	require.NoError(t, a.Add(t.Context(), "mdl_a", 1, "rte_a", 7))
	require.NoError(t, b.Add(t.Context(), "mdl_a", 1, "rte_a", -2))
	served, err := b.Served(t.Context(), "mdl_a", 1)
	require.NoError(t, err)
	assert.Equal(t, map[string]int64{"rte_a": 5}, served)
	served, err = b.Served(t.Context(), "mdl_a", 2)
	require.NoError(t, err)
	assert.Empty(t, served, "another epoch")

	assert.True(t, a.Raise(t.Context(), "model", "mdl_a", 3))
	assert.False(t, b.Raise(t.Context(), "model", "mdl_a", 4))
	marks, err := b.Marks(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []Mark{{Kind: "model", ID: "mdl_a", Version: 3}}, marks)
	up, err := b.Marked(t.Context(), "model", "mdl_a")
	require.NoError(t, err)
	assert.True(t, up)
	assert.True(t, b.Clear(t.Context(), "model", "mdl_a"))
	assert.False(t, a.Clear(t.Context(), "model", "mdl_a"))

	for range 5 {
		report(t, a, failed)
	}
	require.NoError(t, b.Forget(t.Context(), "rte_a"))
	assert.False(t, state(t, a).Open, "a route that was switched off begins again")
}
