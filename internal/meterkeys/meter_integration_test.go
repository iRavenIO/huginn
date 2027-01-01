//go:build integration

package meterkeys

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"
)

type fixed struct {
	mu sync.Mutex
	at time.Time
}

func (f *fixed) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.at
}

func (f *fixed) set(at time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.at = at
}

type rig struct {
	t   *testing.T
	c   cache.Client
	m   *Meter
	clk *fixed
}

var ctx = context.Background()

// newRig gives a test keys of its own, removed at its end.
func newRig(t *testing.T) *rig {
	c := testkit.Stack(t).Cache()
	clk := &fixed{at: time.Date(2026, 3, 11, 12, 0, 0, 0, time.UTC)}
	m, err := New(c, clk)
	require.NoError(t, err)
	m.prefix = "huginntest-" + ids.New("tst")
	r := &rig{t, c, m, clk}
	require.NoError(t, c.Set(ctx, m.ReadyKey(), "1", time.Hour))
	t.Cleanup(func() {
		r.lua(`for _, k in ipairs(redis.call('KEYS', ARGV[1])) do redis.call('DEL', k) end return 1`, m.ReadyKey(), m.prefix+":*")
	})
	return r
}

func (r *rig) lua(src, key string, args ...any) any {
	v, err := r.c.Run(ctx, cache.NewScript(src), []string{key}, args...)
	require.NoError(r.t, err)
	return v
}

func (r *rig) exists(key string) bool {
	return r.lua(`return redis.call('EXISTS', KEYS[1])`, key) == int64(1)
}
func (r *rig) pttl(key string) int64 {
	return r.lua(`return redis.call('PTTL', KEYS[1])`, key).(int64)
}

// dump is everything the test's keys hold, to show that nothing changed.
func (r *rig) dump() string {
	return fmt.Sprint(r.lua(`local ks = redis.call('KEYS', ARGV[1]) table.sort(ks) local out = {}
for _, k in ipairs(ks) do
  local t = redis.call('TYPE', k).ok
  local v
  if t == 'hash' then v = redis.call('HGETALL', k) elseif t == 'set' then v = redis.call('SMEMBERS', k)
  elseif t == 'zset' then v = redis.call('ZRANGE', k, 0, -1, 'WITHSCORES') else v = redis.call('GET', k) end
  out[#out + 1] = k .. ' ' .. cjson.encode(v)
end
return out`, r.m.ReadyKey(), r.m.prefix+":*"))
}

func (r *rig) cells(limits ...int64) []Cell {
	cat := Catalogue{Zone: time.UTC, Providers: map[string]*Budget{"prv_a": nil}}
	var groups []string
	for i, l := range limits {
		g := fmt.Sprintf("grp_%02d", i)
		groups = append(groups, g)
		cat.Ceilings = append(cat.Ceilings, Ceiling{"group", g, "day", l, 80, 0, time.Time{}})
	}
	cells, err := Cells(cat, Caller{User: "usr_1", Groups: groups}, "prv_a", r.clk.Now())
	require.NoError(r.t, err)
	return cells
}

func (r *rig) reserve(amount int64, cells []Cell) (*Hold, error) {
	return r.m.Reserve(ctx, Reservation{HoldID: ids.New("hld"), Gateway: "gwi_1", Call: ids.New("cal"), Amount: amount, Cells: cells})
}

func (r *rig) must(amount int64, cells []Cell) *Hold {
	h, err := r.reserve(amount, cells)
	require.NoError(r.t, err)
	return h
}

func (r *rig) state(cells []Cell) []Amounts {
	s, err := r.m.State(ctx, cells)
	require.NoError(r.t, err)
	return s
}

// clone is a second value for the same hold, as a caller that lost the first reply would be.
func clone(h *Hold) *Hold {
	return &Hold{m: h.m, id: h.id, gateway: h.gateway, cells: h.cells, keys: h.keys, amount: h.amount}
}

func TestReserve_RefusedChangesNothing(t *testing.T) {
	r := newRig(t)
	cells := r.cells(100, 100, 100, 10)
	r.must(5, cells)
	before := r.dump()
	_, err := r.reserve(6, cells)
	var refused *Refused
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, "grp_03", refused.Cell.ID)
	assert.Equal(t, before, r.dump())

	h := r.must(5, cells) // exactly the limit passes
	before = r.dump()
	require.ErrorAs(t, h.Adjust(ctx, 1), &refused)
	assert.Equal(t, "grp_03", refused.Cell.ID)
	assert.Equal(t, before, r.dump())
	assert.Equal(t, int64(5), h.Amount())
}

func TestReadyMissing_Refuses(t *testing.T) {
	r := newRig(t)
	cells := r.cells(100)
	h := r.must(5, cells)
	require.NoError(t, r.c.Del(ctx, r.m.ReadyKey()))
	before := r.dump()
	_, err := r.reserve(1, cells)
	assert.ErrorIs(t, err, ErrNotReady)
	_, err = r.reserve(1, nil)
	assert.ErrorIs(t, err, ErrNotReady)
	assert.ErrorIs(t, h.Adjust(ctx, 1), ErrNotReady)
	assert.Equal(t, before, r.dump())
	_, err = h.Settle(ctx, 3) // counting goes on
	require.NoError(t, err)
	assert.Equal(t, []Amounts{{3, 0}}, r.state(cells))
}

func TestReserve_Branches(t *testing.T) {
	r := newRig(t)
	cells := r.cells(100, 100)
	// No ceiling applies: there is a hold all the same.
	h := r.must(5, nil)
	assert.True(t, r.exists(r.m.holdKey(h.id)))
	_, err := h.Settle(ctx, 5)
	require.NoError(t, err)

	h = r.must(5, cells)
	before := r.dump()
	_, err = r.m.Reserve(ctx, Reservation{h.id, "gwi_1", "cal_1", 5, cells})
	assert.ErrorIs(t, err, ErrExists)
	for name, res := range map[string]Reservation{
		"negative":       {"hld_1", "gwi_1", "cal_1", -1, cells},
		"huge":           {"hld_1", "gwi_1", "cal_1", MaxAmount + 1, cells},
		"no hold id":     {"", "gwi_1", "cal_1", 1, cells},
		"no gateway":     {"hld_1", "", "cal_1", 1, cells},
		"no call":        {"hld_1", "gwi_1", "", 1, cells},
		"spaced id":      {"hld 1", "gwi_1", "cal_1", 1, cells},
		"the same twice": {"hld_1", "gwi_1", "cal_1", 1, []Cell{cells[0], cells[0]}},
	} {
		_, err := r.m.Reserve(ctx, res)
		assert.ErrorIs(t, err, ErrArgument, name)
	}
	assert.Equal(t, before, r.dump())
}

// The scripts themselves refuse what Go never sends, before they write anything.
func TestScripts_CheckBeforeTheyWrite(t *testing.T) {
	r := newRig(t)
	cells := r.cells(100, 100)
	h := r.must(5, cells)
	m := r.m
	reserve := []string{m.ReadyKey(), m.holdsKey(), m.gwKey("gwi_1"), m.holdKey("hld_2"), m.doneKey("hld_2"), h.keys[0], h.keys[1]}
	settle := []string{m.holdsKey(), m.gwKey("gwi_1"), m.holdKey(h.id), m.doneKey(h.id), h.keys[0], h.keys[1]}
	adjust := []string{m.ReadyKey(), m.holdKey(h.id), h.keys[0], h.keys[1]}
	before := r.dump()
	for _, bad := range []any{"-1", "1.5", "1e3", "", "9007199254740993", "x"} {
		for name, run := range map[string]func() (any, error){
			"amount": func() (any, error) {
				return r.c.Run(ctx, reserveScript, reserve, "hld_2", bad, 1, 1000, "gwi_1", "cal_1", take, 100, 1000, 100, 1000)
			},
			"last limit": func() (any, error) {
				return r.c.Run(ctx, reserveScript, reserve, "hld_2", 1, 1, 1000, "gwi_1", "cal_1", take, 100, 1000, bad, 1000)
			},
			"cost": func() (any, error) { return r.c.Run(ctx, settleScript, settle, h.id, bad, 1000, 1000, 1000) },
		} {
			_, err := run()
			assert.Error(t, err, "%s %q", name, bad)
		}
	}
	_, err := r.c.Run(ctx, reserveScript, reserve, "hld_2", 1, 1, 1000, "gwi_1", "cal_1", take, 100, 1000)
	assert.Error(t, err, "an argument is missing")
	// A mode that nobody knows is no way to write.
	_, err = r.c.Run(ctx, reserveScript, reserve, "hld_2", 1, 1, 1000, "gwi_1", "cal_1", "other", 100, 1000, 100, 1000)
	assert.Error(t, err)
	for _, delta := range []string{"1.5", "", "--1"} {
		_, err = r.c.Run(ctx, adjustScript, adjust, delta, 100, 1000, 100, 1000)
		assert.Error(t, err, delta)
	}
	assert.Equal(t, before, r.dump())

	// A key of the wrong type in the last place stops the script before the first write.
	require.NoError(t, r.c.Set(ctx, h.keys[1], "x", time.Minute))
	before = r.dump()
	_, err = r.reserve(1, cells)
	assert.Error(t, err)
	_, err = h.Settle(ctx, 1)
	assert.Error(t, err)
	assert.Error(t, h.Adjust(ctx, 1))
	assert.Equal(t, before, r.dump())

	require.NoError(t, r.c.Del(ctx, h.keys[1]))
	// So does the gateway's set, which a settle touches last.
	require.NoError(t, r.c.Del(ctx, m.gwKey("gwi_1")))
	require.NoError(t, r.c.Set(ctx, m.gwKey("gwi_1"), "x", time.Minute))
	before = r.dump()
	_, err = h.Settle(ctx, 1)
	assert.Error(t, err)
	_, err = r.m.ReleaseLost(ctx, h.id)
	assert.Error(t, err)
	_, err = r.reserve(1, cells)
	assert.Error(t, err)
	assert.Equal(t, before, r.dump())
	require.NoError(t, r.c.Del(ctx, m.gwKey("gwi_1")))

	// Other cells than the hold's are refused.
	other := clone(h)
	other.cells, other.keys = h.cells[:1], h.keys[:1]
	before = r.dump()
	_, err = other.Settle(ctx, 1)
	assert.ErrorIs(t, err, ErrAnswer)
	assert.ErrorIs(t, other.Adjust(ctx, 1), ErrAnswer)
	assert.Equal(t, before, r.dump())
}

type lying struct {
	cache.Client
	answer any
	err    error
}

func (l lying) Run(context.Context, *cache.Script, []string, ...any) (any, error) {
	return l.answer, l.err
}

func TestUnknownAnswerAndCacheError_Refuse(t *testing.T) {
	r := newRig(t)
	cells := r.cells(100)
	real := r.must(1, cells)
	for _, l := range []lying{{answer: nil}, {answer: int64(1)}, {answer: []any{}}, {answer: []any{"1"}},
		{answer: []any{int64(9)}}, {answer: []any{int64(0), int64(5)}}, {err: errors.New("down")}} {
		m := *r.m
		m.cache = l
		h, err := m.Reserve(ctx, Reservation{"hld_1", "gwi_1", "cal_1", 1, cells})
		assert.Error(t, err, "%v", l)
		assert.Nil(t, h)
		bad := clone(real)
		bad.m = &m
		assert.Error(t, bad.Adjust(ctx, 1))
		assert.Error(t, bad.Renew(ctx))
		_, err = bad.Settle(ctx, 1)
		assert.Error(t, err)
		assert.False(t, bad.closed, "a settle that failed may be tried again")
		ticket, err := m.Admit(ctx, []Subject{{Kind: KindUser, ID: "usr_1"}}, "cal_1", 1, r.clk.Now().Add(time.Minute))
		assert.Error(t, err)
		assert.Nil(t, ticket)
	}
}

func TestAdjust(t *testing.T) {
	r := newRig(t)
	cells := r.cells(100, 50)
	h := r.must(10, cells)
	require.NoError(t, h.Adjust(ctx, 30))
	assert.Equal(t, []Amounts{{0, 40}, {0, 40}}, r.state(cells))
	require.NoError(t, h.Adjust(ctx, -5))
	assert.Equal(t, []Amounts{{0, 35}, {0, 35}}, r.state(cells))
	other := r.must(7, cells)
	// More than the hold has: only the hold's own amount goes.
	require.NoError(t, h.Adjust(ctx, -1000))
	assert.Equal(t, []Amounts{{0, 7}, {0, 7}}, r.state(cells))
	assert.Equal(t, int64(0), h.Amount())
	_, err := h.Settle(ctx, 0)
	require.NoError(t, err)
	assert.ErrorIs(t, h.Adjust(ctx, 1), ErrSettled)
	assert.ErrorIs(t, clone(h).Adjust(ctx, 1), ErrHoldGone)
	assert.ErrorIs(t, clone(h).Renew(ctx), ErrHoldGone)
	assert.ErrorIs(t, other.Adjust(ctx, MaxAmount+1), ErrArgument)
}

func TestSettle_Once(t *testing.T) {
	r := newRig(t)
	cells := r.cells(100)
	h := r.must(10, cells)
	again := clone(h)
	_, err := h.Settle(ctx, -1)
	assert.ErrorIs(t, err, ErrArgument)
	released, err := h.Settle(ctx, 7)
	require.NoError(t, err)
	assert.False(t, released)
	// The second call of the same value does not reach the cache, even one that would say yes.
	h.m = &Meter{cache: lying{answer: []any{int64(1)}}, clock: r.clk, prefix: r.m.prefix}
	_, err = h.Settle(ctx, 7)
	assert.ErrorIs(t, err, ErrSettled)
	_, err = again.Settle(ctx, 7)
	assert.ErrorIs(t, err, ErrSettled)
	_, err = r.m.Reserve(ctx, Reservation{h.id, "gwi_1", "cal_1", 1, cells})
	assert.ErrorIs(t, err, ErrExists, "a settled id cannot be used again")
	assert.Equal(t, []Amounts{{7, 0}}, r.state(cells))
}

func TestSettle_AfterRelease_StillCounts(t *testing.T) {
	r := newRig(t)
	cells := r.cells(100)
	h, other := r.must(10, cells), r.must(20, cells)
	again := clone(h)
	done, err := r.m.ReleaseLost(ctx, h.id)
	require.NoError(t, err)
	assert.True(t, done)
	done, err = r.m.ReleaseLost(ctx, h.id)
	require.NoError(t, err)
	assert.False(t, done)
	assert.Equal(t, []Amounts{{0, 20}}, r.state(cells))
	released, err := h.Settle(ctx, 8)
	require.NoError(t, err)
	assert.True(t, released)
	_, err = again.Settle(ctx, 8)
	assert.ErrorIs(t, err, ErrSettled)
	assert.Equal(t, []Amounts{{8, 20}}, r.state(cells))
	require.NoError(t, other.Release(ctx))
	assert.Equal(t, []Amounts{{8, 0}}, r.state(cells))
}

func TestHoldLife(t *testing.T) {
	r := newRig(t)
	start := r.clk.Now()
	cells := r.cells(100)
	h := r.must(10, cells)
	// The hold itself never expires; only its entry says when it is due.
	assert.Equal(t, int64(-1), r.pttl(r.m.holdKey(h.id)))

	r.clk.set(start.Add(HoldLife - time.Millisecond))
	done, err := r.m.ReleaseExpired(ctx, h.id)
	require.NoError(t, err)
	assert.False(t, done)
	require.NoError(t, h.Renew(ctx))
	r.clk.set(start.Add(HoldLife + time.Minute))
	done, err = r.m.ReleaseExpired(ctx, h.id)
	require.NoError(t, err)
	assert.False(t, done, "renewed")
	assert.Equal(t, []Amounts{{0, 10}}, r.state(cells))

	// Long after: the hold is still there to be released.
	r.clk.set(start.Add(100 * time.Hour))
	done, err = r.m.ReleaseExpired(ctx, h.id)
	require.NoError(t, err)
	assert.True(t, done)
	assert.Equal(t, []Amounts{{0, 0}}, r.state(cells))
	assert.False(t, r.exists(r.m.holdsKey()))
	assert.False(t, r.exists(r.m.gwKey("gwi_1")))
	assert.ErrorIs(t, h.Renew(ctx), ErrHoldGone)
}

func TestCellLife_AndAWindowThatEnded(t *testing.T) {
	r := newRig(t)
	r.clk.set(time.Date(2026, 3, 11, 23, 59, 0, 0, time.UTC))
	old := r.cells(100)
	h := r.must(10, old)
	key := r.m.cellKey(old[0])
	assert.InDelta(t, (48*time.Hour + time.Minute).Milliseconds(), r.pttl(key), 60000)

	r.clk.set(time.Date(2026, 3, 12, 0, 5, 0, 0, time.UTC))
	next := r.cells(100)
	require.NotEqual(t, old[0].Stamp, next[0].Stamp)
	require.NoError(t, h.Adjust(ctx, 5))
	_, err := h.Settle(ctx, 12)
	require.NoError(t, err)
	assert.Equal(t, []Amounts{{12, 0}}, r.state(old))
	assert.Equal(t, []Amounts{{0, 0}}, r.state(next))

	// A cell that is gone is not left without an end by a late settle, and a release does not make it.
	h = r.must(10, old)
	lost := r.must(10, old)
	require.NoError(t, r.c.Del(ctx, key))
	r.clk.set(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC))
	_, err = r.m.ReleaseLost(ctx, lost.id)
	require.NoError(t, err)
	assert.False(t, r.exists(key))
	_, err = h.Settle(ctx, 4)
	require.NoError(t, err)
	ttl := r.pttl(key)
	assert.True(t, ttl > 0 && ttl <= lateLife.Milliseconds(), ttl)
}

func TestAmounts_Large(t *testing.T) {
	r := newRig(t)
	cells := r.cells(MaxAmount)
	h := r.must(1_000_000_000_000_000, cells)
	require.NoError(t, h.Adjust(ctx, 1))
	_, err := h.Settle(ctx, MaxAmount-1)
	require.NoError(t, err)
	assert.Equal(t, []Amounts{{MaxAmount - 1, 0}}, r.state(cells))
	_, err = r.reserve(2, cells)
	var refused *Refused
	require.ErrorAs(t, err, &refused)
	h = r.must(1, cells)
	_, err = h.Settle(ctx, MaxAmount)
	require.NoError(t, err)
	assert.Equal(t, []Amounts{{MaxAmount, 0}}, r.state(cells), "a full counter stays full")
}

func TestDue(t *testing.T) {
	r := newRig(t)
	cells := r.cells(101, 1000)
	due := func() (out []string) {
		w, err := r.m.Due(ctx, cells)
		require.NoError(t, err)
		for _, x := range w {
			out = append(out, x.Cell.ID+" "+x.Level)
		}
		return out
	}
	spend := func(n int64) {
		_, err := r.must(n, cells).Settle(ctx, n)
		require.NoError(t, err)
	}
	spend(80) // 80 percent of 101 is 80.8
	assert.Empty(t, due())
	spend(1)
	assert.Equal(t, []string{"grp_00 warn"}, due())
	assert.Empty(t, due())
	spend(20)
	assert.Equal(t, []string{"grp_00 reached"}, due())
	assert.Empty(t, due())
	assert.Positive(t, r.pttl(r.m.warnedKey(cells[0], LevelWarn)))
}

func n(v int64) *int64 { return &v }

func TestRate(t *testing.T) {
	r := newRig(t)
	now := r.clk.Now()
	end := now.Add(10 * time.Minute)
	subjects := []Subject{{Kind: KindInstallation, ID: "-"}, {Kind: KindUser, ID: "usr_1", RPM: n(3), TPM: n(100), Concurrent: n(2)}}
	admit := func(call string, tokens int64) (*Ticket, string) {
		tk, err := r.m.Admit(ctx, subjects, call, tokens, end)
		var l *Limited
		if errors.As(err, &l) {
			assert.Equal(t, KindUser, l.SubjectKind)
			if l.Limit == "concurrent" {
				assert.Equal(t, time.Second, l.RetryAfter)
			} else {
				assert.Equal(t, time.Minute, l.RetryAfter)
			}
			return nil, l.Limit
		}
		require.NoError(t, err)
		return tk, ""
	}
	a, _ := admit("cal_a", 10)
	admit("cal_b", 10)
	before := r.dump()
	_, which := admit("cal_c", 10)
	assert.Equal(t, "concurrent", which)
	_, which = admit("cal_c", 81)
	assert.Equal(t, "tpm", which)
	assert.Equal(t, before, r.dump())

	require.NoError(t, a.Finish(ctx, 50))
	require.NoError(t, a.Finish(ctx, 50))
	minute := r.m.rateKey(subjects[1], now.Unix()/60)
	assert.Equal(t, "70", r.lua(`return redis.call('HGET', KEYS[1], 't')`, minute))
	_, which = admit("cal_c", 31)
	assert.Equal(t, "tpm", which)
	c, _ := admit("cal_c", 30)
	require.NoError(t, c.Finish(ctx, 0))
	_, which = admit("cal_d", 0)
	assert.Equal(t, "rpm", which)

	// A call that never finished leaves the set after its latest end.
	r.clk.set(end)
	end = end.Add(10 * time.Minute)
	admit("cal_e", 0)
	_, which = admit("cal_f", 0)
	assert.Equal(t, "", which)

	for name, s := range map[string][]Subject{"none": nil, "bad id": {{Kind: KindUser, ID: "a b"}},
		"negative": {{Kind: KindUser, ID: "u", RPM: n(-1)}}, "group": {{Kind: KindGroup, ID: "g"}}} {
		_, err := r.m.Admit(ctx, s, "cal_x", 1, end)
		assert.ErrorIs(t, err, ErrArgument, name)
	}
}

func TestProperty_NoCellPassesItsLimit(t *testing.T) {
	const gateways, operations, step = 8, 2000, int64(20)
	r := newRig(t)
	seed := rand.Uint64()
	t.Logf("seed %d", seed)

	// Cell 0 is shared by all calls, the others by some; each provider has its own budget cell.
	all := r.cells(6000, 4000, 5000)
	budget := func(id string, limit int64) Cell {
		c := all[0]
		c.Kind, c.ID, c.Limit = KindProvider, id, limit
		return c
	}
	providers := []Cell{budget("prv_a", 2500), budget("prv_b", 3500)}
	every := append(append([]Cell{}, all...), providers...)

	var done, over, passed atomic.Int64
	want := make([]atomic.Int64, len(every))
	var reserved, refused, topUps, lost, doubled, moved atomic.Int64

	check := func() {
		s, err := r.m.State(ctx, every)
		if !assert.NoError(t, err) {
			return
		}
		// Only two things pass a limit: a cost above what was held (at most one step), and the cost of a call
		// whose hold the meter had released, whose room others may have taken meanwhile.
		room := passed.Load()
		for i, a := range s {
			assert.LessOrEqual(t, a.Settled+a.Held, every[i].Limit+room, "seed %d cell %s", seed, every[i].name())
			assert.GreaterOrEqual(t, a.Held, int64(0))
		}
	}

	type call struct {
		h     *Hold
		cells []Cell
		at    []int // places in every
		lost  bool
	}
	var wg sync.WaitGroup
	for g := range gateways {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rnd := rand.New(rand.NewPCG(seed, uint64(g)))
			var flight []*call
			begin := func() {
				c := &call{}
				for i := range all {
					if i == 0 || rnd.IntN(2) == 0 {
						c.at = append(c.at, i)
					}
				}
				c.at = append(c.at, len(all)+rnd.IntN(2))
				for _, i := range c.at {
					c.cells = append(c.cells, every[i])
				}
				h, err := r.reserve(rnd.Int64N(60), c.cells)
				var no *Refused
				if errors.As(err, &no) {
					refused.Add(1)
					return
				}
				if assert.NoError(t, err) {
					reserved.Add(1)
					c.h = h
					flight = append(flight, c)
				}
			}
			settle := func(j int) {
				c := flight[j]
				flight = append(flight[:j], flight[j+1:]...)
				cost := rnd.Int64N(c.h.Amount() + 1)
				if rnd.IntN(8) == 0 {
					cost = c.h.Amount() + 1 + rnd.Int64N(step)
					over.Add(1)
				}
				if c.lost {
					passed.Add(cost)
				} else {
					passed.Add(max(0, cost-c.h.Amount()))
				}
				again := clone(c.h)
				released, err := c.h.Settle(ctx, cost)
				if !assert.NoError(t, err) {
					return
				}
				assert.Equal(t, c.lost, released, "seed %d", seed)
				for _, i := range c.at {
					want[i].Add(cost)
				}
				if rnd.IntN(4) == 0 {
					doubled.Add(1)
					_, err = c.h.Settle(ctx, cost)
					assert.ErrorIs(t, err, ErrSettled, "seed %d", seed)
					_, err = again.Settle(ctx, cost)
					assert.ErrorIs(t, err, ErrSettled, "seed %d", seed)
				}
			}
			for done.Add(1) <= operations {
				j := 0
				if len(flight) > 0 {
					j = rnd.IntN(len(flight))
				}
				switch op := rnd.IntN(10); {
				case len(flight) == 0 || op < 4 && len(flight) < 6:
					begin()
				case op < 6:
					c := flight[j]
					delta := rnd.Int64N(2*step+1) - step/2
					err := c.h.Adjust(ctx, min(delta, step))
					var no *Refused
					switch {
					case c.lost:
						assert.ErrorIs(t, err, ErrHoldGone, "seed %d", seed)
					case errors.As(err, &no):
						refused.Add(1)
					default:
						assert.NoError(t, err)
						topUps.Add(1)
					}
				case op == 6:
					// The meter releases it in the middle of the call.
					c := flight[j]
					ok, err := r.m.ReleaseLost(ctx, c.h.id)
					assert.NoError(t, err)
					assert.Equal(t, !c.lost, ok)
					c.lost = true
					lost.Add(1)
				case op == 7 && !flight[j].lost:
					// Another provider: release, then reserve again.
					assert.NoError(t, flight[j].h.Release(ctx))
					flight = append(flight[:j], flight[j+1:]...)
					moved.Add(1)
					begin()
				default:
					settle(j)
				}
				check()
			}
			for len(flight) > 0 {
				settle(0)
				check()
			}
		}()
	}
	wg.Wait()

	for i, a := range r.state(every) {
		assert.Equal(t, int64(0), a.Held, "seed %d %s", seed, every[i].name())
		assert.Equal(t, want[i].Load(), a.Settled, "seed %d %s", seed, every[i].name())
	}
	assert.False(t, r.exists(r.m.holdsKey()), "seed %d", seed)
	t.Logf("reserved %d refused %d topped up %d lost %d doubled %d moved %d over %d", reserved.Load(), refused.Load(),
		topUps.Load(), lost.Load(), doubled.Load(), moved.Load(), over.Load())
	for name, v := range map[string]*atomic.Int64{"reserved": &reserved, "refused": &refused, "topped up": &topUps,
		"lost": &lost, "doubled": &doubled, "moved": &moved, "over": &over} {
		assert.Positive(t, v.Load(), "seed %d: %s never happened", seed, name)
	}
	assert.False(t, strings.HasPrefix(r.m.prefix, "huginn:"))
}

// A job holds for days: its run keeps the limit and what it holds for as long, and a day after it is settled.
// capped gives the cell of a run and whether it has a ceiling.
func capped(run RunState, err error) (Cell, bool, error) { return run.Cell, run.Cell.Limit > 0, err }

func TestRun_KeptWhileItHolds(t *testing.T) {
	r := newRig(t)
	run, made, err := capped(r.m.Run(ctx, "usr_1", "job", 100, false))
	require.NoError(t, err)
	require.True(t, made)
	key := r.m.cellKey(run)
	h := r.must(60, []Cell{run})

	const held = 30 * 24 * time.Hour
	require.NoError(t, h.KeepFor(ctx, held))
	assert.Greater(t, r.pttl(key), held.Milliseconds())
	// A call of the run does not shorten that.
	_, _, err = capped(r.m.Run(ctx, "usr_1", "job", 0, false))
	require.NoError(t, err)
	assert.Greater(t, r.pttl(key), held.Milliseconds())
	_, err = r.reserve(41, []Cell{run})
	var full *Refused
	assert.ErrorAs(t, err, &full)

	_, err = h.Settle(ctx, 70)
	require.NoError(t, err)
	cell, made, err := capped(r.m.Run(ctx, "usr_1", "job", 0, false))
	require.NoError(t, err)
	require.True(t, made)
	assert.Equal(t, int64(100), cell.Limit)
	assert.Equal(t, []Amounts{{Settled: 70}}, r.state([]Cell{cell}))
}

// A cell that is made anew by a settle has its limit again.
func TestRun_SettledAfterTheCellWasLost(t *testing.T) {
	r := newRig(t)
	run, _, err := capped(r.m.Run(ctx, "usr_1", "lost", 100, false))
	require.NoError(t, err)
	h := r.must(60, []Cell{run})
	r.lua(`return redis.call('DEL', KEYS[1])`, r.m.cellKey(run))
	_, err = h.Settle(ctx, 70)
	require.NoError(t, err)
	cell, made, err := capped(r.m.Run(ctx, "usr_1", "lost", 0, false))
	require.NoError(t, err)
	require.True(t, made)
	assert.Equal(t, int64(100), cell.Limit)
	assert.Equal(t, []Amounts{{Settled: 70}}, r.state([]Cell{cell}))
	assert.Greater(t, r.pttl(r.m.cellKey(run)), (RunLife - time.Hour).Milliseconds())
}
