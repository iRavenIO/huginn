//go:build integration

package meterkeys

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/ids"
)

// whole is everything the test's keys hold and the moment each one ends, so that a changed life shows too.
func (r *rig) whole() string {
	return fmt.Sprint(r.dump(), r.lua(`local ks = redis.call('KEYS', ARGV[1]) table.sort(ks) local out = {}
for _, k in ipairs(ks) do out[#out + 1] = k .. ' ' .. redis.call('PEXPIRETIME', k) end return out`, r.m.ReadyKey(), r.m.prefix+":*"))
}

// same holds that a look gave the refusal that the act then gives.
func same(t *testing.T, look, act error) {
	t.Helper()
	if act == nil {
		assert.NoError(t, look)
		return
	}
	require.Error(t, look)
	assert.Equal(t, act.Error(), look.Error())
	var a, b *Limited
	if errors.As(act, &a) && assert.ErrorAs(t, look, &b) {
		assert.Equal(t, *a, *b)
	}
	var c, d *Refused
	if errors.As(act, &c) && assert.ErrorAs(t, look, &d) {
		assert.Equal(t, *c, *d)
	}
}

// Over generated limits and calls, a look says what the call that follows it is told, and leaves every key and
// every life as it was, whether it lets the call in or not.
func TestMayAdmit_WritesNothing(t *testing.T) {
	r := newRig(t)
	rnd := rand.New(rand.NewPCG(12, 1))
	some := func(most int64) *int64 {
		if rnd.IntN(3) == 0 {
			return nil
		}
		return n(rnd.Int64N(most))
	}
	in, out := 0, 0
	for i := range 150 {
		if i%10 == 0 {
			r.clk.set(r.clk.Now().Add(time.Duration(rnd.IntN(90)) * time.Second))
		}
		subjects := []Subject{{Kind: KindInstallation, ID: "-", RPM: some(40), TPM: some(4000), Concurrent: some(40)},
			{Kind: KindUser, ID: fmt.Sprintf("usr_%d", rnd.IntN(3)), RPM: some(12), TPM: some(900), Concurrent: some(12)}}
		call, tokens, end := ids.New("cal"), rnd.Int64N(200), r.clk.Now().Add(time.Minute)
		before := r.whole()
		look := r.m.MayAdmit(ctx, subjects, call, tokens, end)
		require.Equal(t, before, r.whole())
		_, act := r.m.Admit(ctx, subjects, call, tokens, end)
		same(t, look, act)
		if act == nil {
			in++
		} else {
			out++
			require.Equal(t, before, r.whole(), "a refusal")
		}
	}
	assert.Greater(t, in, 20)
	assert.Greater(t, out, 20)
}

func TestMayReserve_WritesNothing(t *testing.T) {
	r := newRig(t)
	rnd := rand.New(rand.NewPCG(12, 2))
	in, out := 0, 0
	for range 150 {
		cells := r.cells(rnd.Int64N(4000), rnd.Int64N(4000))
		res := Reservation{HoldID: ids.New("hld"), Gateway: "gwi_1", Call: ids.New("cal"), Amount: rnd.Int64N(300), Cells: cells}
		before := r.whole()
		look := r.m.MayReserve(ctx, res)
		require.Equal(t, before, r.whole())
		h, act := r.m.Reserve(ctx, res)
		same(t, look, act)
		if act != nil {
			out++
			continue
		}
		in++
		if rnd.IntN(3) == 0 {
			require.NoError(t, h.Release(ctx))
		}
	}
	assert.Greater(t, in, 20)
	assert.Greater(t, out, 20)

	// Without right counters nothing is held, and a look says so.
	r.lua(`return redis.call('DEL', KEYS[1])`, r.m.ReadyKey())
	res := Reservation{HoldID: ids.New("hld"), Gateway: "gwi_1", Call: ids.New("cal"), Amount: 1}
	before := r.whole()
	assert.ErrorIs(t, r.m.MayReserve(ctx, res), ErrNotReady)
	assert.Equal(t, before, r.whole())
}

// A script that fails in the middle, on a key of a wrong kind or a mode that nobody knows, wrote nothing before.
func TestLook_FailsWithoutWriting(t *testing.T) {
	r := newRig(t)
	cells := r.cells(1000, 1000)
	r.lua(`return redis.call('SET', KEYS[1], 'x')`, r.m.cellKey(cells[1]))
	s := []Subject{{Kind: KindInstallation, ID: "-"}, {Kind: KindUser, ID: "usr_1"}}
	r.lua(`return redis.call('SET', KEYS[1], 'x')`, r.m.openKey(s[1]))
	before := r.whole()
	res := Reservation{HoldID: "hld_1", Gateway: "gwi_1", Call: "cal_1", Amount: 1, Cells: cells}
	assert.Error(t, r.m.MayReserve(ctx, res))
	assert.Error(t, r.m.MayAdmit(ctx, s, "cal_1", 1, r.clk.Now().Add(time.Minute)))
	// The same with good keys passes, and only the mode is wrong.
	good, end := s[:1], r.clk.Now().Add(time.Minute)
	assert.NoError(t, r.m.MayAdmit(ctx, good, "cal_1", 1, end))
	assert.Error(t, r.m.admit(ctx, good, "cal_1", 1, end, "other"))
	res.Cells = nil
	assert.NoError(t, r.m.MayReserve(ctx, res))
	_, _, err := r.m.reserve(ctx, res, "other")
	assert.Error(t, err)
	assert.Equal(t, before, r.whole())
}
