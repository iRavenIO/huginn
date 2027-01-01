package meterkeys

import (
	"context"
	_ "embed"
	"fmt"
	"strings"
	"time"
)

// What only the meter service and the heartbeat of a gateway need.

const (
	// HeartbeatEvery is how often a gateway copy says that it lives; LostAfter is the silence after which its
	// holds are released.
	HeartbeatEvery = 10 * time.Second
	LostAfter      = 30 * time.Second
)

var (
	//go:embed expired.lua
	expiredLua string
	//go:embed beat.lua
	beatLua string
	//go:embed dead.lua
	deadLua string
	//go:embed unlock.lua
	unlockLua string
	//go:embed correct.lua
	correctLua string

	expiredScript = script(expiredLua)
	beatScript    = script(beatLua)
	deadScript    = script(deadLua)
	unlockScript  = script(unlockLua)
	correctScript = script(correctLua)
)

// NewWithPrefix is New for keys under another first word, so that a test does not share `ready` with others.
func NewWithPrefix(m *Meter, prefix string) (*Meter, error) {
	if m == nil || !validID(prefix) {
		return nil, fmt.Errorf("%w: prefix", ErrArgument)
	}
	return &Meter{cache: m.cache, clock: m.clock, prefix: prefix}, nil
}

func (m *Meter) gwsKey() string { return m.key("gws") }

// Heartbeat records that the gateway copy lives. A gateway calls it every HeartbeatEvery, from its start.
func (m *Meter) Heartbeat(ctx context.Context, gwi string) error {
	if !validID(gwi) {
		return fmt.Errorf("%w: gateway", ErrArgument)
	}
	_, err := m.cache.Run(ctx, beatScript, []string{m.gwsKey()}, gwi, m.clock.Now().UnixMilli())
	return err
}

func (m *Meter) strings(ctx context.Context, key string, by time.Time) ([]string, error) {
	list, err := m.run(ctx, expiredScript, []string{key}, by.UnixMilli())
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(list))
	for _, v := range list {
		s, ok := v.(string)
		if !ok {
			return nil, ErrAnswer
		}
		out = append(out, s)
	}
	return out, nil
}

// Expired lists holds whose expiry has passed, at most 1,000.
func (m *Meter) Expired(ctx context.Context) ([]string, error) {
	return m.strings(ctx, m.holdsKey(), m.clock.Now())
}

// Lost lists gateway copies whose last heartbeat is older than LostAfter.
func (m *Meter) Lost(ctx context.Context) ([]string, error) {
	return m.strings(ctx, m.gwsKey(), m.clock.Now().Add(-LostAfter))
}

// ReleaseOfLost releases the holds of a copy that is still silent and then forgets the copy. A copy that was
// heard again, and a hold that was renewed within LostAfter, keep what they hold.
func (m *Meter) ReleaseOfLost(ctx context.Context, gwi string) (int, error) {
	if !validID(gwi) {
		return 0, fmt.Errorf("%w: gateway", ErrArgument)
	}
	holds, err := m.cache.SMembers(ctx, m.gwKey(gwi))
	if err != nil {
		return 0, err
	}
	cutoff := m.clock.Now().Add(-LostAfter).UnixMilli()
	released := 0
	for _, id := range holds {
		if !validID(id) {
			continue
		}
		list, err := m.held(ctx, id)
		if err != nil {
			return released, err
		}
		cells := ""
		if len(list) == 2 {
			cells, _ = list[1].(string)
		}
		keys := append([]string{m.gwsKey(), m.holdsKey(), m.gwKey(gwi), m.holdKey(id)}, strings.Fields(cells)...)
		list, err = m.run(ctx, deadScript, keys, id, gwi, cutoff, cutoff+HoldLife.Milliseconds())
		if err != nil {
			return released, err
		}
		first, _, err := code(list)
		if err != nil {
			return released, err
		}
		if first == 1 {
			released++
		}
	}
	// With no hold left the copy is forgotten.
	_, err = m.run(ctx, deadScript, []string{m.gwsKey(), m.holdsKey(), m.gwKey(gwi)}, "", gwi, cutoff, 0)
	return released, err
}

// Lock takes a lock with an owner. release gives it back only while the owner still has it.
func (m *Meter) Lock(ctx context.Context, name, owner string, life time.Duration) (release func(), ok bool, err error) {
	key := m.prefix + ":lock:" + name
	ok, err = m.cache.SetNX(ctx, key, owner, life)
	if err != nil || !ok {
		return nil, false, err
	}
	return func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_, _ = m.cache.Run(ctx, unlockScript, []string{key}, owner)
	}, true, nil
}

// Ready tells whether `ready` is set.
func (m *Meter) Ready(ctx context.Context) (bool, error) {
	_, ok, err := m.cache.Get(ctx, m.ReadyKey())
	return ok, err
}

// Mark writes a mark that is gone when the cache is emptied, so that Correct can tell.
func (m *Meter) Mark(ctx context.Context, token string) error {
	return m.cache.Set(ctx, m.key("mark"), token, time.Hour)
}

// Correction is what one cell must hold. Sum is what was used; Before is what the cell's settled was before the
// sum was taken, so that what was settled meanwhile is added and never lost.
type Correction struct {
	Cell        Cell
	Sum, Before int64
}

// ownLimit is the limit that is written into the cell. Only a run's is: every other one is in the catalogue.
func (c Correction) ownLimit() int64 {
	if c.Cell.Kind != KindRun {
		return 0
	}
	return c.Cell.Limit
}

// Corrected is a cell whose settled amount was changed.
type Corrected struct {
	Cell    Cell
	Was, Is int64
}

// Correct writes all cells at once, or none when the mark of token is gone. With rebuild it also sets the held
// amounts from the holds that exist, never lowers a settled amount, and sets `ready`.
func (m *Meter) Correct(ctx context.Context, token string, rebuild bool, list []Correction) ([]Corrected, bool, error) {
	cells := make([]Cell, len(list))
	for i := range list {
		cells[i] = list[i].Cell
	}
	keys, err := m.checkCells(cells)
	if err != nil {
		return nil, false, err
	}
	flag := 0
	if rebuild {
		flag = 1
	}
	all := append([]string{m.key("mark"), m.ReadyKey(), m.holdsKey()}, keys...)
	args := []any{token, flag}
	for _, c := range list {
		args = append(args, min(max(c.Sum, 0), MaxAmount), min(max(c.Before, 0), MaxAmount), m.life(c.Cell), c.ownLimit())
	}
	out, err := m.run(ctx, correctScript, all, args...)
	if err != nil {
		return nil, false, err
	}
	first, _, err := code(out)
	if err != nil || first != 1 || (len(out)-1)%3 != 0 {
		return nil, false, err
	}
	var changed []Corrected
	for i := 1; i < len(out); i += 3 {
		n, ok1 := out[i].(int64)
		was, ok2 := out[i+1].(int64)
		is, ok3 := out[i+2].(int64)
		if !ok1 || !ok2 || !ok3 || n < 1 || n > int64(len(cells)) {
			return nil, false, ErrAnswer
		}
		changed = append(changed, Corrected{cells[n-1], was, is})
	}
	return changed, true, nil
}

// Name is the cell's name, as it stands in its key.
func (c Cell) Name() string { return c.name() }

// Compared is the mark of the ceilings that the last comparison for a change was made with.
func (m *Meter) Compared(ctx context.Context) (string, error) {
	v, _, err := m.cache.Get(ctx, m.key("compared"))
	return v, err
}

// SetCompared keeps that mark.
func (m *Meter) SetCompared(ctx context.Context, mark string) error {
	return m.cache.Set(ctx, m.key("compared"), mark, 24*time.Hour)
}
