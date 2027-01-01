package meterkeys

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
)

const (
	// HoldLife is how long a hold lasts without a renewal; RenewEvery is how often a long call renews it.
	HoldLife   = 10 * time.Minute
	RenewEvery = 2 * time.Minute
	// doneLife is how long a settled hold is remembered, so that it cannot be counted twice.
	doneLife = 48 * time.Hour
	// lateLife is the life of a cell that a settle makes after the cell's own life has ended.
	lateLife = time.Minute
)

var (
	//go:embed lib.lua
	lib string
	//go:embed reserve.lua
	reserveLua string
	//go:embed adjust.lua
	adjustLua string
	//go:embed settle.lua
	settleLua string
	//go:embed release.lua
	releaseLua string
	//go:embed renew.lua
	renewLua string
	//go:embed hold.lua
	holdLua string
	//go:embed state.lua
	stateLua string
	//go:embed warn.lua
	warnLua string
	//go:embed rate.lua
	rateLua string
	//go:embed finish.lua
	finishLua string
)

func script(body string) *cache.Script { return cache.NewScript(lib + body) }

var (
	reserveScript = script(reserveLua)
	adjustScript  = script(adjustLua)
	settleScript  = script(settleLua)
	releaseScript = script(releaseLua)
	renewScript   = script(renewLua)
	holdScript    = script(holdLua)
	stateScript   = script(stateLua)
	warnScript    = script(warnLua)
	rateScript    = script(rateLua)
	finishScript  = script(finishLua)
)

// The refusals of this package.
var (
	ErrNotReady = errors.New("meterkeys: the counters are not ready")
	ErrHoldGone = errors.New("meterkeys: the hold is gone")
	ErrSettled  = errors.New("meterkeys: the hold is already settled")
	ErrExists   = errors.New("meterkeys: the hold id is already used")
	ErrAnswer   = errors.New("meterkeys: a script gave an answer that is not known")
)

// Refused says which ceiling stops a reservation or a top-up.
type Refused struct {
	Cell Cell
	// Used is what is counted in each cell of the hold, in their order.
	Used []int64
}

func (r *Refused) Error() string { return "meterkeys: ceiling reached: " + r.Cell.name() }

// Meter runs the scripts.
type Meter struct {
	cache  cache.Client
	clock  clock.Clock
	prefix string
	// ProviderTime is a seam for tests of the providers' minutes; nil, as in the program, is the cache's time.
	ProviderTime func() time.Time
}

// New returns the meter's keys in this cache. Time is taken from this clock only.
func New(c cache.Client, clk clock.Clock) (*Meter, error) {
	if c == nil || clk == nil {
		return nil, fmt.Errorf("%w: cache or clock", ErrArgument)
	}
	return &Meter{cache: c, clock: clk, prefix: "huginn"}, nil
}

func (m *Meter) key(parts ...string) string { return m.prefix + ":{m}:" + strings.Join(parts, ":") }

// ReadyKey is set by the meter service when the cells are right.
func (m *Meter) ReadyKey() string         { return m.key("ready") }
func (m *Meter) holdsKey() string         { return m.key("holds") }
func (m *Meter) holdKey(id string) string { return m.key("hld", id) }
func (m *Meter) doneKey(id string) string { return m.key("done", id) }
func (m *Meter) gwKey(gwi string) string  { return m.key("gw", gwi) }
func (m *Meter) cellKey(c Cell) string    { return m.key("cell", c.name()) }
func (m *Meter) openKey(s Subject) string { return m.key("open", s.Kind, s.ID) }
func (m *Meter) warnedKey(c Cell, level string) string {
	return m.key("warned", c.name(), level)
}
func (m *Meter) rateKey(s Subject, minute int64) string {
	return m.key("rate", s.Kind, s.ID, strconv.FormatInt(minute, 10))
}

// run runs a script whose answer is a list.
func (m *Meter) run(ctx context.Context, s *cache.Script, keys []string, args ...any) ([]any, error) {
	v, err := m.cache.Run(ctx, s, keys, args...)
	if err != nil {
		return nil, err
	}
	list, ok := v.([]any)
	if !ok {
		return nil, ErrAnswer
	}
	return list, nil
}

// code reads the first number of an answer. It also reads the second, if there is one.
func code(list []any) (first, second int64, err error) {
	if len(list) == 0 {
		return 0, 0, ErrAnswer
	}
	first, ok := list[0].(int64)
	if !ok {
		return 0, 0, ErrAnswer
	}
	if len(list) > 1 {
		if second, ok = list[1].(int64); !ok {
			return 0, 0, ErrAnswer
		}
	}
	return first, second, nil
}

// counted reads the numbers of an answer from the given place.
func counted(list []any, from int) []int64 {
	var out []int64
	for _, v := range list[min(from, len(list)):] {
		n, _ := v.(int64)
		out = append(out, n)
	}
	return out
}

// life is what is left of a cell's life.
func (m *Meter) life(c Cell) int64 {
	left := c.ResetsAt.Add(keep).Sub(m.clock.Now())
	return max(left, lateLife).Milliseconds()
}

func (m *Meter) checkCells(cells []Cell) ([]string, error) {
	keys := make([]string, len(cells))
	seen := map[string]bool{}
	for i, c := range cells {
		ok := (validID(c.ID) || c.Kind == KindInstallation && c.ID == installationID) && validID(c.Kind) &&
			validID(c.Window) && validID(c.Stamp) && validAmount(c.Limit) && !c.ResetsAt.IsZero()
		if !ok || seen[c.name()] {
			return nil, fmt.Errorf("%w: a cell", ErrArgument)
		}
		seen[c.name()] = true
		keys[i] = m.cellKey(c)
	}
	return keys, nil
}

// Reservation is what a call asks to hold. Every field is needed; Cells may be empty when no ceiling applies.
type Reservation struct {
	HoldID, Gateway, Call string
	Amount                int64
	Cells                 []Cell
}

// Hold is a reservation that was made. It is the only way to top up, renew and settle it, and it settles once.
// A call that began before the end of a window keeps the cells it was reserved in.
type Hold struct {
	m           *Meter
	id, gateway string
	cells       []Cell
	keys        []string
	mu          sync.Mutex
	amount      int64
	used        []int64
	closed      bool
}

// Resume is a hold that was made earlier, by this copy or another, from what was kept of it. It settles once
// all the same: the cache remembers a settled hold.
func (m *Meter) Resume(id, gateway string, cells []Cell, amount int64) (*Hold, error) {
	keys, err := m.checkCells(cells)
	if err != nil {
		return nil, err
	}
	if !validID(id) || !validID(gateway) || !validAmount(amount) {
		return nil, fmt.Errorf("%w: id or amount", ErrArgument)
	}
	return &Hold{m: m, id: id, gateway: gateway, amount: amount, keys: keys, cells: slices.Clone(cells)}, nil
}

// ID is the hold's id.
func (h *Hold) ID() string { return h.id }

// Amount is what the hold held after its last change by this value.
func (h *Hold) Amount() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.amount
}

// Used is what was counted in each of Cells when this value last changed the hold, the hold included.
func (h *Hold) Used() []int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.used)
}

// Cells are the counters the hold is in.
func (h *Hold) Cells() []Cell { return slices.Clone(h.cells) }

// Reserve holds the amount in every cell, or in none. Without a Hold the call must not run.
func (m *Meter) Reserve(ctx context.Context, r Reservation) (*Hold, error) {
	keys, used, err := m.reserve(ctx, r, take)
	if err != nil {
		return nil, err
	}
	return &Hold{m: m, id: r.HoldID, gateway: r.Gateway, amount: r.Amount, keys: keys, used: used, cells: append([]Cell(nil), r.Cells...)}, nil
}

// The modes of the scripts of a reservation and of the limits: one decides as the other and ends before it writes.
const take, look = "take", "look"

func (m *Meter) reserve(ctx context.Context, r Reservation, mode string) ([]string, []int64, error) {
	keys, err := m.checkCells(r.Cells)
	if err != nil {
		return nil, nil, err
	}
	if !validID(r.HoldID) || !validID(r.Gateway) || !validID(r.Call) || !validAmount(r.Amount) {
		return nil, nil, fmt.Errorf("%w: id or amount", ErrArgument)
	}
	all := append([]string{m.ReadyKey(), m.holdsKey(), m.gwKey(r.Gateway), m.holdKey(r.HoldID), m.doneKey(r.HoldID)}, keys...)
	args := []any{r.HoldID, r.Amount, m.clock.Now().UnixMilli(), HoldLife.Milliseconds(), r.Gateway, r.Call, mode}
	for _, c := range r.Cells {
		args = append(args, c.limitAt(m.clock.Now()), m.life(c))
	}
	list, err := m.run(ctx, reserveScript, all, args...)
	if err != nil {
		return nil, nil, err
	}
	first, second, err := code(list)
	switch {
	case err != nil:
		return nil, nil, err
	case first == 1:
		return keys, counted(list, 1), nil
	case first == 0 && second >= 1 && second <= int64(len(r.Cells)):
		return nil, nil, &Refused{r.Cells[second-1], counted(list, 2)}
	case first == -1:
		return nil, nil, ErrNotReady
	case first == -4:
		return nil, nil, ErrExists
	}
	return nil, nil, ErrAnswer
}

// MayReserve tells whether Reserve would hold the amount now, with the same refusals, and holds nothing.
func (m *Meter) MayReserve(ctx context.Context, r Reservation) error {
	_, _, err := m.reserve(ctx, r, look)
	return err
}

// Adjust changes the held amount: a top-up, or another price. A refusal changes nothing. The amount never
// goes below 0.
func (h *Hold) Adjust(ctx context.Context, delta int64) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return ErrSettled
	}
	if delta > MaxAmount || delta < -MaxAmount {
		return fmt.Errorf("%w: delta", ErrArgument)
	}
	args := []any{delta}
	for _, c := range h.cells {
		args = append(args, c.limitAt(h.m.clock.Now()), h.m.life(c))
	}
	list, err := h.m.run(ctx, adjustScript, append([]string{h.m.ReadyKey(), h.m.holdKey(h.id)}, h.keys...), args...)
	if err != nil {
		return err
	}
	first, second, err := code(list)
	switch {
	case err != nil:
		return err
	case first == 1:
		h.amount, h.used = max(0, h.amount+delta), counted(list, 1)
		return nil
	case first == 0 && second >= 1 && second <= int64(len(h.cells)):
		return &Refused{h.cells[second-1].heldAt(h.m.clock.Now()), counted(list, 2)}
	case first == -1:
		return ErrNotReady
	case first == -2:
		return ErrHoldGone
	}
	return ErrAnswer
}

// Settle counts the real cost and ends the hold. released is true when the meter had released the hold
// before; the cost is counted all the same. A second Settle is ErrSettled and counts nothing. After any other
// error Settle may be called again: the cache remembers a settled hold.
func (h *Hold) Settle(ctx context.Context, cost int64) (released bool, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return false, ErrSettled
	}
	if !validAmount(cost) {
		return false, fmt.Errorf("%w: cost", ErrArgument)
	}
	args := []any{h.id, cost, doneLife.Milliseconds()}
	for _, c := range h.cells {
		args = append(args, h.m.life(c))
	}
	keys := append([]string{h.m.holdsKey(), h.m.gwKey(h.gateway), h.m.holdKey(h.id), h.m.doneKey(h.id)}, h.keys...)
	list, err := h.m.run(ctx, settleScript, keys, args...)
	if err != nil {
		return false, err
	}
	first, _, err := code(list)
	switch {
	case err != nil:
		return false, err
	case first == 1, first == 2:
		h.closed = true
		// The cost is counted whatever comes of this: a run that is not kept now keeps the life it had.
		_ = h.keepRuns(ctx, RunLife)
		return first == 2, nil
	case first == 3:
		h.closed = true
		return false, ErrSettled
	}
	return false, ErrAnswer
}

// Release ends the hold at no cost: nothing was used.
func (h *Hold) Release(ctx context.Context) error {
	_, err := h.Settle(ctx, 0)
	return err
}

// Renew moves the hold's expiry. ErrHoldGone means the call is running without a hold.
func (h *Hold) Renew(ctx context.Context) error { return h.KeepFor(ctx, HoldLife) }

// KeepFor moves the hold's expiry that far from now, for work that goes on while nobody may be there to renew
// it.
func (h *Hold) KeepFor(ctx context.Context, life time.Duration) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return ErrSettled
	}
	list, err := h.m.run(ctx, renewScript, []string{h.m.holdsKey(), h.m.holdKey(h.id)},
		h.id, h.m.clock.Now().UnixMilli(), life.Milliseconds())
	if err != nil {
		return err
	}
	first, _, err := code(list)
	switch {
	case err != nil:
		return err
	case first == 1:
		return h.keepRuns(ctx, life+RunLife)
	case first == 2:
		return ErrHoldGone
	}
	return ErrAnswer
}

// Restore holds the amount again for work that runs although its hold was lost with the cache. No limit
// refuses it: what runs cannot be stopped by counting it. A hold that is there, or was settled, stays as it is.
func (h *Hold) Restore(ctx context.Context, call string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return ErrSettled
	}
	if !validID(call) {
		return fmt.Errorf("%w: call", ErrArgument)
	}
	m := h.m
	all := append([]string{m.ReadyKey(), m.holdsKey(), m.gwKey(h.gateway), m.holdKey(h.id), m.doneKey(h.id)}, h.keys...)
	args := []any{h.id, h.amount, m.clock.Now().UnixMilli(), HoldLife.Milliseconds(), h.gateway, call, take}
	for _, c := range h.cells {
		args = append(args, int64(MaxAmount), m.life(c))
	}
	list, err := m.run(ctx, reserveScript, all, args...)
	if err != nil {
		return err
	}
	first, _, err := code(list)
	switch {
	case err != nil:
		return err
	case first == 1, first == -4:
		return h.keepRuns(ctx, RunLife)
	case first == -1:
		return ErrNotReady
	}
	return ErrAnswer
}

// ReleaseLost is the meter's release of the hold of a gateway copy that died. It counts nothing.
// It answers false when there was no such hold.
func (m *Meter) ReleaseLost(ctx context.Context, holdID string) (bool, error) {
	return m.release(ctx, holdID, -1)
}

// ReleaseExpired releases the hold only if its expiry has passed, so that a hold renewed meanwhile stays.
func (m *Meter) ReleaseExpired(ctx context.Context, holdID string) (bool, error) {
	return m.release(ctx, holdID, m.clock.Now().UnixMilli())
}

// held reads the gateway copy and the cells of a hold, the cells as this package names them.
func (m *Meter) held(ctx context.Context, id string) ([]any, error) {
	key := m.holdKey(id)
	return m.run(ctx, holdScript, []string{key}, key)
}

func (m *Meter) release(ctx context.Context, holdID string, by int64) (bool, error) {
	if !validID(holdID) {
		return false, fmt.Errorf("%w: hold id", ErrArgument)
	}
	list, err := m.held(ctx, holdID)
	if err != nil {
		return false, err
	}
	// Without a hold only its entry in the sorted set is removed.
	gw, cells := "-", ""
	if len(list) != 0 {
		var ok1, ok2 bool
		if len(list) != 2 {
			return false, ErrAnswer
		}
		gw, ok1 = list[0].(string)
		cells, ok2 = list[1].(string)
		if !ok1 || !ok2 {
			return false, ErrAnswer
		}
	}
	keys := append([]string{m.holdsKey(), m.gwKey(gw), m.holdKey(holdID)}, strings.Fields(cells)...)
	list, err = m.run(ctx, releaseScript, keys, holdID, by)
	if err != nil {
		return false, err
	}
	first, _, err := code(list)
	switch {
	case err != nil:
		return false, err
	case first == 1:
		return true, nil
	case first == 0, first == 2:
		return false, nil
	}
	return false, ErrAnswer
}

// Amounts is what a cell has counted.
type Amounts struct{ Settled, Held int64 }

// State reads the cells.
func (m *Meter) State(ctx context.Context, cells []Cell) ([]Amounts, error) {
	keys, err := m.checkCells(cells)
	if err != nil || len(keys) == 0 {
		return nil, err
	}
	list, err := m.run(ctx, stateScript, keys)
	if err != nil {
		return nil, err
	}
	if len(list) != 2*len(cells) {
		return nil, ErrAnswer
	}
	out := make([]Amounts, len(cells))
	for i := range out {
		s, ok1 := list[2*i].(int64)
		h, ok2 := list[2*i+1].(int64)
		if !ok1 || !ok2 {
			return nil, ErrAnswer
		}
		out[i] = Amounts{s, h}
	}
	return out, nil
}

// The levels of a warning.
const (
	LevelWarn    = "warn"
	LevelReached = "reached"
)

// Warning is an alert that is now due. It is answered once for a cell, level and window.
type Warning struct {
	Cell    Cell
	Level   string
	Settled int64
}

// Due tells which warnings the settled amounts of these cells call for, and marks them as sent. It sends
// nothing. A provider's budget has a warning only when it is reached.
func (m *Meter) Due(ctx context.Context, cells []Cell) ([]Warning, error) {
	if _, err := m.checkCells(cells); err != nil || len(cells) == 0 {
		return nil, err
	}
	// The cells of a hold may have been taken under a raise that has ended since.
	cells, now := slices.Clone(cells), m.clock.Now()
	for i := range cells {
		cells[i] = cells[i].heldAt(now)
	}
	var keys []string
	var args []any
	for _, c := range cells {
		keys = append(keys, m.cellKey(c), m.warnedKey(c, LevelWarn), m.warnedKey(c, LevelReached))
		args = append(args, at(c, LevelWarn), c.Limit, m.life(c))
	}
	list, err := m.run(ctx, warnScript, keys, args...)
	if err != nil {
		return nil, err
	}
	if len(list)%3 != 0 {
		return nil, ErrAnswer
	}
	var out []Warning
	for i := 0; i < len(list); i += 3 {
		n, level, err := code(list[i : i+2])
		settled, ok := list[i+2].(int64)
		if err != nil || !ok || n < 1 || n > int64(len(cells)) || level < 1 || level > 2 {
			return nil, ErrAnswer
		}
		out = append(out, Warning{cells[n-1], []string{LevelWarn, LevelReached}[level-1], settled})
	}
	return out, nil
}
