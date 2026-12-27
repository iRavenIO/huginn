package meterkeys

import (
	"context"
	_ "embed"
	"strconv"
	"strings"

	"github.com/iRavenIO/odin/pkg/cache"
)

// The marks of the ceiling alerts that are up. They are in the slot of the cells, so that one script can read
// the cells and take a mark away: a mark is never cleared over a settlement that came between.

var (
	//go:embed under.lua
	underLua string
	//go:embed refused.lua
	refusedLua    string
	refusedScript = script(refusedLua)

	underScript     = script(underLua)
	markRaiseScript = script("return { redis.call('HSETNX', KEYS[1], ARGV[1], ARGV[2]) }")
	markClearScript = script("return { redis.call('HDEL', KEYS[1], ARGV[1]) }")
	markedScript    = script("return { redis.call('HEXISTS', KEYS[1], ARGV[1]) }")
	marksScript     = script("return redis.call('HKEYS', KEYS[1])")
)

// Mark is an alert that is up: its level and what it is about.
type Mark struct{ Kind, ID string }

func (m *Meter) marksKey() string { return m.key("alerts") }

func (m *Meter) one(ctx context.Context, s *cache.Script, args ...any) (bool, error) {
	list, err := m.run(ctx, s, []string{m.marksKey()}, args...)
	if err != nil {
		return false, err
	}
	first, _, err := code(list)
	return first == 1, err
}

// Raise marks an alert as up, and answers true if it was not.
func (m *Meter) Raise(ctx context.Context, kind, id string, version int64) bool {
	ok, err := m.one(ctx, markRaiseScript, kind+":"+id, strconv.FormatInt(version, 10))
	return err == nil && ok
}

// Clear takes a mark away, and answers true to the one who did.
func (m *Meter) Clear(ctx context.Context, kind, id string) bool {
	ok, err := m.one(ctx, markClearScript, kind+":"+id)
	return err == nil && ok
}

// Marked tells whether an alert is up.
func (m *Meter) Marked(ctx context.Context, kind, id string) (bool, error) {
	return m.one(ctx, markedScript, kind+":"+id)
}

// Marks are the alerts that are up.
func (m *Meter) Marks(ctx context.Context) ([]Mark, error) {
	list, err := m.run(ctx, marksScript, []string{m.marksKey()})
	if err != nil {
		return nil, err
	}
	out := make([]Mark, 0, len(list))
	for _, x := range list {
		field, ok := x.(string)
		kind, id, cut := strings.Cut(field, ":")
		if !ok || !cut {
			return nil, ErrAnswer
		}
		out = append(out, Mark{Kind: kind, ID: id})
	}
	return out, nil
}

// ClearUnder takes a mark away if no cell is at its mark for this level any more, and answers true to the one
// who did. cells are those the subject has now; with none, nothing holds the alert. A cell of which a refusal
// told holds it from its warn mark on. windows are the subject's three present windows: their markers of this
// level are forgotten with the mark. While the cells are not ready nothing is cleared.
func (m *Meter) ClearUnder(ctx context.Context, kind, id, level string, cells, windows []Cell) (bool, error) {
	keys := []string{m.ReadyKey(), m.marksKey()}
	args := []any{kind + ":" + id, len(cells)}
	for _, c := range cells {
		keys = append(keys, m.cellKey(c))
		args = append(args, at(c, level), near(c))
	}
	for _, c := range cells {
		keys = append(keys, m.warnedKey(c, level))
	}
	for _, c := range windows {
		keys = append(keys, m.warnedKey(c, level))
	}
	list, err := m.run(ctx, underScript, keys, args...)
	if err != nil {
		return false, err
	}
	first, _, err := code(list)
	return first == 1, err
}

// Refusal tells whether a call that this ceiling refused is to be told as "reached": its settled spending is at
// the warn mark, or at 80 percent where it has none, and nothing told it in this window yet. A refusal far below
// is that of one very large request, or of what others hold.
func (m *Meter) Refusal(ctx context.Context, c Cell) (Warning, bool, error) {
	if _, err := m.checkCells([]Cell{c}); err != nil {
		return Warning{}, false, err
	}
	list, err := m.run(ctx, refusedScript, []string{m.cellKey(c), m.warnedKey(c, LevelReached)}, near(c), m.life(c), c.Limit)
	if err != nil {
		return Warning{}, false, err
	}
	first, settled, err := code(list)
	if err != nil || first != 1 {
		return Warning{}, false, err
	}
	return Warning{Cell: c, Level: LevelReached, Settled: settled}, true, nil
}

// nearPercent is the warn mark of a ceiling or budget that has none.
const nearPercent = 80

// near is the settled amount from which a refusal is worth telling.
func near(c Cell) int64 {
	if c.WarnPercent < 1 || c.WarnPercent > 100 {
		c.WarnPercent = nearPercent
	}
	return at(c, LevelWarn)
}

// at is the settled amount at which a cell raises this level, or -1 if it never does.
func at(c Cell, level string) int64 {
	switch {
	case level == LevelReached:
		return c.Limit
	case c.WarnPercent < 1 || c.WarnPercent > 100:
		return -1
	}
	// limit * percent / 100, rounded up, without a product that could pass 2^63.
	p := int64(c.WarnPercent)
	return c.Limit/100*p + (c.Limit%100*p+99)/100
}
