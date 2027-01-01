package meterkeys

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"fmt"
	"time"
)

// KindRun is the ceiling of one run. It is made by a call and not by the catalogue.
const KindRun = "run"

// RunLife is how long the ceiling of a run lasts after its last call.
const RunLife = 24 * time.Hour

//go:embed run.lua
var runLua string

var runScript = script(runLua)

// RunCell is the cell of a run whose ceiling is limit and whose last call was at last. id is the one that Run gave.
func RunCell(id string, limit int64, last time.Time) Cell {
	return Cell{Kind: KindRun, ID: id, Window: KindRun, Stamp: KindRun, Limit: limit, ResetsAt: last.Add(RunLife)}
}

// Run gives the cell of the ceiling of a run and what is counted in it, and false for a run without one. owner is whose run it is, and tag
// is the name the owner gave it. A limit above 0 makes the ceiling unless there is one: the first holds. Each
// call keeps it for RunLife more. With look nothing is written. While the counters are not ready it is ErrNotReady.
func (m *Meter) Run(ctx context.Context, owner, tag string, limit int64, look bool) (Cell, int64, bool, error) {
	if owner == "" || tag == "" || !validAmount(limit) {
		return Cell{}, 0, false, fmt.Errorf("%w: a run", ErrArgument)
	}
	// The tag is the caller's own words: its hash is an id that can name a key.
	sum := sha256.Sum256([]byte(owner + "\x00" + tag))
	c := RunCell(hex.EncodeToString(sum[:]), 0, m.clock.Now())
	mode := take
	if look {
		mode = "look"
	}
	list, err := m.run(ctx, runScript, []string{m.cellKey(c), m.ReadyKey()}, limit, RunLife.Milliseconds(), mode)
	if err != nil {
		return Cell{}, 0, false, err
	}
	n := counted(list, 0)
	switch {
	case len(n) == 1 && n[0] == -1:
		return Cell{}, 0, false, ErrNotReady
	case len(n) != 3:
		return Cell{}, 0, false, ErrAnswer
	}
	c.Limit = n[0]
	return c, n[1] + n[2], c.Limit > 0, nil
}

// keepRuns keeps the cells of runs in the hold for life at least, and writes their limit back where a cell was
// made anew without it, so that a run keeps its ceiling for as long as it holds anything.
func (h *Hold) keepRuns(ctx context.Context, life time.Duration) error {
	for i, c := range h.cells {
		if c.Kind != KindRun {
			continue
		}
		if _, err := h.m.run(ctx, runScript, []string{h.keys[i], h.m.ReadyKey()}, c.Limit, life.Milliseconds(), "keep"); err != nil {
			return err
		}
	}
	return nil
}
