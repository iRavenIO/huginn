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

// Run gives the cell of the ceiling of a run, and false for a run without one. owner is whose run it is, and tag
// is the name the owner gave it. A limit above 0 makes the ceiling unless there is one: the first holds. Each
// call keeps it for RunLife more. With look nothing is written.
func (m *Meter) Run(ctx context.Context, owner, tag string, limit int64, look bool) (Cell, bool, error) {
	if owner == "" || tag == "" || !validAmount(limit) {
		return Cell{}, false, fmt.Errorf("%w: a run", ErrArgument)
	}
	// The tag is the caller's own words: its hash is an id that can name a key.
	sum := sha256.Sum256([]byte(owner + "\x00" + tag))
	c := Cell{Kind: KindRun, ID: hex.EncodeToString(sum[:]), Window: KindRun, Stamp: KindRun}
	mode := take
	if look {
		mode = "look"
	}
	list, err := m.run(ctx, runScript, []string{m.cellKey(c)}, limit, RunLife.Milliseconds(), mode)
	if err != nil {
		return Cell{}, false, err
	}
	if len(list) != 1 {
		return Cell{}, false, ErrAnswer
	}
	first, ok := list[0].(int64)
	if !ok {
		return Cell{}, false, ErrAnswer
	}
	c.Limit, c.ResetsAt = first, m.clock.Now().Add(RunLife)
	return c, first > 0, nil
}

// keepRuns keeps the cells of runs in the hold for life at least, and writes their limit back where a cell was
// made anew without it, so that a run keeps its ceiling for as long as it holds anything.
func (h *Hold) keepRuns(ctx context.Context, life time.Duration) error {
	for i, c := range h.cells {
		if c.Kind != KindRun {
			continue
		}
		if _, err := h.m.run(ctx, runScript, []string{h.keys[i]}, c.Limit, life.Milliseconds(), take); err != nil {
			return err
		}
	}
	return nil
}
