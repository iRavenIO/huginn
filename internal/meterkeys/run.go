package meterkeys

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/iRavenIO/odin/pkg/credential"
)

// KindRun is the ceiling of one run. It is made by a call and not by the catalogue.
const KindRun = "run"

// RunLife is how long the ceiling of a run lasts after its last call.
const RunLife = 24 * time.Hour

// FrameLife is how long a run with a frame is remembered after its last call.
const FrameLife = 30 * 24 * time.Hour

// framed is the stamp of the cell of a run with a frame. It is another cell than the one of a header, which lasts a day.
const framed = "frame"

//go:embed run.lua
var runLua string

//go:embed frame.lua
var frameLua string

var (
	runScript   = script(runLua)
	frameScript = script(frameLua)
)

// RunCell is the cell of a run whose ceiling is limit and whose last call was at last. id is the one of RunID.
func RunCell(id string, limit int64, last time.Time) Cell {
	return Cell{Kind: KindRun, ID: id, Window: KindRun, Stamp: KindRun, Limit: limit, ResetsAt: last.Add(RunLife)}
}

// FrameCell is the cell of a run with a frame.
func FrameCell(id string, limit int64, last time.Time) Cell {
	return Cell{Kind: KindRun, ID: id, Window: KindRun, Stamp: framed, Limit: limit, ResetsAt: last.Add(FrameLife)}
}

func (c Cell) runLife() time.Duration {
	if c.Stamp == framed {
		return FrameLife
	}
	return RunLife
}

// RunID is the id of the counter of a run. owner is whose run it is, and tag is the name the owner gave it: the caller's
// own words, and a hash of them can name a key.
func RunID(owner, tag string) string {
	sum := sha256.Sum256([]byte(owner + "\x00" + tag))
	return hex.EncodeToString(sum[:])
}

// OfService gives the owner and the tag of a run that has a credential. Two services may each have a run of the same name,
// and no user and no key has the word as its id.
func OfService(service, run string) (owner, tag string) {
	return credential.Run, service + "\x00" + run
}

// Frame is what the service that began a run has fixed for it: the credits, 0 for no ceiling, and patterns of the routes that
// its calls may take, none for all.
type Frame struct {
	Credits int64
	Only    []string
}

// RunState is what holds for the calls of a run.
type RunState struct {
	// Cell is the cell of its ceiling. Its limit is 0 for a run without one.
	Cell Cell
	Used int64
	// Frame is nil for a run without one.
	Frame *Frame
}

// Run tells the ceiling of a run, what is counted in it, and its frame. owner and tag are those of RunID. A limit above 0
// makes the ceiling unless there is one: the first holds, and that of a frame before any other. Each call keeps it for its
// life more. With look nothing is written. While the counters are not ready it is ErrNotReady.
func (m *Meter) Run(ctx context.Context, owner, tag string, limit int64, look bool) (RunState, error) {
	if owner == "" || tag == "" || !validAmount(limit) {
		return RunState{}, fmt.Errorf("%w: a run", ErrArgument)
	}
	id, now := RunID(owner, tag), m.clock.Now()
	c, f := RunCell(id, 0, now), FrameCell(id, 0, now)
	mode := take
	if look {
		mode = "look"
	}
	list, err := m.run(ctx, runScript, []string{m.cellKey(c), m.ReadyKey(), m.frameKey(id), m.cellKey(f)},
		limit, RunLife.Milliseconds(), mode, FrameLife.Milliseconds())
	if err != nil {
		return RunState{}, err
	}
	n := counted(list, 0)
	out := RunState{Cell: c}
	switch {
	case len(n) == 1 && n[0] == -1:
		return RunState{}, ErrNotReady
	case len(n) == 5:
		only, _ := list[4].(string)
		out.Cell, out.Frame = f, &Frame{Credits: n[3]}
		if json.Unmarshal([]byte(only), &out.Frame.Only) != nil {
			return RunState{}, ErrAnswer
		}
	case len(n) != 3:
		return RunState{}, ErrAnswer
	}
	out.Cell.Limit, out.Used = n[0], n[1]+n[2]
	return out, nil
}

// SetFrame publishes the frame of a run, whose id is that of RunID, to the gateways.
func (m *Meter) SetFrame(ctx context.Context, id string, f Frame) error {
	if !validID(id) || !validAmount(f.Credits) {
		return fmt.Errorf("%w: a frame", ErrArgument)
	}
	only, err := json.Marshal(append([]string{}, f.Only...))
	if err != nil {
		return err
	}
	_, err = m.run(ctx, frameScript, []string{m.frameKey(id)}, f.Credits, string(only), (2 * FrameLife).Milliseconds())
	return err
}

// DropFrame forgets the frame of a run and its counter.
func (m *Meter) DropFrame(ctx context.Context, id string) error {
	return errors.Join(m.cache.Del(ctx, m.frameKey(id)), m.cache.Del(ctx, m.cellKey(FrameCell(id, 0, m.clock.Now()))))
}

func (m *Meter) frameKey(id string) string { return m.key("frame", id) }

// keepRuns keeps the cells of runs in the hold for their life and more at least, and writes their limit back where a cell was
// made anew without it, so that a run keeps its ceiling for as long as it holds anything.
func (h *Hold) keepRuns(ctx context.Context, more time.Duration) error {
	for i, c := range h.cells {
		if c.Kind != KindRun {
			continue
		}
		if _, err := h.m.run(ctx, runScript, []string{h.keys[i], h.m.ReadyKey()}, c.Limit, (c.runLife() + more).Milliseconds(), "keep", FrameLife.Milliseconds()); err != nil {
			return err
		}
	}
	return nil
}
