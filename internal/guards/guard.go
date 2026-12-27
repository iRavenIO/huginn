// Package guards is what the gateway and the try of a guard run: reading a guard's settings, looking at a
// text, and looking at an answer as it passes. It logs nothing, and no error
// of it holds a text it was given.
package guards

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/detect"

	"github.com/iRavenIO/huginn/internal/domain"
)

// The kinds, stages, actions and stream modes of a guard.
const (
	Pattern = "pattern"
	Model   = "model"

	Input  = "input"
	Output = "output"

	Mask   = "mask"
	Refuse = "refuse"
	Flag   = "flag"

	Hold  = "hold"
	Chunk = "chunk"
)

// NotReadable is the reason of a call, or of an answer, whose text no guard can read.
const NotReadable = "not_readable"

// NotMaskable is the reason of a call in which a mask found something where no text may be changed.
const NotMaskable = "not_maskable"

// NotInTime is the reason of a call, or of an answer, that the pattern guards did not finish looking at.
const NotInTime = "not_in_time"

// TooManyTexts is the reason of an answer with more than MaxOpen texts open at once.
const TooManyTexts = "too_many_texts"

const maxInstruction = 4000

// Guard is one guard, read and ready to run.
type Guard struct {
	ID, Stage, Action string
	// Title and OnError are used by a model guard: what the trace names it, and what an error of its model does.
	Title, OnError string
	// Chunked is the stream mode chunk.
	Chunked bool
	Names   []string
	// Unread says that this program cannot run the guard: it is of a newer version. It then refuses the calls it applies to, unless its action is flag.
	Unread    bool
	Model     *ModelConfig
	Detectors []detect.Detector
	// scouts has one for each detector, or nil; the patterns of regex have their own.
	scouts []*scout
	// patterns are those of the detector regex. until is of a guard with an end (Until).
	patterns []pattern
	until    context.Context
}

// ModelConfig is the config of a model guard.
type ModelConfig struct {
	Name        string `json:"name"`
	Instruction string `json:"instruction"`
	Send        string `json:"send"`
}

// Invalid names the field of a guard that is wrong.
type Invalid struct{ Field string }

func (e Invalid) Error() string { return "guards: invalid " + e.Field }

// Parse reads a guard strictly.
func Parse(g domain.Guard) (Guard, error) {
	out := Guard{ID: g.ID, Stage: g.Stage, Action: g.Action, Title: g.Title, OnError: g.OnError, Chunked: g.StreamMode == Chunk, Names: g.Names}
	switch {
	case g.Kind != Pattern && g.Kind != Model:
		return out, Invalid{"kind"}
	case g.Stage != Input && g.Stage != Output:
		return out, Invalid{"stage"}
	case g.Action != Mask && g.Action != Refuse && g.Action != Flag, g.Kind == Model && g.Action == Mask:
		return out, Invalid{"action"}
	case g.StreamMode != "" && g.StreamMode != Hold && g.StreamMode != Chunk:
		return out, Invalid{"stream_mode"}
	case g.OnError != "" && g.OnError != "allow" && g.OnError != Refuse:
		return out, Invalid{"on_error"}
	}
	var err error
	if g.Kind == Model {
		out.Model, err = parseModel(g.Config, g.Stage)
	} else {
		err = out.parseDetectors(g.Config)
	}
	return out, err
}

func strict(b []byte, into any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(into); err != nil || d.More() {
		return errors.New("guards: not the object of a config")
	}
	return nil
}

func parseModel(config []byte, stage string) (*ModelConfig, error) {
	var m ModelConfig
	switch err := strict(config, &m); {
	case err != nil:
		return nil, Invalid{"config"}
	case m.Name == "":
		return nil, Invalid{"config.name"}
	case m.Instruction == "" || utf8.RuneCountInString(m.Instruction) > maxInstruction:
		return nil, Invalid{"config.instruction"}
	case !slices.Contains([]string{"last_user_message", "all_messages", "answer"}, m.Send) || (m.Send == "answer") != (stage == Output):
		return nil, Invalid{"config.send"}
	}
	return &m, nil
}

// parseDetectors reads {"detectors": [{"detector": "<name>", ...its settings}]}, each detector once.
func (g *Guard) parseDetectors(config []byte) error {
	var c struct {
		Detectors []map[string]json.RawMessage `json:"detectors"`
	}
	if strict(config, &c) != nil || len(c.Detectors) == 0 {
		return Invalid{"config.detectors"}
	}
	var read Guard
	for _, entry := range c.Detectors {
		var name string
		if json.Unmarshal(entry["detector"], &name) != nil {
			return Invalid{"config.detectors.detector"}
		}
		if slices.ContainsFunc(read.Detectors, func(d detect.Detector) bool { return d.Name() == name }) {
			return Invalid{"config.detectors.detector"}
		}
		delete(entry, "detector")
		settings, err := json.Marshal(entry)
		if err != nil {
			return Invalid{"config.detectors"}
		}
		d, err := detect.New(name, settings)
		if err != nil {
			// The error names the field and never the value.
			return Invalid{"config.detectors: " + err.Error()}
		}
		if name == detect.Regex {
			if read.patterns, err = compilePatterns(entry["patterns"]); err != nil {
				// The compiler's own message holds the pattern, so it is not passed on.
				return Invalid{"config.detectors"}
			}
		}
		read.Detectors, read.scouts = append(read.Detectors, d), append(read.scouts, scoutOf(name, entry["words"]))
	}
	g.Detectors, g.scouts, g.patterns = read.Detectors, read.scouts, read.patterns
	return nil
}

// Set is guards in the order of their positions.
type Set []Guard

// Compile reads the guards of a catalogue, once for each version. One that cannot be run stays in the set, so
// that it fails closed; unread counts those that this program cannot read.
func Compile(list []domain.Guard) (set Set, unread int) {
	for _, g := range list {
		x, err := Parse(g)
		if err != nil {
			unread++
		}
		x.Unread = err != nil
		if x.Stage != Output {
			x.Stage = Input
		}
		set = append(set, x)
	}
	return set, unread
}

// For are the guards that apply to a call which these names, by their ids, stand for.
func (s Set) For(names ...string) (out Set) {
	for _, g := range s {
		if len(g.Names) == 0 || slices.ContainsFunc(names, func(n string) bool { return slices.Contains(g.Names, n) }) {
			out = append(out, g)
		}
	}
	return out
}

// Stage are those of one stage that can be run.
func (s Set) Stage(stage string) (out Set) {
	for _, g := range s {
		if g.Stage == stage && !g.Unread {
			out = append(out, g)
		}
	}
	return out
}

// Blocks tells whether a text that cannot be read must be refused: by the first guard that masks or refuses.
func (s Set) Blocks() (Guard, bool) {
	for _, g := range s {
		if g.Action != Flag {
			return g, true
		}
	}
	return Guard{}, false
}

// Unreadable is what the guards of a set that only flag record of a text that cannot be read.
func (s Set) Unreadable() []Fired { return s.unseen(NotReadable) }

func (s Set) unseen(reason string) (out []Fired) {
	for _, g := range s {
		if g.Action == Flag {
			out = append(out, Fired{Guard: g.ID, Stage: g.Stage, Action: Flag, Reason: reason})
		}
	}
	return out
}
