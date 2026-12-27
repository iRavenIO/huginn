package guards

import (
	"bytes"
	"encoding/json"
	"slices"
	"strconv"
	"strings"

	"github.com/iRavenIO/odin/pkg/detect"

	"github.com/iRavenIO/huginn/internal/driver"
)

// Fired is one guard that found something. It never holds the text.
type Fired struct {
	Guard    string `json:"guard"`
	Action   string `json:"action"`
	Stage    string `json:"stage,omitempty"` // input or output; an entry kept from before has none
	Detector string `json:"detector,omitempty"`
	Reason   string `json:"reason,omitempty"`
	// Of a model guard only: its title, what its model said (allow, refuse or error) and what asking cost.
	Name    string `json:"name,omitempty"`
	Verdict string `json:"verdict,omitempty"`
	Credits int64  `json:"credits,omitempty"`
}

// edit replaces the bytes [start, end) of a text by [name].
type edit struct {
	start, end int
	name       string
}

func (e edit) mark() string { return "[" + e.name + "]" }

// more is how much longer the mark makes the text.
func (e edit) more() int { return len(e.name) + 2 - (e.end - e.start) }

type judged struct {
	edits   []edit // sorted, not overlapping, in places of the text as it was given
	fired   []Fired
	refused *Fired
}

func (j *judged) record(f Fired) {
	if !slices.Contains(j.fired, f) {
		j.fired = append(j.fired, f)
	}
}

// judge runs the guards on a text, each on what the ones before it left. A find that ends at or before
// released was decided before, and one that starts at or after decided may still change: neither is
// reported, and neither refuses. skip is a detector that is not run. What it says once the guards are stopped
// has no meaning, but that a refusal in it was found.
func (s Set) judge(text string, released, decided int, skip string) judged {
	return s.judgeAfter(text, released, decided, skip, nil)
}

// judgeAfter is judge after scouts went over the text: quiet tells whether one of them saw that its detector, or
// its pattern, finds nothing in it. That holds as long as no mask has changed the text. quiet may be nil.
func (s Set) judgeAfter(text string, released, decided int, skip string, quiet func(*scout) bool) (j judged) {
	current := text
	for _, g := range s {
		for i, d := range g.Detectors {
			if d.Name() == skip {
				continue
			}
			if g.stopped() {
				return j
			}
			if quiet != nil && len(j.edits) == 0 {
				if d.Name() == detect.Regex {
					g.patterns = slices.DeleteFunc(slices.Clone(g.patterns), func(p pattern) bool { return quiet(p.scout) })
				}
				if d.Name() == detect.Regex && len(g.patterns) == 0 || quiet(g.scouts[i]) {
					continue
				}
			}
			step(len(current) * g.passes(d))
			spans, spent := g.search(current, d)
			if g.stopped() {
				return j
			}
			// A pattern that used up its budget has not seen the rest, so the whole part is a find.
			if spent {
				spans = []detect.Span{{Start: 0, End: len(current)}}
			}
			var finds []edit
			at := places{edits: j.edits}
			told := false
			for _, sp := range spans {
				if g.stopped() {
					return j
				}
				start, end := at.original(sp.Start, sp.End)
				// Every find is masked, so that later detectors see what they will see of the whole text.
				if g.Action == Mask {
					finds = append(finds, edit{start, end, d.Name()})
				}
				if told || start >= decided || end <= released {
					continue
				}
				f := Fired{Guard: g.ID, Stage: g.Stage, Action: g.Action, Detector: d.Name()}
				j.record(f)
				told = true
				if g.Action == Refuse {
					j.refused = &f
					return j
				}
			}
			if len(finds) > 0 {
				j.edits = join(j.edits, finds)
				current = render(text, j.edits)
			}
		}
	}
	return j
}

// places finds where spans of the edited text stand in the text as given. The spans come in their order, so the
// edits are gone through once for all of them.
type places struct {
	edits    []edit
	from, to cursor
}

// cursor is an edit, and how much longer the ones before it made the text.
type cursor struct{ i, shift int }

// original gives the places in the text as given of a span of the edited text. A span that touches a mark
// takes in all that the mark stands for.
func (p *places) original(start, end int) (int, int) {
	past := func(c cursor) int { return p.edits[c.i].start + c.shift + len(p.edits[c.i].name) + 2 }
	for p.from.i < len(p.edits) && start >= past(p.from) {
		p.from.pass(p.edits)
	}
	for p.to.i < len(p.edits) && end > past(p.to) {
		p.to.pass(p.edits)
	}
	from, to := start-p.from.shift, end-p.to.shift
	if p.from.i < len(p.edits) {
		from = min(from, p.edits[p.from.i].start)
	}
	if p.to.i < len(p.edits) {
		if e := p.edits[p.to.i]; to > e.start {
			to = e.end
		}
	}
	return from, to
}

func (c *cursor) pass(edits []edit) {
	step(1)
	c.shift += edits[c.i].more()
	c.i++
}

// join adds the finds of one detector to the edits, both in their order, in one pass. Those that overlap become
// one with the name of the find: a find never begins inside an edit, since original takes in the whole of it.
func join(edits, finds []edit) []edit {
	out := make([]edit, 0, len(edits)+len(finds))
	for len(edits)+len(finds) > 0 {
		step(1)
		var x edit
		if len(edits) == 0 || len(finds) > 0 && finds[0].start <= edits[0].start {
			x, finds = finds[0], finds[1:]
		} else {
			x, edits = edits[0], edits[1:]
		}
		if last := len(out) - 1; last >= 0 && x.start < out[last].end {
			out[last].end = max(out[last].end, x.end)
		} else {
			out = append(out, x)
		}
	}
	return out
}

func render(text string, edits []edit) string {
	step(len(text))
	marked := 0
	return slice(text, 0, edits, 0, len(text), &marked)
}

// slice is the edited form of text[from:to]. The edits are in places base further on than the text. marked is
// where the last mark that was written ends, so that one find is named once, however the text is cut.
func slice(text string, base int, edits []edit, from, to int, marked *int) string {
	var b strings.Builder
	at := from
	first, _ := slices.BinarySearchFunc(edits, from+base, func(e edit, place int) int {
		if e.end <= place {
			return -1
		}
		return 1
	})
	for _, e := range edits[first:] {
		step(1)
		start, end := e.start-base, e.end-base
		if start >= to {
			break
		}
		if start > at {
			b.WriteString(text[at:start])
		}
		if e.start >= *marked {
			b.WriteString(e.mark())
			*marked = e.end
		}
		at = min(end, to)
	}
	b.WriteString(text[at:to])
	return b.String()
}

// Result is what a set of guards says of one text. A refused one has no text.
type Result struct {
	Text    string
	Fired   []Fired
	Refused *Fired
}

// Look runs the guards on a whole text.
func (s Set) Look(text string) Result {
	j := s.judge(text, -1, len(text)+1, "")
	if j.refused != nil {
		return Result{Fired: j.fired, Refused: j.refused}
	}
	return Result{Text: render(text, j.edits), Fired: j.fired}
}

// Arguments runs the guards on the arguments of a tool call. What was JSON stays JSON: each value and name is
// looked at, then the whole; a find that no value alone explains masks all of the arguments.
func (s Set) Arguments(text string) Result {
	if !json.Valid([]byte(text)) {
		return s.Look(text)
	}
	var v any
	d := json.NewDecoder(strings.NewReader(text))
	d.UseNumber()
	if d.Decode(&v) != nil {
		return s.Look(text)
	}
	w := &values{set: s}
	v = w.walk(v)
	if w.out.Refused != nil || s.stopped() {
		return w.out
	}
	out := text
	if w.changed {
		var b bytes.Buffer
		e := json.NewEncoder(&b)
		e.SetEscapeHTML(false)
		if e.Encode(v) == nil {
			out = strings.TrimSuffix(b.String(), "\n")
		}
	}
	whole := s.judge(out, -1, len(out)+1, "")
	for _, f := range whole.fired {
		w.record(f)
	}
	if whole.refused != nil {
		return Result{Fired: w.out.Fired, Refused: whole.refused}
	}
	if len(whole.edits) > 0 {
		mark, _ := json.Marshal(map[string]string{"masked": whole.edits[0].mark()})
		out = string(mark)
	}
	return Result{Text: out, Fired: w.out.Fired}
}

// values looks at each value of a JSON document. max_chars is of the whole, so it is left out here.
type values struct {
	set     Set
	out     Result
	changed bool
}

func (w *values) record(f Fired) {
	if !slices.Contains(w.out.Fired, f) {
		w.out.Fired = append(w.out.Fired, f)
	}
}

func (w *values) text(s string) string {
	if w.out.Refused != nil || w.set.stopped() {
		return s
	}
	j := w.set.judge(s, -1, len(s)+1, detect.MaxChars)
	for _, f := range j.fired {
		w.record(f)
	}
	if j.refused != nil {
		w.out.Refused = j.refused
		return s
	}
	out := render(s, j.edits)
	w.changed = w.changed || out != s
	return out
}

func (w *values) walk(v any) any {
	switch x := v.(type) {
	case string:
		return w.text(x)
	case json.Number:
		if masked := w.text(x.String()); masked != x.String() {
			return masked
		}
	case []any:
		for i := range x {
			x[i] = w.walk(x[i])
		}
	case map[string]any:
		out := make(map[string]any, len(x))
		names := make([]string, 0, len(x))
		for name := range x {
			names = append(names, name)
		}
		slices.Sort(names)
		next := map[string]int{}
		for _, name := range names {
			to := w.text(name)
			if _, taken := out[to]; taken {
				to = apart(out, next, to)
			}
			out[to] = w.walk(x[name])
		}
		return out
	}
	return v
}

// mostMarks is how many names of one object that a mask made the same are told apart by a row of _. The rows of
// more would be longer together than the square of their number, so the others get a number.
const mostMarks = 100

// apart gives a name that is taken a form that is not. next says for each name where the last search ended.
func apart(out map[string]any, next map[string]int, name string) string {
	for {
		next[name]++
		n := next[name]
		to := name + strings.Repeat("_", min(n, mostMarks))
		if n > mostMarks {
			to = name + "_" + strconv.Itoa(n)
		}
		step(len(to))
		if _, taken := out[to]; !taken {
			return to
		}
	}
}

// Texts runs the guards on the texts a caller sent, in their order. changed are the parts that a mask gave
// another text. It ends at the first refusal; a mask that finds something where no text may be changed is one.
func (s Set) Texts(parts []driver.TextPart) (changed []driver.TextPart, fired []Fired, refused *Fired) {
	for _, p := range parts {
		if s.stopped() {
			return nil, fired, nil
		}
		look := s.Look
		if !p.Fixed && strings.HasSuffix(p.Pointer, "/arguments") {
			look = s.Arguments
		}
		res := look(p.Text)
		fired = append(fired, res.Fired...)
		if res.Refused != nil {
			return nil, fired, res.Refused
		}
		if i := slices.IndexFunc(res.Fired, func(f Fired) bool { return f.Action == Mask }); p.Fixed && i >= 0 {
			f := res.Fired[i]
			f.Action, f.Reason = Refuse, NotMaskable
			return nil, append(fired, f), &f
		}
		if !p.Fixed && res.Text != p.Text {
			changed = append(changed, driver.TextPart{Pointer: p.Pointer, Text: res.Text})
		}
	}
	return changed, fired, nil
}

// Find is how often one detector found something, as the try of a guard shows it.
type Find struct {
	Detector string `json:"detector"`
	Count    int    `json:"count"`
}

// Try masks a text with one guard, whatever its action, with the function the gateway runs.
func (g Guard) Try(text string) (finds []Find, masked string) {
	finds, masked = []Find{}, text
	for _, d := range g.Detectors {
		one := Set{{ID: g.ID, Action: Mask, Detectors: []detect.Detector{d}, scouts: []*scout{nil}, patterns: g.patterns, until: g.until}}
		j := one.judge(masked, -1, len(masked)+1, "")
		if len(j.edits) == 0 {
			continue
		}
		finds = append(finds, Find{Detector: d.Name(), Count: len(j.edits)})
		masked = render(masked, j.edits)
	}
	return finds, masked
}
