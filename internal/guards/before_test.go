package guards

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/detect"

	"github.com/iRavenIO/huginn/internal/driver"
)

// The code of the guards as it was before its work was made to grow with the text only: its time grew with the
// square of the text. It is kept here only so that TestSameAsBefore can hold the present code to its results.

type oldSet []Guard

// oldEdit replaces the bytes [start, end) of a text by [name].
type oldEdit struct {
	start, end int
	name       string
}

func (e oldEdit) mark() string { return "[" + e.name + "]" }

type oldJudged struct {
	edits   []oldEdit // sorted, not overlapping, in places of the text as it was given
	fired   []Fired
	refused *Fired
}

func (j *oldJudged) record(f Fired) {
	if !slices.Contains(j.fired, f) {
		j.fired = append(j.fired, f)
	}
}

// judge runs the guards on a text, each on what the ones before it left. A find that ends at or before
// released was decided before, and one that starts at or after decided may still change: neither is
// reported, and neither refuses. skip is a detector that is not run.
func (s oldSet) judge(text string, released, decided int, skip string) (j oldJudged) {
	current := text
	for _, g := range s {
		for _, d := range g.Detectors {
			if d.Name() == skip {
				continue
			}
			spans, spent := detect.Search(current, d)
			// A pattern that used up its budget has not seen the rest, so the whole part is a find.
			if spent {
				spans = []detect.Span{{Start: 0, End: len(current)}}
			}
			var finds []oldEdit
			for _, sp := range spans {
				start, end := oldOriginal(j.edits, sp.Start, sp.End)
				// Every find is masked, so that later detectors see what they will see of the whole text.
				if g.Action == Mask {
					finds = append(finds, oldEdit{start, end, d.Name()})
				}
				if start >= decided || end <= released {
					continue
				}
				f := Fired{Guard: g.ID, Stage: g.Stage, Action: g.Action, Detector: d.Name()}
				j.record(f)
				if g.Action == Refuse {
					j.refused = &f
					return j
				}
			}
			if len(finds) > 0 {
				for _, f := range finds {
					j.edits = oldAdd(j.edits, f)
				}
				current = oldRender(text, j.edits)
			}
		}
	}
	return j
}

// original gives the places in the text as given of a span of the edited text. A span that touches a mark
// takes in all that the mark stands for.
func oldOriginal(edits []oldEdit, start, end int) (int, int) {
	from, to, shift := -1, -1, 0
	for _, e := range edits {
		at := e.start + shift
		past := at + len(e.mark())
		if from < 0 && start < past {
			from = e.start
			if start < at {
				from = start - shift
			}
		}
		if to < 0 && end <= past {
			to = e.end
			if end <= at {
				to = end - shift
			}
		}
		shift += len(e.mark()) - (e.end - e.start)
	}
	if from < 0 {
		from = start - shift
	}
	if to < 0 {
		to = end - shift
	}
	return from, to
}

func oldAdd(edits []oldEdit, x oldEdit) []oldEdit {
	out := edits[:0:0]
	for _, e := range edits {
		switch {
		case e.end <= x.start, e.start >= x.end:
			out = append(out, e)
		default:
			x.start, x.end = min(x.start, e.start), max(x.end, e.end)
		}
	}
	out = append(out, x)
	slices.SortFunc(out, func(a, b oldEdit) int { return a.start - b.start })
	return out
}

func oldRender(text string, edits []oldEdit) string {
	marked := 0
	return oldSlice(text, 0, edits, 0, len(text), &marked)
}

// slice is the edited form of text[from:to]. The edits are in places base further on than the text. marked is
// where the last mark that was written ends, so that one find is named once, however the text is cut.
func oldSlice(text string, base int, edits []oldEdit, from, to int, marked *int) string {
	var b strings.Builder
	at := from
	for _, e := range edits {
		start, end := e.start-base, e.end-base
		if end <= from || start >= to {
			continue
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

// Look runs the guards on a whole text.
func (s oldSet) Look(text string) Result {
	j := s.judge(text, -1, len(text)+1, "")
	if j.refused != nil {
		return Result{Fired: j.fired, Refused: j.refused}
	}
	return Result{Text: oldRender(text, j.edits), Fired: j.fired}
}

// Arguments runs the guards on the arguments of a tool call. What was JSON stays JSON: each value and name is
// looked at, then the whole; a find that no value alone explains masks all of the arguments.
func (s oldSet) Arguments(text string) Result {
	if !json.Valid([]byte(text)) {
		return s.Look(text)
	}
	var v any
	d := json.NewDecoder(strings.NewReader(text))
	d.UseNumber()
	if d.Decode(&v) != nil {
		return s.Look(text)
	}
	w := &oldValues{set: s}
	v = w.walk(v)
	if w.out.Refused != nil {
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
type oldValues struct {
	set     oldSet
	out     Result
	changed bool
}

func (w *oldValues) record(f Fired) {
	if !slices.Contains(w.out.Fired, f) {
		w.out.Fired = append(w.out.Fired, f)
	}
}

func (w *oldValues) text(s string) string {
	if w.out.Refused != nil {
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
	out := oldRender(s, j.edits)
	w.changed = w.changed || out != s
	return out
}

func (w *oldValues) walk(v any) any {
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
		for _, name := range names {
			to := w.text(name)
			for i := 0; ; i++ {
				if _, taken := out[to]; !taken {
					break
				}
				to += "_"
			}
			out[to] = w.walk(x[name])
		}
		return out
	}
	return v
}

// Texts runs the guards on the texts a caller sent, in their order. changed are the parts that a mask gave
// another text. It ends at the first refusal; a mask that finds something where no text may be changed is one.
func (s oldSet) Texts(parts []driver.TextPart) (changed []driver.TextPart, fired []Fired, refused *Fired) {
	for _, p := range parts {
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

// oldAnswer looks at one answer. It is given the events of a stream as they come, or the whole body, and gives
// back what may go to the caller. An event that was not changed keeps its bytes. It is not safe for more than
// one goroutine.
type oldAnswer struct {
	set oldSet
	// Everything says that the answer is of a door that Huginn translates: every string there is text, but
	// those that a client needs as they are.
	Everything bool
	// hold keeps all back until the end. watch keeps nothing back: the guards only flag.
	hold, watch bool
	blocker     string // the guard that an unreadable answer is refused for
	queue       []*oldEvent
	lanes       map[string]*oldLane
	held        int
	fired       []Fired
	closing     bool // End was called
	blind       bool // too long to watch
	kept        int  // the characters of a text that wait for what follows
	// await keeps the last piece and what closes the answer back until End: a model guard has to see it whole.
	await bool
}

type oldEvent struct {
	raw, data []byte
	fields    []field
}

// lane is a text that comes in pieces.
type oldLane struct {
	// text holds what was not sent yet and some of what was; it starts at base.
	text                string
	base, sent, marked  int
	edits               []oldEdit
	args, ended, judged bool
	// out, once set, is what stands for all of the arguments: the first piece gets it.
	out   *string
	given bool
}

// newOldAnswer looks at an answer with the output guards of a set, which must not be empty.
func newOldAnswer(set oldSet) *oldAnswer {
	a := &oldAnswer{set: set, lanes: map[string]*oldLane{}, watch: true}
	chunked, long := true, false
	for _, g := range set {
		if len(g.Detectors) > 0 {
			a.kept = Kept
		}
		a.await = a.await || g.Model != nil && g.Action != Flag
		long = long || slices.ContainsFunc(g.Detectors, func(d detect.Detector) bool { return d.Name() == "max_chars" })
		if g.Action == Flag {
			continue
		}
		if a.watch {
			a.watch, a.blocker = false, g.ID
		}
		chunked = chunked && g.Chunked
	}
	// max_chars is of a whole text, so a window cannot run it.
	a.hold = !a.watch && (!chunked || long)
	a.await = a.await && !a.hold
	return a
}

// Fired are the guards that found something, so far.
func (a *oldAnswer) Fired() []Fired { return a.fired }

func (a *oldAnswer) record(list []Fired) {
	for _, f := range list {
		if !slices.Contains(a.fired, f) {
			a.fired = append(a.fired, f)
		}
	}
}

// Unreadable is what becomes of an answer whose text cannot be read.
func (a *oldAnswer) Unreadable() error {
	a.record(Set(a.set).Unreadable())
	if a.watch {
		return nil
	}
	f := Fired{Guard: a.blocker, Stage: Output, Action: Refuse, Reason: NotReadable}
	a.record([]Fired{f})
	return &Refusal{f}
}

// Plain looks at a whole body.
func (a *oldAnswer) Plain(body []byte) ([]byte, error) {
	r, err := readFields(body, false, a.Everything)
	if err != nil {
		return body, a.Unreadable()
	}
	e := &oldEvent{raw: body, data: body, fields: r.fields}
	out, err := a.rewrite(e)
	if err != nil || a.watch {
		return body, err
	}
	return out, nil
}

// Push takes what arrived, usually one event, and gives the events that may be sent now.
func (a *oldAnswer) Push(chunk []byte) (out [][]byte, err error) {
	if a.blind {
		return [][]byte{chunk}, nil
	}
	events := driver.NewEvents(bytes.NewReader(chunk), len(chunk)+1)
	for {
		ev, err := events.Next()
		switch {
		case errors.Is(err, io.EOF):
			return out, nil
		case err != nil:
			if err := a.Unreadable(); err != nil {
				return out, err
			}
			return append(out, chunk), nil
		}
		more, err := a.push(ev)
		out = append(out, more...)
		if err != nil {
			return out, err
		}
	}
}

func (a *oldAnswer) push(ev driver.Event) ([][]byte, error) {
	e := &oldEvent{raw: ev.Raw}
	var r *reader
	last := string(ev.Data) == "[DONE]"
	if ev.Data != nil && !last {
		var err error
		if r, err = readFields(ev.Data, true, a.Everything); err != nil {
			if err := a.Unreadable(); err != nil {
				return nil, err
			}
		}
	}
	if r != nil {
		e.data, e.fields = ev.Data, r.fields
	}
	touched := a.feed(e)
	if r != nil {
		a.close(r.ended)
	}
	if last {
		a.close([]string{""})
	}
	a.queue = append(a.queue, e)
	a.held += len(e.raw)
	if !a.hold {
		for _, l := range touched {
			if err := a.look(l); err != nil {
				return nil, err
			}
		}
	}
	if a.watch {
		a.bound()
		return a.release(true)
	}
	return a.release(false)
}

// End gives all that was kept back.
func (a *oldAnswer) End() ([][]byte, error) {
	a.closing = true
	a.close([]string{""})
	if a.watch {
		for _, l := range a.lanes {
			if err := a.look(l); err != nil {
				return nil, err
			}
		}
		return a.release(true)
	}
	return a.release(false)
}

// feed adds the pieces of an event to their lanes.
func (a *oldAnswer) feed(e *oldEvent) (touched []*oldLane) {
	for i := range e.fields {
		f := &e.fields[i]
		if f.lane == "" {
			continue
		}
		l := a.lanes[f.lane]
		if l == nil {
			l = &oldLane{args: f.form == argsText}
			a.lanes[f.lane] = l
		}
		f.from = l.base + len(l.text)
		l.text += f.text
		f.to, l.judged = l.base+len(l.text), false
		if !slices.Contains(touched, l) {
			touched = append(touched, l)
		}
	}
	return touched
}

func (a *oldAnswer) close(prefixes []string) {
	for name, l := range a.lanes {
		for _, p := range prefixes {
			if strings.HasPrefix(name, p) && !l.ended {
				l.ended, l.judged = true, false
			}
		}
	}
}

// cut is the place in a lane up to which a find can no longer change: all but the last Kept characters.
func (l *oldLane) cut(kept int) int {
	if l.ended {
		return l.base + len(l.text)
	}
	at := len(l.text)
	for n := 0; n < kept && at > 0; n++ {
		_, size := utf8.DecodeLastRuneInString(l.text[:at])
		at -= size
	}
	return l.base + at
}

// look runs the guards on what a lane holds. Arguments are looked at only whole.
func (a *oldAnswer) look(l *oldLane) error {
	if l.judged || l.args && !l.ended {
		return nil
	}
	l.judged = true
	if l.args {
		if l.out != nil {
			return nil
		}
		res := a.set.Arguments(l.text)
		a.record(res.Fired)
		if res.Refused != nil {
			return &Refusal{*res.Refused}
		}
		if res.Text != l.text {
			l.out = &res.Text
		}
		return nil
	}
	decided := l.cut(a.kept) - l.base
	if l.ended {
		decided++
	}
	j := a.set.judge(l.text, l.sent-l.base, decided, "")
	a.record(j.fired)
	if j.refused != nil {
		return &Refusal{*j.refused}
	}
	l.edits = j.edits
	for i := range l.edits {
		l.edits[i].start += l.base
		l.edits[i].end += l.base
	}
	return nil
}

// release gives the events at the head of the queue whose every piece is settled. With all, nothing waits.
func (a *oldAnswer) release(all bool) (out [][]byte, err error) {
	free := len(a.queue)
	if a.await && !a.closing {
		free = a.lastPiece()
	}
	for ; len(a.queue) > 0; free-- {
		e := a.queue[0]
		if !all && (free <= 0 || !a.ready(e)) {
			break
		}
		raw := e.raw
		if a.watch {
			a.watched(e)
		} else if raw, err = a.rewrite(e); err != nil {
			// Of a held answer nothing goes out once a part of it is refused.
			if a.hold {
				out = nil
			}
			return out, err
		}
		a.queue = a.queue[1:]
		a.held -= len(e.raw)
		out = append(out, raw)
	}
	if !a.hold && !a.watch {
		a.trim()
	}
	return out, nil
}

// lastPiece is the place in the queue of the newest event that holds text. Without one nothing need wait.
func (a *oldAnswer) lastPiece() int {
	for i := len(a.queue) - 1; i >= 0; i-- {
		if slices.ContainsFunc(a.queue[i].fields, func(f field) bool { return f.lane != "" && f.text != "" }) {
			return i
		}
	}
	return len(a.queue)
}

func (a *oldAnswer) ready(e *oldEvent) bool {
	// A held answer is released only at its end.
	if a.hold {
		return a.closing
	}
	for _, f := range e.fields {
		if f.lane == "" {
			continue
		}
		if l := a.lanes[f.lane]; !l.ended && (l.args || f.to > l.cut(a.kept)) {
			return false
		}
	}
	return true
}

// trim drops what was sent and is too far back to matter.
func (a *oldAnswer) trim() {
	for _, l := range a.lanes {
		at := l.sent - l.base
		if l.args || at <= 0 {
			continue
		}
		for n := 0; n < lookBack && at > 0; n++ {
			_, size := utf8.DecodeLastRuneInString(l.text[:at])
			at -= size
		}
		if at > 0 {
			l.text, l.base, l.judged = l.text[at:], l.base+at, false
		}
	}
}

// watched records what the whole texts of an event hold, for guards that only flag.
func (a *oldAnswer) watched(e *oldEvent) {
	for i := range e.fields {
		if f := &e.fields[i]; f.lane == "" {
			_, _ = a.value(f) // a flag never refuses
		}
	}
}

// bound gives up looking at an answer that only flags watch, once it is too long to keep.
func (a *oldAnswer) bound() {
	n := 0
	for _, l := range a.lanes {
		n += len(l.text)
	}
	if n > MaxHeld {
		a.record(Set(a.set).Unreadable())
		a.lanes, a.blind = map[string]*oldLane{}, true
	}
}

// rewrite gives an event, or a body, with the text as the guards leave it.
func (a *oldAnswer) rewrite(e *oldEvent) ([]byte, error) {
	data := e.data
	// From the end, so that the places before stay true; the pieces of a lane are taken in their order.
	values := make([][]byte, len(e.fields))
	for i := range e.fields {
		v, err := a.value(&e.fields[i])
		if err != nil {
			return nil, err
		}
		values[i] = v
	}
	order := make([]int, len(e.fields))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(x, y int) int { return e.fields[y].span.Start - e.fields[x].span.Start })
	changed := false
	for _, i := range order {
		if values[i] != nil {
			data, changed = driver.Splice(data, e.fields[i].span, values[i]), true
		}
	}
	switch {
	case !changed:
		return e.raw, nil
	case bytes.Equal(e.data, e.raw):
		return data, nil
	}
	return driver.ReplaceData(e.raw, data), nil
}

// value is what takes the place of a field, or nil when it stays.
func (a *oldAnswer) value(f *field) ([]byte, error) {
	if f.form == probs {
		if a.watch {
			return nil, nil
		}
		if f.text[0] == '[' {
			return []byte("[]"), nil
		}
		return []byte("null"), nil
	}
	if f.lane != "" {
		return a.piece(f)
	}
	var res Result
	if f.form == plainText {
		res = a.set.Look(f.text)
	} else {
		res = a.set.Arguments(f.text)
	}
	a.record(res.Fired)
	switch {
	case res.Refused != nil:
		return nil, &Refusal{*res.Refused}
	case res.Text == f.text:
		return nil, nil
	case f.form == argsValue:
		return []byte(res.Text), nil
	}
	return driver.Quote(res.Text), nil
}

func (a *oldAnswer) piece(f *field) ([]byte, error) {
	l := a.lanes[f.lane]
	if err := a.look(l); err != nil {
		return nil, err
	}
	l.sent = max(l.sent, f.to)
	var out string
	switch {
	case !l.args:
		out = oldSlice(l.text, l.base, l.edits, f.from-l.base, f.to-l.base, &l.marked)
	case l.out == nil:
		return nil, nil
	case !l.given:
		out, l.given = *l.out, true
	}
	if out == f.text {
		return nil, nil
	}
	return driver.Quote(out), nil
}
