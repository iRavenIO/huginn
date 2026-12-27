package guards

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/detect"

	"github.com/iRavenIO/huginn/internal/driver"
)

const (
	// Kept is how many characters a chunk guard keeps back of every text of an answer.
	Kept = 64
	// lookBack is how much of what was sent stays to be looked at with what follows.
	lookBack = 256
	// MaxHeld bounds what one answer may keep in memory for its guards.
	MaxHeld = 8 << 20
	// lookAlways is how long a text may be to be looked at with every piece. A longer one that is kept back, or
	// only watched, is looked at again when a quarter of it is new, else each piece would cost the whole.
	lookAlways = 4 << 10
	// MaxOpen bounds the texts of one answer that are open at once: those that began and have not ended.
	MaxOpen = 4096
)

// Refusal ends an answer: a guard refused it, or it cannot be read and a guard must see it.
type Refusal struct{ Fired Fired }

func (*Refusal) Error() string { return "guards: the answer is refused" }

// Answer looks at one answer. It is given the events of a stream as they come, or the whole body, and gives
// back what may go to the caller. An event that was not changed keeps its bytes. It is not safe for more than
// one goroutine.
type Answer struct {
	set Set
	// Everything says that the answer is of a door that Huginn translates: every string there is text, but
	// those that a client needs as they are.
	Everything bool
	// hold keeps all back until the end. watch keeps nothing back: the guards only flag.
	hold, watch bool
	blocker     string // the guard that an unreadable answer is refused for
	queue       []*event
	lanes       map[string]*lane
	open        branch // the lanes that have not ended
	places      branch // the same by their place in the answer, without the id of the item
	opened      int    // how many are open
	// scouts are those of all guards, place says which is which, and path is what they walk with.
	scouts []*scout
	place  map[*scout]int
	path   path
	// waiting are the lanes that grew and were not looked at since; moved are those of which something was sent.
	waiting, moved []*lane
	// gone is how many events have left the queue, and newest the number of the newest one that holds text.
	gone, newest int
	size         int // of all texts that are watched
	held         int
	fired        []Fired
	closing      bool // End was called
	blind        bool // too long to watch
	late         bool // the time was over before the guards that flag were done
	kept         int  // the characters of a text that wait for what follows
	// await keeps the last piece and what closes the answer back until End: a model guard has to see it whole.
	await bool
	// said is every text of the answer as the provider wrote it, for the model guards.
	judging bool
	order   []string
	said    map[string]*heard
	total   int
	// compared is how many bytes hearWhole has gone through.
	compared int
}

type event struct {
	raw, data []byte
	fields    []field
	settled   int // how many of the fields are known to be ready
}

// lane is a text that comes in pieces.
type lane struct {
	// body holds, from the byte at, what was not sent yet and some of what was; that text starts at base. looked
	// is how much of it was there at the last look.
	body                strings.Builder
	at, looked          int
	base, sent, marked  int
	touched             bool // by the present event
	edits               []edit
	args, ended, judged bool
	// trails says where each scout is, from the first look to the last. All have read the text up to the place read.
	trails []trail
	read   int
	// out, once set, is what stands for all of the arguments: the first piece gets it.
	out   *string
	given bool
}

func (l *lane) text() string { return l.body.String()[l.at:] }

// drop forgets the first n bytes of the text. What is left is copied only when it is the smaller part.
func (l *lane) drop(n int) {
	l.at, l.base, l.looked, l.judged = l.at+n, l.base+n, max(l.looked-n, 0), false
	if l.at > l.body.Len()/2 {
		rest := l.text()
		step(len(rest))
		l.body.Reset()
		l.body.WriteString(rest)
		l.at = 0
	}
}

// due tells whether enough of the text is new to look at all of it.
func (l *lane) due() bool {
	n := l.body.Len() - l.at
	return l.args || n <= lookAlways || n-l.looked >= n/4
}

// NewAnswer looks at an answer with the output guards of a set, which must not be empty.
func NewAnswer(set Set) *Answer {
	a := &Answer{set: set, lanes: map[string]*lane{}, newest: -1, watch: true}
	chunked, long := true, false
	for _, g := range set {
		if len(g.Detectors) > 0 {
			a.kept = Kept
		}
		a.judging = a.judging || g.Model != nil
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
	if !a.hold {
		a.place = map[*scout]int{}
		for _, g := range set {
			for _, s := range slices.Concat(g.scouts, scoutsOf(g.patterns)) {
				if _, there := a.place[s]; s != nil && !there {
					a.place[s] = len(a.scouts)
					a.scouts = append(a.scouts, s)
				}
			}
		}
	}
	return a
}

// Holds tells whether nothing may be sent before the end.
func (a *Answer) Holds() bool { return a.hold }

// Held is the bytes of the events that are kept back.
func (a *Answer) Held() int { return a.held }

// heard is one text of an answer. base is how many bytes of its beginning are kept no longer.
type heard struct {
	text []byte
	base int
}

// keptHeard is how much of one text stays at least: more than can be judged at once, so that what is dropped
// without having been judged is too much to judge anyway.
const keptHeard = (maxPieces + 1) * MaxJudged * utf8.UTFMax

// mostCompared is how often what was heard may be gone through to know a repeated text again.
const mostCompared = 16

// Total is how many characters of the answer were heard. It counts only where a model guard is in the set.
func (a *Answer) Total() int { return a.total }

// Judged is how far a model guard has judged each text of an answer.
type Judged map[string]int

// Unjudged gives what a model guard has to judge now, one string for each text: all of the answer where one
// request holds it, else every text from what was judged of it, with Context characters before, to its end. An
// answer of one text gets at least the last MaxJudged characters. done is how far this brings the guard; lost
// says that a part was dropped before it was judged.
func (a *Answer) Unjudged(judged Judged) (texts []string, done Judged, lost bool) {
	done = Judged{}
	size := 0
	for _, name := range a.order {
		h := a.said[name]
		done[name] = h.base + len(h.text)
		size += utf8.RuneCount(h.text)
		lost = lost || judged[name] < h.base
	}
	for _, name := range a.order {
		h := a.said[name]
		if size <= MaxJudged {
			texts = append(texts, string(h.text))
			continue
		}
		if done[name] == judged[name] {
			continue
		}
		from := back(h.text, max(judged[name]-h.base, 0), Context)
		if len(a.order) == 1 {
			from = min(from, back(h.text, len(h.text), MaxJudged))
		}
		texts = append(texts, string(h.text[from:]))
	}
	return texts, done, lost
}

// back is the place n characters before at.
func back(text []byte, at, n int) int {
	for ; n > 0 && at > 0; n-- {
		_, size := utf8.DecodeLastRune(text[:at])
		at -= size
	}
	return at
}

func (a *Answer) hear(name, text string) {
	if !a.judging || text == "" {
		return
	}
	if a.said == nil {
		a.said = map[string]*heard{}
	}
	h := a.said[name]
	if h == nil {
		h = &heard{}
		a.said[name], a.order = h, append(a.order, name)
	}
	a.total += utf8.RuneCountInString(text)
	h.text = append(h.text, text...)
	if len(h.text) > 2*keptHeard {
		cut := len(h.text) - keptHeard
		for !utf8.RuneStart(h.text[cut]) {
			cut++
		}
		h.text, h.base = bytes.Clone(h.text[cut:]), h.base+cut
	}
}

// hearWhole takes a text that an event of a stream brings outside the pieces. One that only repeats what was
// heard is not heard again, as far as the comparing stays in proportion to the answer. Past that it is heard
// twice, which leaves nothing out.
func (a *Answer) hearWhole(text string) {
	if !a.judging || text == "" {
		return
	}
	for _, h := range a.said {
		if a.compared > mostCompared*(a.total+keptHeard) {
			break
		}
		step(len(h.text))
		a.compared += len(h.text)
		if bytes.Contains(h.text, []byte(text)) {
			return
		}
	}
	a.hear("w"+strconv.Itoa(len(a.order)), text)
}

// Fired are the guards that found something, so far.
func (a *Answer) Fired() []Fired { return a.fired }

func (a *Answer) record(list []Fired) {
	for _, f := range list {
		if !slices.Contains(a.fired, f) {
			a.fired = append(a.fired, f)
		}
	}
}

// Unreadable is what becomes of an answer whose text cannot be read.
func (a *Answer) Unreadable() error { return a.unseen(NotReadable) }

// unseen is what becomes of an answer that the guards cannot look at for a reason.
func (a *Answer) unseen(reason string) error {
	a.record(a.set.unseen(reason))
	if a.watch {
		return nil
	}
	f := Fired{Guard: a.blocker, Stage: Output, Action: Refuse, Reason: reason}
	a.record([]Fired{f})
	return &Refusal{f}
}

// ended says what a look that was just taken is worth: nothing, once the guards are stopped. When their time was
// over and all of them only flag, the answer goes on without them, and a model guard still judges it.
func (a *Answer) ended() error {
	i := slices.IndexFunc(a.set, Guard.stopped)
	if i < 0 {
		return nil
	}
	if !errors.Is(context.Cause(a.set[i].until), ErrTime) {
		return ErrStopped
	}
	fired, refused := a.set.Late()
	a.record(fired)
	if refused != nil {
		return &Refusal{*refused}
	}
	a.late = true
	var rest Set
	for _, g := range a.set {
		if len(g.Detectors) == 0 {
			g.until = nil
			rest = append(rest, g)
		}
	}
	a.set, a.scouts = rest, nil
	return nil
}

// unfinished leaves a lane whose look was stopped to be looked at again.
func (a *Answer) unfinished(l *lane) error {
	l.judged = false
	a.waiting = append(a.waiting, l)
	return a.ended()
}

// Late tells whether the time was over before guards that flag had looked at all of the answer.
func (a *Answer) Late() bool { return a.late }

// Rest looks at what came since the last look, for an answer that is cut before its end. Nothing more is sent,
// so only what the guards find counts.
func (a *Answer) Rest(ctx context.Context) {
	if a.hold {
		return
	}
	a.set = a.set.Until(ctx)
	for _, l := range a.waiting {
		if a.look(l) != nil {
			return
		}
	}
}

// Plain looks at a whole body.
func (a *Answer) Plain(body []byte) ([]byte, error) {
	r, err := readFields(body, false, a.Everything)
	if err != nil {
		return body, a.Unreadable()
	}
	for i, f := range r.fields {
		if f.form != probs {
			a.hear(strconv.Itoa(i), f.text) // of a whole body every text stands alone
		}
	}
	e := &event{raw: body, data: body, fields: r.fields}
	out, err := a.rewrite(e)
	if err != nil || a.watch {
		return body, err
	}
	return out, nil
}

// Push takes what arrived, usually one event, and gives the events that may be sent now.
func (a *Answer) Push(chunk []byte) (out [][]byte, err error) {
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

func (a *Answer) push(ev driver.Event) ([][]byte, error) {
	if err := a.ended(); err != nil {
		return nil, err
	}
	e := &event{raw: ev.Raw}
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
	if a.opened > MaxOpen {
		if err := a.unseen(TooManyTexts); err != nil {
			return nil, err
		}
		a.giveUp() // of an answer that is only watched nothing waits
		return [][]byte{e.raw}, nil
	}
	if r != nil && !a.close(r.ended) && r.endedPlace != "" {
		endAll(&a.places, r.endedPlace, a.end)
	}
	if last {
		a.close([]string{""})
	}
	if slices.ContainsFunc(e.fields, func(f field) bool { return f.lane != "" && f.text != "" }) {
		a.newest = a.gone + len(a.queue)
	}
	a.queue = append(a.queue, e)
	a.held += len(e.raw)
	for _, l := range touched {
		l.touched = false
		switch {
		case a.hold:
		case !l.due():
			a.waiting = append(a.waiting, l)
		default:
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
func (a *Answer) End() ([][]byte, error) {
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

// feed adds the pieces of an event to their lanes. It ends early once too many are open.
func (a *Answer) feed(e *event) (touched []*lane) {
	for i := range e.fields {
		f := &e.fields[i]
		if f.lane == "" {
			if f.form != probs {
				a.hearWhole(f.text)
			}
			continue
		}
		l := a.lanes[f.lane]
		if l == nil {
			l = &lane{args: f.form == argsText}
			a.lanes[f.lane] = l
			a.open.add(f.lane, l)
			if f.place != "" {
				a.places.add(f.place, l)
			}
			if a.opened++; a.opened > MaxOpen {
				return nil
			}
		}
		a.hear(f.lane, f.text)
		size := l.base - l.at // where body starts
		f.from = size + l.body.Len()
		step(len(f.text))
		l.body.WriteString(f.text)
		a.size += len(f.text)
		f.to, l.judged = size+l.body.Len(), false
		if !l.touched {
			l.touched = true
			touched = append(touched, l)
		}
	}
	return touched
}

// close ends the lanes whose name begins with one of the prefixes, each of which is empty or ends with a slash. It
// tells whether there were any.
func (a *Answer) close(prefixes []string) bool {
	before := a.opened
	for _, p := range prefixes {
		endAll(&a.open, p, a.end)
		if p == "" {
			a.places = branch{}
		}
	}
	return a.opened < before
}

func (a *Answer) end(l *lane) {
	if !l.ended {
		l.ended, l.judged = true, false
		a.opened--
	}
}

// endAll ends the lanes of a branch whose names begin with a prefix, and forgets them.
func endAll(b *branch, prefix string, end func(*lane)) {
	if b = b.at(prefix, false); b != nil {
		b.each(end)
		*b = branch{}
	}
}

// branch holds lanes by the parts of their names, so that those with one beginning are found without the others.
type branch struct {
	lanes []*lane
	next  map[string]*branch
}

// mostParts is into how many parts a name is taken apart at most; what is left is one part. A text whose end is
// named past that ends with the answer, so more is kept back and not less.
const mostParts = 32

// at gives the branch of a name, and with grow makes it.
func (b *branch) at(name string, grow bool) *branch {
	for n := 1; name != ""; n++ {
		step(1)
		part, rest, more := strings.Cut(name, "/")
		if more {
			part += "/"
		}
		if n == mostParts {
			part, rest = name, ""
		}
		to := b.next[part]
		if to == nil {
			if !grow {
				return nil
			}
			if b.next == nil {
				b.next = map[string]*branch{}
			}
			to = &branch{}
			b.next[part] = to
		}
		b, name = to, rest
	}
	return b
}

func (b *branch) add(name string, l *lane) {
	b = b.at(name, true)
	b.lanes = append(b.lanes, l)
}

func (b *branch) each(f func(*lane)) {
	step(1)
	for _, l := range b.lanes {
		step(1)
		f(l)
	}
	for _, to := range b.next {
		to.each(f)
	}
}

// cut is the place in a lane up to which a find can no longer change: all but the last Kept characters.
func (l *lane) cut(kept int) int {
	text := l.text()
	at := len(text)
	if l.ended {
		return l.base + at
	}
	for n := 0; n < kept && at > 0; n++ {
		_, size := utf8.DecodeLastRuneInString(text[:at])
		at -= size
	}
	return l.base + at
}

// look runs the guards on what a lane holds. Arguments are looked at only whole.
func (a *Answer) look(l *lane) error {
	if l.judged || l.args && !l.ended {
		return nil
	}
	text := l.text()
	l.judged, l.looked = true, len(text)
	if l.args {
		if l.out != nil {
			return nil
		}
		res := a.set.Arguments(text)
		if a.set.stopped() {
			return a.unfinished(l)
		}
		a.record(res.Fired)
		if res.Refused != nil {
			return &Refusal{*res.Refused}
		}
		if res.Text != text {
			l.out = &res.Text
		}
		return nil
	}
	decided := l.cut(a.kept) - l.base
	if l.ended {
		decided++
	}
	j := a.set.judgeAfter(text, l.sent-l.base, decided, "", a.scouted(l, text))
	if a.set.stopped() {
		return a.unfinished(l)
	}
	if l.ended {
		l.trails = nil
	}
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

// scouted sends the scouts over what is new of a text and gives the question whether one of them saw nothing in
// all of it. What they do not read, since it is long or not whole characters, counts as if something ended with it;
// so does all of it when they are stopped on the way.
func (a *Answer) scouted(l *lane, text string) func(*scout) bool {
	if len(a.scouts) == 0 || l.trails == nil && l.ended {
		return nil
	}
	if l.trails == nil {
		l.trails = make([]trail, len(a.scouts))
	}
	end := l.base + len(text)
	fresh := text[min(max(l.read-l.base, 0), len(text)):]
	whole := l.read >= l.base && len(fresh) <= longestFollowed && utf8.ValidString(fresh)
	for i := range l.trails {
		if whole = whole && !a.set.stopped(); !whole {
			break
		}
		a.scouts[i].follow(&l.trails[i], fresh, l.read, &a.path)
	}
	if !whole {
		for i := range l.trails {
			l.trails[i] = trail{last: end}
		}
	}
	l.read = end
	return func(s *scout) bool { return s != nil && l.trails[a.place[s]].last <= l.base }
}

// release gives the events at the head of the queue whose every piece is settled. With all, nothing waits.
func (a *Answer) release(all bool) (out [][]byte, err error) {
	free := len(a.queue)
	if a.await && !a.closing {
		free = a.lastPiece()
	}
	looked := a.hold || a.watch
	for ; len(a.queue) > 0; free-- {
		e := a.queue[0]
		if !all && (free <= 0 || !a.ready(e)) {
			break
		}
		// Nothing leaves while a text waits for a look, so a refusal keeps back what it always did.
		if !looked {
			for _, l := range a.waiting {
				if err := a.look(l); err != nil {
					return nil, err
				}
			}
			a.waiting, looked = a.waiting[:0], true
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
		a.gone++
		a.held -= len(e.raw)
		out = append(out, raw)
	}
	if !a.hold && !a.watch {
		a.trim()
	}
	return out, nil
}

// lastPiece is the place in the queue of the newest event that holds text. Without one nothing need wait.
func (a *Answer) lastPiece() int {
	if a.newest >= a.gone {
		return a.newest - a.gone
	}
	return len(a.queue)
}

func (a *Answer) ready(e *event) bool {
	// A held answer is released only at its end.
	if a.hold {
		return a.closing
	}
	// What is ready stays so.
	for ; e.settled < len(e.fields); e.settled++ {
		step(1)
		f := &e.fields[e.settled]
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
func (a *Answer) trim() {
	for _, l := range a.moved {
		at := l.sent - l.base
		if l.args || at <= 0 {
			continue
		}
		text := l.text()
		for n := 0; n < lookBack && at > 0; n++ {
			_, size := utf8.DecodeLastRuneInString(text[:at])
			at -= size
		}
		if at > 0 {
			l.drop(at)
		}
	}
	a.moved = a.moved[:0]
}

// watched records what the whole texts of an event hold, for guards that only flag.
func (a *Answer) watched(e *event) {
	for i := range e.fields {
		if f := &e.fields[i]; f.lane == "" {
			_, _ = a.value(f) // a flag never refuses
		}
	}
}

// bound gives up looking at an answer that only flags watch, once it is too long to keep.
func (a *Answer) bound() {
	if a.size > MaxHeld {
		a.record(a.set.Unreadable())
		a.giveUp()
	}
}

func (a *Answer) giveUp() {
	a.lanes, a.waiting, a.blind = map[string]*lane{}, nil, true
	a.open, a.places, a.opened = branch{}, branch{}, 0
}

// Whole bounds the bytes that a look goes through whole, besides the last few hundred characters of a text: all of
// an answer that is held or only watched, else what is kept back, which is much when it waits behind another text.
func (a *Answer) Whole() int {
	if a.hold || a.watch {
		return a.size
	}
	return a.held
}

// rewrite gives an event, or a body, with the text as the guards leave it.
func (a *Answer) rewrite(e *event) ([]byte, error) {
	var changes []driver.Change
	for i := range e.fields {
		v, err := a.value(&e.fields[i])
		if err != nil {
			return nil, err
		}
		if v != nil {
			changes = append(changes, driver.Change{Span: e.fields[i].span, Value: v})
		}
	}
	if len(changes) == 0 {
		return e.raw, nil
	}
	step(len(e.data))
	data := driver.SpliceAll(e.data, changes)
	if bytes.Equal(e.data, e.raw) {
		return data, nil
	}
	return driver.ReplaceData(e.raw, data), nil
}

// value is what takes the place of a field, or nil when it stays.
func (a *Answer) value(f *field) ([]byte, error) {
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
	if a.set.stopped() {
		return nil, a.ended()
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

func (a *Answer) piece(f *field) ([]byte, error) {
	l := a.lanes[f.lane]
	if err := a.look(l); err != nil {
		return nil, err
	}
	if f.to > l.sent {
		l.sent = f.to
		a.moved = append(a.moved, l)
	}
	var out string
	switch {
	case !l.args:
		out = slice(l.text(), l.base, l.edits, f.from-l.base, f.to-l.base, &l.marked)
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

// Blocks tells whether a guard of this answer masks or refuses.
func (a *Answer) Blocks() bool { return !a.watch }
