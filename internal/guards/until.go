package guards

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/detect"
)

// One text with twenty patterns can take minutes, and detect.Search cannot be stopped. So the patterns are run
// here, by the same steps and with the same budget: TestSearch_SameAsDetect holds the two together. The other
// detectors read a text once and are stopped between two of them.

var (
	// ErrTime is the cause of a context that ends because the guards used up their time.
	ErrTime = errors.New("guards: out of time")
	// ErrStopped says that an answer was not looked at to its end, because the caller left or the call is over.
	ErrStopped = errors.New("guards: stopped")
)

// Until gives the guard an end: once ctx is done its looks stop, and what they say then has no meaning. Whoever
// calls it asks ctx after each look.
func (g Guard) Until(ctx context.Context) Guard {
	g.until = ctx
	return g
}

// Until gives every guard of the set the same end.
func (s Set) Until(ctx context.Context) Set {
	out := make(Set, len(s))
	for i, g := range s {
		out[i] = g.Until(ctx)
	}
	return out
}

func (g Guard) stopped() bool { return g.until != nil && g.until.Err() != nil }

func (s Set) stopped() bool { return slices.ContainsFunc(s, Guard.stopped) }

// Late is what becomes of a text that the pattern guards of a set did not finish in their time: refused for the
// first that masks or refuses. Those that only flag let it go, and say that they have not seen it.
func (s Set) Late() (fired []Fired, refused *Fired) {
	for _, g := range s {
		switch {
		case len(g.Detectors) == 0:
		case g.Action == Flag:
			fired = append(fired, Fired{Guard: g.ID, Stage: g.Stage, Action: Flag, Reason: NotInTime})
		case refused == nil:
			refused = &Fired{Guard: g.ID, Stage: g.Stage, Action: Refuse, Reason: NotInTime}
		}
	}
	if refused != nil {
		fired = append(fired, *refused)
	}
	return fired, refused
}

// passes is how often a detector goes through a text at least: a list of patterns once for each.
func (g Guard) passes(d detect.Detector) int {
	if d.Name() == detect.Regex {
		return len(g.patterns)
	}
	return 1
}

func (g Guard) search(text string, d detect.Detector) ([]detect.Span, bool) {
	if d.Name() != detect.Regex || text == "" {
		return detect.Search(text, d)
	}
	var stop <-chan struct{}
	if g.until != nil {
		stop = g.until.Done()
	}
	limit := budgetPerRune*utf8.RuneCountInString(text) + budgetFloor
	var spans []detect.Span
	spent := false
	for _, p := range g.patterns {
		c := &counted{stop: stop, text: text, limit: limit}
		spans = p.all(c, spans)
		if c.stopped {
			return nil, false
		}
		spent = spent || c.spent
	}
	if spans = merge(spans); len(spans) == 0 {
		return nil, spent
	}
	return keepPlaceholders(text, spans), spent
}

// The budget of detect.
const (
	budgetPerRune = 16
	budgetFloor   = 4096
)

// pattern is compiled twice: first searches from the start of a text, later from a place inside it, where it
// takes in the character before. scout may be nil.
type pattern struct {
	first, later *regexp.Regexp
	scout        *scout
}

// compilePatterns reads the patterns of a detector. detect took them before.
func compilePatterns(raw json.RawMessage) (out []pattern, err error) {
	var list []string
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, err
	}
	for _, s := range list {
		p, err := compilePattern(s)
		if err != nil {
			return nil, err
		}
		// One that matches the empty text finds nothing.
		if !p.first.MatchString("") {
			out = append(out, p)
		}
	}
	return out, nil
}

func compilePattern(s string) (pattern, error) {
	first, err := regexp.Compile(s)
	if err != nil {
		return pattern{}, err
	}
	wrap := func(body string) (*regexp.Regexp, error) {
		return regexp.Compile(`\A(?s:.)(?s:.*?)(` + body + `)`)
	}
	later, err := wrap(s + `\E`)
	if err != nil {
		later, err = wrap(s)
	}
	return pattern{first, later, newScout(s)}, err
}

// counted hands out a text by characters until the budget is used up or the look has to stop.
type counted struct {
	stop           <-chan struct{}
	text           string
	at             int
	read, limit    int
	spent, stopped bool
}

func (c *counted) ReadRune() (rune, int, error) {
	if c.at >= len(c.text) {
		return 0, 0, io.EOF
	}
	if c.read >= c.limit {
		c.spent = true
		return 0, 0, io.EOF
	}
	select {
	case <-c.stop:
		c.stopped = true
		return 0, 0, io.EOF
	default:
	}
	r, size := utf8.DecodeRuneInString(c.text[c.at:])
	c.at += size
	c.read++
	return r, size, nil
}

func (p pattern) all(c *counted, out []detect.Span) []detect.Span {
	for pos := 0; pos < len(c.text); {
		from, re, group := 0, p.first, 0
		if pos > 0 {
			_, width := utf8.DecodeLastRuneInString(c.text[:pos])
			from, re, group = pos-width, p.later, 2
		}
		c.at = from
		m := re.FindReaderSubmatchIndex(c)
		switch {
		case c.stopped:
			return nil
		case c.spent:
			return append(out, detect.Span{Start: pos, End: len(c.text)})
		case m == nil:
			return out
		}
		start, end := from+m[group], from+m[group+1]
		if end > start {
			out = append(out, detect.Span{Start: start, End: end})
		}
		if end == pos {
			_, width := utf8.DecodeRuneInString(c.text[pos:])
			pos += width
		} else {
			pos = end
		}
	}
	return out
}

func merge(spans []detect.Span) []detect.Span {
	slices.SortFunc(spans, func(a, b detect.Span) int { return cmp.Compare(a.Start, b.Start) })
	out := spans[:0]
	for _, s := range spans {
		switch {
		case s.End <= s.Start:
		case len(out) > 0 && s.Start < out[len(out)-1].End:
			out[len(out)-1].End = max(out[len(out)-1].End, s.End)
		default:
			out = append(out, s)
		}
	}
	return out
}

// marked are the detectors whose mark is a placeholder. TestSearch_KnowsEveryDetector holds them to those of detect.
var marked = []string{detect.Email, detect.Phone, detect.Card, detect.IBAN, detect.IPAddress, detect.Words, detect.Regex, detect.MaxChars}

var placeholder = regexp.MustCompile(`\[(?:` + strings.Join(marked, "|") + `)\]`)

// HasPlaceholder tells whether a text holds what a guard or a mask of Saga left in the place of a find.
func HasPlaceholder(text string) bool { return placeholder.MatchString(text) }

// keepPlaceholders drops a find inside a placeholder and widens one that reaches into it.
func keepPlaceholders(text string, spans []detect.Span) []detect.Span {
	marks := placeholder.FindAllStringIndex(text, -1)
	if len(marks) == 0 {
		return spans
	}
	out := spans[:0]
	m := 0
	for _, s := range spans {
		for m < len(marks) && marks[m][1] <= s.Start {
			m++
		}
		if m < len(marks) && marks[m][0] <= s.Start && s.End <= marks[m][1] && (s.Start != marks[m][0] || s.End != marks[m][1]) {
			continue
		}
		if m < len(marks) && marks[m][0] < s.Start {
			s.Start = marks[m][0]
		}
		for k := m; k < len(marks) && marks[k][0] < s.End; k++ {
			s.End = max(s.End, marks[k][1])
		}
		out = append(out, s)
	}
	return merge(out)
}
