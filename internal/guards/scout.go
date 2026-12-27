package guards

import (
	"encoding/json"
	"regexp/syntax"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/detect"
)

// In a stream the guards look again at the last characters for each new event, and in ordinary text find nothing
// again and again. A scout goes over the new characters only, once, and tells where the last thing ended that may
// be a find or a part of one that no find is without. A detector is not run on a window that begins after it. A
// scout may be wrong in one way only, by a place where there is no find: then the detector runs, as without it. So
// the result is that of the detector, always. TestScout_MissesNothing holds the two together.

const (
	// mostSteps is how large the machine of a scout may be. A detector that needs a larger one has no scout.
	mostSteps = 2000
	// longestWords is how many characters the words of a list may have together for a scout.
	longestWords = 1000
	// longestFollowed is how long a piece may be that scouts read. A longer one is judged whole, which costs no more.
	longestFollowed = 4 * (lookBack + Kept)
)

// scout is a pattern that is matched character by character. It takes every ^, $ and \b as fulfilled, for the
// window of the look, and with it what they say, changes with every event.
type scout struct {
	prog  *syntax.Prog
	begin []uint32            // the steps that a match can begin with
	ascii [utf8.RuneSelf]bool // the characters that one of them takes
}

// trail is where a scout stands in one text.
type trail struct {
	on   []uint32 // the steps of the matches that have begun
	last int      // the place in the text where the last one ended
}

// path is what a scout needs while it walks. It is used again for every scout of an answer.
type path struct {
	next  []uint32
	seen  []uint32 // for each step the round in which it was reached
	round uint32
}

// newScout reads a pattern as regexp does. It gives nil when the pattern is too large, or fits the empty text as
// far as a scout can tell: such a detector is always run.
func newScout(pattern string) *scout {
	re, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return nil
	}
	prog, err := syntax.Compile(re.Simplify())
	if err != nil || len(prog.Inst) > mostSteps {
		return nil
	}
	s := &scout{prog: prog}
	var p path
	p.start(s)
	if s.reach(uint32(prog.Start), &p) {
		return nil
	}
	s.begin = p.next
	for r := range s.ascii {
		for _, at := range s.begin {
			s.ascii[r] = s.ascii[r] || prog.Inst[at].MatchRune(rune(r))
		}
	}
	return s
}

// start makes the path ready for one character.
func (p *path) start(s *scout) {
	if len(p.seen) < len(s.prog.Inst) {
		p.seen, p.round = make([]uint32, len(s.prog.Inst)), 0
	}
	if p.round++; p.round == 0 {
		clear(p.seen)
		p.round = 1
	}
	p.next = p.next[:0]
}

// reach adds the steps that wait for a character from a step on, and tells whether the match can end there.
func (s *scout) reach(at uint32, p *path) bool {
	if p.seen[at] == p.round {
		return false
	}
	p.seen[at] = p.round
	switch in := &s.prog.Inst[at]; in.Op {
	case syntax.InstMatch:
		return true
	case syntax.InstFail:
		return false
	case syntax.InstAlt, syntax.InstAltMatch:
		one, other := s.reach(in.Out, p), s.reach(in.Arg, p)
		return one || other
	case syntax.InstCapture, syntax.InstEmptyWidth, syntax.InstNop:
		return s.reach(in.Out, p)
	}
	p.next = append(p.next, at)
	return false
}

// follow reads what is new of a text, which begins at the given place.
func (s *scout) follow(t *trail, text string, from int, p *path) {
	for i, r := range text {
		step(1)
		if len(t.on) == 0 && r < utf8.RuneSelf && !s.ascii[r] {
			continue
		}
		step(len(t.on) + len(s.begin))
		p.start(s)
		ended := false
		for _, list := range [2][]uint32{t.on, s.begin} {
			for _, at := range list {
				if in := &s.prog.Inst[at]; in.MatchRune(r) && s.reach(in.Out, p) {
					ended = true
				}
			}
		}
		t.on = append(t.on[:0], p.next...)
		if ended {
			// A window that begins after this place holds only matches that begin after it.
			t.last, t.on = from+i+utf8.RuneLen(r), t.on[:0]
		}
	}
}

// The characters that the detectors of detect read as others, written for a scout: letters of full width, and every
// digit there is. An escape is not decoded: a find that holds one holds its first character.
const (
	escape   = `[%\\]`
	digit    = `\p{Nd}`
	unseen   = `\p{Cf}*`
	letter   = `[A-Za-z\x{FF21}-\x{FF3A}\x{FF41}-\x{FF5A}]`
	dot      = `[.\x{FF0E}]`
	colon    = `[:\x{FF1A}]`
	between  = `[^\pL\p{Nd},;:\n]*` // more than what may stand between the digits of a number
	digits   = `[\p{Nd}\p{Cf}]+`
	sixteens = `[\p{Nd}\p{Cf}A-Fa-f\x{FF21}-\x{FF26}\x{FF41}-\x{FF46}.\x{FF0E}]*`
)

// signs is, for each detector of detect, a pattern that every find of it holds.
var signs = map[string]string{
	detect.Email:     `[@\x{FF20}]|` + escape,
	detect.Phone:     `(?:` + digit + between + `){6}` + digit + `|` + escape,
	detect.Card:      `(?:` + digit + between + `){11}` + digit + `|` + escape,
	detect.IBAN:      letter + unseen + letter + between + digit + between + digit + `|` + escape,
	detect.IPAddress: digit + unseen + dot + digits + dot + digits + dot + unseen + digit + `|` + colon + sixteens + colon + `|` + escape,
}

// built are the scouts of signs.
var built = func() map[string]*scout {
	out := map[string]*scout{}
	for name, pattern := range signs {
		out[name] = newScout(pattern)
	}
	return out
}()

// scoutOf gives the scout of a detector, or nil: patterns have one each, and max_chars and what a newer detect
// brings have none.
func scoutOf(name string, words json.RawMessage) *scout {
	if name != detect.Words {
		return built[name]
	}
	var list []string
	if json.Unmarshal(words, &list) != nil {
		return nil
	}
	size, all := 0, []string{escape}
	for _, w := range list {
		size += utf8.RuneCountInString(w)
		if size > longestWords {
			return nil
		}
		all = append(all, wordSigns(w))
	}
	return newScout(strings.Join(all, "|"))
}

// wordSigns is a pattern that a word fits however it is written: letters in any case and width, and one
// character or more for a row of what is no letter and no digit.
func wordSigns(word string) string {
	var b strings.Builder
	gap := false
	// What is not seen goes first, as in detect: a space beside it at an end of the word is no part of the word.
	seen := strings.Map(func(r rune) rune {
		if unicode.Is(unicode.Cf, r) {
			return -1
		}
		return r
	}, word)
	for _, r := range strings.TrimSpace(seen) {
		r, isLetter := plain(r)
		if !unicode.IsDigit(r) && !isLetter {
			if !gap {
				b.WriteString(`[^\pL\p{Nd}]+`)
			}
			gap = true
			continue
		}
		gap = false
		switch {
		case unicode.IsDigit(r):
			b.WriteString(digit)
		case r < utf8.RuneSelf:
			b.WriteString(`(?i:[` + string(r) + string(r+0xFEE0) + `])`)
		default:
			b.WriteString(`(?i:` + string(r) + `)`)
		}
		b.WriteString(unseen)
	}
	return b.String()
}

func scoutsOf(patterns []pattern) (out []*scout) {
	for _, p := range patterns {
		out = append(out, p.scout)
	}
	return out
}

// plain gives a character in ordinary width, in ASCII where one of its cases is, and tells whether one of its cases
// is a letter.
func plain(r rune) (as rune, isLetter bool) {
	if r >= 0xFF01 && r <= 0xFF5E {
		r -= 0xFEE0
	}
	as, isLetter = r, unicode.IsLetter(r)
	for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
		isLetter = isLetter || unicode.IsLetter(f)
		if f < utf8.RuneSelf {
			as = f
		}
	}
	return as, isLetter
}
