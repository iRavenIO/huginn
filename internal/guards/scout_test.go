package guards

import (
	"encoding/json"
	"math/rand/v2"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/detect"
)

// written are the forms in which detect reads a character of ASCII: as it is, in full width, as an escape, a digit
// of another script, and other signs for the space, the hyphen and the end of a line.
func written(r *rand.Rand, c rune) string {
	forms := []string{string(c), string(c), string(c), string(c)}
	if c > ' ' {
		forms = append(forms, string(c+0xFEE0))
	}
	switch {
	case unicode.IsDigit(c):
		forms = append(forms, string(0x0660+c-'0'), string(0x06F0+c-'0'), string(0x0966+c-'0'), string(0x1D7CE+c-'0'))
	case c == ' ':
		forms = append(forms, "\t", "\u00a0", "\u2009", "\u3000", `\t`, "%20", "  ")
	case c == '-':
		forms = append(forms, "\u2013", "\u2212", "%2D")
	case c == '@':
		forms = append(forms, "%40", `\u0040`)
	case c == 's', c == 'S':
		forms = append(forms, "ſ", "S")
	case c == 'k':
		forms = append(forms, "K", "\u212a")
	}
	out := forms[r.IntN(len(forms))]
	if r.IntN(12) == 0 {
		out += []string{"\u200b", "\u00ad", "\u200e"}[r.IntN(3)]
	}
	return out
}

var scouted = []string{"ann@example.com", "\"a b\"@b.co", "+49 30 1234567", "(030) 123-4567", "0049.30.1234567", "555 123 4567", "4111 1111 1111 1111",
	"4111111111111111", "DE89 3704 0044 0532 0130 00", "gb82west12345698765432", "NO9386011117947", "192.168.1.1", "fe80::1%eth0", "2001:db8::ff00:42:8329",
	"::1", "::ffff:1.2.3.4", "secret", "blue heron", "k-9 unit", "\u03b9ota", "\u0345ota", "20 % off", "no 5", "日本", "xxy", "KEY-1234", "ab", "foo", "bar", "baz", "qux", "2025-01-15 10:30", "1,234,567", "12:30:15", "10:20"}

// A detector that finds something in any window of a text would have been run on it: its scout saw something that
// ends after the beginning of the window. The scouts read the text in pieces, as they do in a stream.
func TestScout_MissesNothing(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 6))
	const list = `["Secret","blue  heron","K-9 unit","ιota","20 % off","ſub","no 5","日本","S","\u200b foo","\ufeff bar","baz \u200b","\u00ad\u3000 qu\u200bx \u200e\n"]`
	names := slices.DeleteFunc(detectNames(t), func(n string) bool { return n == detect.Regex || n == detect.MaxChars })
	require.Nil(t, scoutOf(detect.MaxChars, nil), "whether a text is too long nothing in it tells")
	detectors, scouts := map[string]detect.Detector{}, map[string]*scout{}
	for _, name := range names {
		config := `{}`
		if name == detect.Words {
			config = `{"words":` + list + `}`
		}
		var err error
		detectors[name], err = detect.New(name, []byte(config))
		require.NoError(t, err)
		scouts[name] = scoutOf(name, json.RawMessage(list))
		require.NotNil(t, scouts[name], "%s is a detector without a scout: it is run for every event", name)
	}
	finds, quiet := map[string]int{}, map[string]int{}
	for range 6000 {
		var b strings.Builder
		for range 1 + r.IntN(4) {
			for _, c := range scouted[r.IntN(len(scouted))] {
				if c < utf8.RuneSelf {
					b.WriteString(written(r, c))
				} else {
					b.WriteRune(c)
				}
			}
			b.WriteString([]string{"", " ", ", ", "\n", "x", "9", " plain words ", ".", "-"}[r.IntN(9)])
		}
		text := b.String()
		for _, name := range names {
			missesNothing(t, r, scouts[name], text, func(window string) bool { return len(detect.Find(window, detectors[name])) > 0 }, func(found bool) {
				if found {
					finds[name]++
				} else {
					quiet[name]++
				}
			})
		}
	}
	for _, name := range names {
		require.Greater(t, finds[name], 500, name)
		require.Greater(t, quiet[name], 500, name)
	}
}

// missesNothing goes over a text in pieces, and after each looks at a window from some place to there.
func missesNothing(t *testing.T, r *rand.Rand, s *scout, text string, find func(string) bool, tell func(found bool)) {
	t.Helper()
	var tr trail
	var p path
	base := 0
	for at := 0; at < len(text); {
		to := min(at+1+r.IntN(9), len(text))
		for to < len(text) && !utf8.RuneStart(text[to]) {
			to++
		}
		s.follow(&tr, text[at:to], at, &p)
		at = to
		if r.IntN(3) == 0 {
			for base = min(base+r.IntN(12), at); base < at && !utf8.RuneStart(text[base]); {
				base++
			}
		}
		if tr.last > base {
			tell(true)
			continue
		}
		require.False(t, find(text[base:at]), "%q of %q", text[base:at], text)
		tell(false)
	}
}

func TestScout_PatternsMissNothing(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 8))
	pieces := []string{"a", "b", "ab", "x", "xx", "y", " ", "\n", "é", "É", "KEY-", "1", "234", "日", "\u212a", "k", "[", "]"}
	seen, quiet := 0, 0
	for _, pattern := range []string{`x+y|xb`, `^ab`, `ab$`, `(?m)^a.b$`, `\bab\b`, `\Bab\B`, `\Qa.b`, `(?i)key-\d{2,4}`, `(a)(b)?x`, `[^a]x{3,5}`, `(?s)y.+y`,
		`é+`, `\Aab|xy\z`, `(?:ab|ba)+x`, `KEY-[0-9]{4,12}`, `y.*?1`, `(?U)x+1`} {
		p, err := compilePattern(pattern)
		require.NoError(t, err)
		require.NotNil(t, p.scout, pattern)
		for range 1500 {
			var b strings.Builder
			for range 1 + r.IntN(25) {
				b.WriteString(pieces[r.IntN(len(pieces))])
			}
			missesNothing(t, r, p.scout, b.String(), func(window string) bool {
				c := &counted{text: window, limit: 1 << 30}
				return len(p.all(c, nil)) > 0
			}, func(found bool) {
				if found {
					seen++
				} else {
					quiet++
				}
			})
		}
	}
	require.Greater(t, seen, 1000)
	require.Greater(t, quiet, 1000)
	for _, always := range []string{`\b|x`, `$|ab`, `[a-z]{900}(?:ab){700}`} {
		p, err := compilePattern(always)
		require.NoError(t, err)
		require.Nil(t, p.scout, "%s is run for every event", always)
	}
}

// edges are what a pasted list may hold around and inside a word: nothing, characters that are not seen, spaces and
// ends of lines of every kind, combining marks, and signs.
var edges = []string{"", "", "", "", "\u200b", "\ufeff", "\u00ad", "\u200e", "\u2060", " ", "  ", "\t", "\u00a0", "\u2009", "\u3000", "\u2028", "\u0085",
	"\r\n", "\u0301", "\u0345", "\u20dd", "-", "\u2013", ".", "\uff0e", "\\", "%", "_"}

var insides = []string{"f", "O", "o", "k", "K", "\u212a", "s", "ſ", "ß", "ẞ", "é", "e", "É", "ι", "Σ", "ς", "σ", "ａ", "Ａ", "a", "日", "ب", "1", "٣", "３", "Ⅷ", "ⓐ", "ǅ", "ŉ", "İ", "ı"}

// randomWord is a word as somebody may have pasted it.
func randomWord(r *rand.Rand) string {
	edge := func() string { return edges[r.IntN(len(edges))] }
	out := edge() + edge() + edge()
	for range 1 + r.IntN(4) {
		out += insides[r.IntN(len(insides))]
		if r.IntN(3) == 0 {
			out += edge() + edge()
		}
	}
	return out + edge() + edge() + edge()
}

// rewritten is a word as an answer may write it: other cases, other spaces, with and without what is not seen.
func rewritten(r *rand.Rand, word string) string {
	var b strings.Builder
	for _, c := range word {
		switch r.IntN(4) {
		case 0:
			c = unicode.ToUpper(c)
		case 1:
			c = unicode.ToLower(c)
		case 2:
			c = unicode.SimpleFold(c)
		}
		switch {
		case unicode.Is(unicode.Cf, c):
			if r.IntN(2) == 0 {
				continue
			}
		case unicode.IsSpace(c):
			b.WriteString([]string{" ", "\t", "\u00a0", "\n", "  "}[r.IntN(5)])
			continue
		}
		b.WriteRune(c)
		if r.IntN(10) == 0 {
			b.WriteString("\u200b")
		}
	}
	return b.String()
}

// The same for lists of words and for patterns that hold any of this.
func TestScout_AnyWordMissesNothing(t *testing.T) {
	r := rand.New(rand.NewPCG(9, 10))
	seen, quiet, empty := 0, 0, 0
	tell := func(found bool) {
		if found {
			seen++
		} else {
			quiet++
		}
	}
	for range 6000 {
		words := []string{randomWord(r), randomWord(r)}
		var b strings.Builder
		for range 3 {
			w := words[r.IntN(2)]
			switch r.IntN(4) {
			case 0:
			case 1: // as detect reads it
				w = strings.TrimSpace(strings.Map(func(c rune) rune {
					if unicode.Is(unicode.Cf, c) {
						return -1
					}
					return c
				}, w))
			default:
				w = rewritten(r, w)
			}
			b.WriteString([]string{"", " ", "x", ", ", "plain "}[r.IntN(5)] + w)
		}
		text := b.String()
		list, err := json.Marshal(words)
		require.NoError(t, err)
		if d, err := detect.New(detect.Words, []byte(`{"words":`+string(list)+`}`)); err != nil {
			empty++ // nothing is left of a word
		} else if s := scoutOf(detect.Words, list); s != nil {
			missesNothing(t, r, s, text, func(window string) bool { return len(detect.Find(window, d)) > 0 }, tell)
		}
		p, err := compilePattern([]string{"", "(?i)", `\b`, "^"}[r.IntN(4)] + regexp.QuoteMeta(words[0]) + []string{"", "+", "$"}[r.IntN(3)])
		require.NoError(t, err)
		if p.scout != nil && !p.first.MatchString("") {
			missesNothing(t, r, p.scout, text, func(window string) bool {
				return len(p.all(&counted{text: window, limit: 1 << 30}, nil)) > 0
			}, tell)
		}
	}
	require.Greater(t, seen, 5000)
	require.Greater(t, quiet, 5000)
	require.Less(t, empty, 1000)
}

// A word is read like detect reads it, whichever character stands before it, in it or after it.
func TestScout_EveryCharacterOfAWord(t *testing.T) {
	found := 0
	for c := rune(1); c <= unicode.MaxRune; c++ {
		// All of the classes that are read in a way of their own, and of the others some.
		every := rune(499)
		switch {
		case c < 0x100, c >= 0xFF00 && c < 0xFFF0, unicode.In(c, unicode.Cf, unicode.White_Space, unicode.Pd):
			every = 1
		case unicode.In(c, unicode.Nd, unicode.M), unicode.SimpleFold(c) != c:
			every = 11
		}
		if c%every != 0 || !utf8.ValidRune(c) {
			continue
		}
		x := string(c)
		for _, word := range []string{x + "k", x + " k", "k" + x, "k " + x, "k" + x + "k", "k " + x + "k"} {
			list, err := json.Marshal([]string{word})
			require.NoError(t, err)
			d, err := detect.New(detect.Words, []byte(`{"words":`+string(list)+`}`))
			require.NoError(t, err)
			s := scoutOf(detect.Words, list)
			for _, text := range []string{"k", "kk", "k k", word, strings.ToUpper(word), strings.ToLower(word)} {
				if len(detect.Find(text, d)) == 0 {
					continue
				}
				found++
				var tr trail
				s.follow(&tr, text, 0, &path{})
				if tr.last == 0 {
					t.Fatalf("the word %+q in %+q", word, text)
				}
			}
		}
	}
	require.Greater(t, found, 10_000)
}

// Every character that detect reads as a digit, a space, a hyphen, a dot or nothing is one for the scouts too.
func TestScout_EveryCharacter(t *testing.T) {
	if len(built) == 0 {
		t.Fatal("no scouts")
	}
	find := func(name, config string) func(string) bool {
		d, err := detect.New(name, []byte(config))
		require.NoError(t, err)
		return func(text string) bool { return len(detect.Find(text, d)) > 0 }
	}
	const list = `["kk","k k","k-k","k.k","k0k","kak","k@k"]`
	inWords := find(detect.Words, `{"words":`+list+`}`)
	wordScout := scoutOf(detect.Words, json.RawMessage(list))
	require.NotNil(t, wordScout)
	texts := []struct{ name, before, after string }{
		{detect.Email, "a", "b.co"}, {detect.Phone, "030 12", "34567"}, {detect.Phone, "030123456", ""}, {detect.Card, "4111 1111 11", "11 1111"},
		{detect.IBAN, "DE89 3704", "0044 0532 0130 00"}, {detect.IBAN, "D", "89370400440532013000"}, {detect.IPAddress, "192.168", "1.1"},
		{detect.IPAddress, "2001:db8", ":1"}, {detect.IPAddress, "192.168.1.", ""},
	}
	saw := func(s *scout, text string) bool {
		var tr trail
		s.follow(&tr, text, 0, &path{})
		return tr.last > 0
	}
	finds := map[string]func(string) bool{}
	for _, x := range texts {
		finds[x.name] = find(x.name, `{}`)
	}
	found := 0
	for c := rune(1); c <= unicode.MaxRune; c++ {
		// The others are read as they are: letters and signs of which one stands for all.
		if c > 0x3100 && c < 0xF900 && c%97 != 0 || c > 0x20000 && c%9973 != 0 || !utf8.ValidRune(c) {
			continue
		}
		if text := "k" + string(c) + "k"; inWords(text) {
			found++
			require.True(t, saw(wordScout, text), "%U", c)
		}
		for _, x := range texts {
			if text := x.before + string(c) + x.after; finds[x.name](text) {
				found++
				require.True(t, saw(built[x.name], text), "%s %U", x.name, c)
			}
		}
	}
	require.Greater(t, found, 5000)
}
