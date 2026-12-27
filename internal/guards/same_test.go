package guards

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
)

// What texts are made of: finds, parts of finds, marks, parts of marks, and what a find may reach into.
var bits = []string{"a@b.co", "ann@example.com", "a@", "b.co", "@", "[email]", "[email", "email]", "[", "]", "[words]", "[regex]", "[phone]",
	"secret", "Blue  heron", "blue", " heron", "KEY-1234", "KEY-", "12", "+49 30 1234567", "4111 1111 1111 1111", "DE89370400440532013000",
	"192.168.1.1", "é", "日本", "\u200b", "\xff", "\n", " ", " ", " ", "x", "xx", "y", `\n`, `"`, "%40"}

var allKinds = []string{emails, words, codes, `{"detector":"phone"}`, `{"detector":"card"}`, `{"detector":"iban"}`, `{"detector":"ip_address"}`,
	`{"detector":"max_chars","max":60}`, `{"detector":"regex","patterns":["x+y|x"]}`, `{"detector":"regex","patterns":["mail\\]? ?","(?s)^.."]}`,
	`{"detector":"regex","patterns":["\\[email\\] \\[?[a-z]+","é+"]}`, `{"detector":"words","words":["email","a","日本"]}`}

func randomText(r *rand.Rand, most int) string {
	var b strings.Builder
	for range r.IntN(most + 1) {
		b.WriteString(bits[r.IntN(len(bits))])
	}
	return b.String()
}

func randomSet(t *testing.T, r *rand.Rand) Set {
	t.Helper()
	var list []domain.Guard
	for i := range 1 + r.IntN(3) {
		var kinds, names []string
		for range 1 + r.IntN(3) {
			k := allKinds[r.IntN(len(allKinds))]
			if name := strings.Split(k, `"`)[3]; !slices.Contains(names, name) {
				kinds, names = append(kinds, k), append(names, name)
			}
		}
		// Most mask: that is where the finds of one meet the marks of another.
		g := guard(fmt.Sprintf("grd_%d", i), []string{Mask, Mask, Mask, Mask, Flag, Refuse}[r.IntN(6)], strings.Join(kinds, ","))
		if r.IntN(3) == 0 {
			g.StreamMode = Hold
		}
		list = append(list, g)
	}
	return compiled(t, list...)
}

func sameEdits(t *testing.T, want []oldEdit, got []edit, text string) {
	t.Helper()
	require.Len(t, got, len(want), "%q", text)
	for i := range want {
		require.Equal(t, want[i], oldEdit(got[i]), "%q", text)
	}
}

// The guards give, byte for byte, what they gave before their work was made to grow with the text only.
func TestSameAsBefore_Text(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 1))
	masked, joined := 0, 0
	for round := range 6000 {
		most := 12
		if round%50 == 0 {
			most = 400
		}
		set, text := randomSet(t, r), randomText(r, most)
		require.Equal(t, oldSet(set).Look(text), set.Look(text), "%q", text)
		released, decided := r.IntN(len(text)+2)-1, r.IntN(len(text)+2)
		want, got := oldSet(set).judge(text, released, decided, ""), set.judge(text, released, decided, "")
		sameEdits(t, want.edits, got.edits, text)
		require.Equal(t, want.fired, got.fired, "%q", text)
		require.Equal(t, want.refused, got.refused, "%q", text)
		if len(got.edits) > 1 {
			masked++
		}
		if len(set) > 1 && len(got.edits) > 0 {
			joined++
		}
	}
	require.Greater(t, masked, 500)
	require.Greater(t, joined, 500)
	require.Equal(t, oldSet(nil).Look(""), Set(nil).Look(""))
}

func randomValue(r *rand.Rand, depth int) any {
	switch n := r.IntN(8); {
	case n < 2 && depth > 0:
		out := map[string]any{}
		for range r.IntN(12) {
			out[randomText(r, 3)] = randomValue(r, depth-1)
		}
		return out
	case n < 4 && depth > 0:
		out := []any{}
		for range r.IntN(5) {
			out = append(out, randomValue(r, depth-1))
		}
		return out
	case n == 4:
		return r.Uint64()
	case n == 5:
		return nil
	}
	return randomText(r, 6)
}

func TestSameAsBefore_Arguments(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 2))
	changed := 0
	for range 3000 {
		set := randomSet(t, r)
		b, err := json.Marshal(randomValue(r, 3))
		require.NoError(t, err)
		text := string(b)
		if r.IntN(20) == 0 {
			text = text[:r.IntN(len(text)+1)]
		}
		want := oldSet(set).Arguments(text)
		require.Equal(t, want, set.Arguments(text), "%q", text)
		if want.Text != text && want.Refused == nil {
			changed++
		}
	}
	require.Greater(t, changed, 300)

	// Many names with one mark, some of them with the _ that the mark would get.
	m := map[string]any{"[email]": 1, "[email]_": 2, "[email]___": 3, "a@b.co_": 4, "[email]____ secret": 5}
	for i := range 80 {
		m[fmt.Sprintf("a%d@b.co", i)] = i
	}
	b, err := json.Marshal(m)
	require.NoError(t, err)
	set := compiled(t, guard("grd_1", Mask, emails+","+words))
	require.Equal(t, oldSet(set).Arguments(string(b)), set.Arguments(string(b)))
}

// Past a hundred names with one mark the rows of _ would be longer than the text, so the others have a number.
// No value is lost, also where the number is taken.
func TestArguments_ManyNamesWithOneMark(t *testing.T) {
	m := map[string]any{"[email]_102": "taken"}
	for i := range 150 {
		m[fmt.Sprintf("a%d@b.co", i)] = i
	}
	b, err := json.Marshal(m)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal([]byte(compiled(t, guard("grd_1", Mask, emails)).Arguments(string(b)).Text), &out))
	require.Len(t, out, 151)
	require.Contains(t, out, "[email]"+strings.Repeat("_", 100))
	require.NotContains(t, out, "[email]"+strings.Repeat("_", 101))
	require.Contains(t, out, "[email]_101")
	require.Equal(t, "taken", out["[email]_102"])
	require.Contains(t, out, "[email]_103")
}

func TestSameAsBefore_Texts(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 3))
	for range 3000 {
		set := randomSet(t, r)
		var parts []driver.TextPart
		for i := range r.IntN(6) {
			parts = append(parts, driver.TextPart{Pointer: fmt.Sprintf("/%d%s", i, []string{"", "/arguments"}[r.IntN(2)]), Text: randomText(r, 8), Fixed: r.IntN(5) == 0})
		}
		changed, fired, refused := set.Texts(parts)
		wantChanged, wantFired, wantRefused := oldSet(set).Texts(parts)
		require.Equal(t, wantChanged, changed)
		require.Equal(t, wantFired, fired)
		require.Equal(t, wantRefused, refused)
	}
}

func eventOf(v any) []byte {
	b, _ := json.Marshal(v)
	return driver.FormatEvent("", b)
}

// randomStream is an answer of two choices, blocks, calls of tools and whole texts, in no good order.
func randomStream(r *rand.Rand) (out [][]byte) {
	piece := func() string { return strings.ToValidUTF8(randomText(r, 5), "") }
	for range 1 + r.IntN(40) {
		index := r.IntN(2)
		switch r.IntN(12) {
		case 0:
			out = append(out, argumentsOf(r.IntN(2), piece()))
		case 1:
			out = append(out, eventOf(map[string]any{"choices": []any{map[string]any{"index": index, "delta": map[string]any{}, "finish_reason": "stop"}}}))
		case 2:
			out = append(out, eventOf(map[string]any{"type": "content_block_delta", "index": index, "delta": map[string]any{"text": piece()}}))
		case 3:
			out = append(out, eventOf(map[string]any{"type": "content_block_stop", "index": index}))
		case 4:
			out = append(out, eventOf(map[string]any{"type": "x", "output": piece(), "text": piece()}))
		case 5:
			out = append(out, []byte(": ping\n\n"))
		case 6:
			out = append(out, eventOf(map[string]any{"choices": []any{map[string]any{"index": index, "logprobs": []int{1}, "delta": map[string]any{"list": []string{piece(), piece()}}}}}))
		default:
			out = append(out, eventOf(map[string]any{"choices": []any{map[string]any{"index": index, "delta": map[string]any{"content": piece()}}}}))
		}
	}
	return append(out, []byte("data: [DONE]\n\n"))
}

func TestSameAsBefore_Streams(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 4))
	refused := 0
	for round := range 2500 {
		set := randomSet(t, r)
		was, is := newOldAnswer(oldSet(set)), NewAnswer(set)
		is.Everything = r.IntN(2) == 0
		was.Everything = is.Everything
		events := randomStream(r)
		if round%2 == 0 {
			events = events[:r.IntN(len(events))] // cut before its end
		}
		ended := false
		for _, e := range events {
			want, wantErr := was.Push(e)
			got, err := is.Push(e)
			require.Equal(t, wantErr, err)
			require.Equal(t, want, got)
			require.Equal(t, was.held, is.Held())
			if ended = err != nil; ended {
				refused++
				break
			}
		}
		if !ended {
			want, wantErr := was.End()
			got, err := is.End()
			require.Equal(t, wantErr, err)
			require.Equal(t, want, got)
		}
		// The texts of an answer are looked at in no order at its end.
		require.ElementsMatch(t, was.fired, is.Fired())
	}
	require.Greater(t, refused, 100)
}

// The same for texts long enough that not every piece is worth a look: what is sent, and what fired, is the same.
func TestSameAsBefore_LongStreams(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 5))
	for _, action := range []string{Mask, Flag} {
		for range 4 {
			set := compiled(t, guard("grd_1", action, emails+","+codes), guard("grd_2", action, words))
			events := [][]byte{chunkOf("hello "), argumentsOf(0, `{"to":"a@b.co`)}
			for range 400 {
				events = append(events, chunkOf(strings.ToValidUTF8(randomText(r, 8), "")))
				if r.IntN(300) == 0 {
					events = append(events, eventOf(map[string]any{"choices": []any{map[string]any{"index": 0, "delta": map[string]any{}, "finish_reason": "stop"}}}))
				}
			}
			was, is := newOldAnswer(oldSet(set)), NewAnswer(set)
			var want, got [][]byte
			for _, e := range events {
				a, errA := was.Push(e)
				b, errB := is.Push(e)
				require.NoError(t, errA)
				require.NoError(t, errB)
				want, got = append(want, a...), append(got, b...)
			}
			a, errA := was.End()
			b, errB := is.End()
			require.NoError(t, errA)
			require.NoError(t, errB)
			require.Equal(t, append(want, a...), append(got, b...))
			require.ElementsMatch(t, was.fired, is.Fired())
		}
	}
}

// The same event by event for texts in small pieces, mostly words without a find, in which most detectors are not
// run for most events.
func TestSameAsBefore_SmallEvents(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 7))
	passed, changed := 0, 0
	for range 40 {
		whole := 0
		var events [][]byte
		set := randomSet(t, r)
		for i := range set {
			set[i].Chunked = true
			if set[i].Action == Refuse {
				set[i].Action = Mask // else most streams end soon
			}
		}
		var b strings.Builder
		for b.Len() < 3000 {
			b.WriteString(strings.Repeat("plain words of an answer. ", r.IntN(25)))
			b.WriteString(strings.ToValidUTF8(randomText(r, 12), ""))
		}
		was, is := newOldAnswer(oldSet(set)), NewAnswer(set)
		text := []rune(b.String())
		for at := 0; at < len(text); {
			to := min(at+1+r.IntN(8), len(text))
			e := chunkOf(string(text[at:to]))
			at = to
			want, wantErr := was.Push(e)
			got, err := is.Push(e)
			require.NoError(t, wantErr)
			require.NoError(t, err)
			require.Equal(t, want, got)
			require.Equal(t, was.fired, is.Fired())
			events = append(events, e)
			for _, out := range got {
				if !bytes.Equal(out, events[whole]) {
					changed++
				}
				whole++
			}
		}
		want, wantErr := was.End()
		got, err := is.End()
		require.NoError(t, wantErr)
		require.NoError(t, err)
		require.Equal(t, want, got)
		require.ElementsMatch(t, was.fired, is.Fired())
		passed += whole
	}
	require.Greater(t, passed, 10_000)
	require.Greater(t, changed, 100)
}

// The same for lists of words as they are pasted, in answers that write the words in every way.
func TestSameAsBefore_PastedWords(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 8))
	fired := 0
	for range 400 {
		list := []string{randomWord(r), randomWord(r), "\u200b foo", "bar \u200b"}
		b, err := json.Marshal(map[string]any{"detector": "words", "words": list})
		require.NoError(t, err)
		set, unread := Compile([]domain.Guard{guard("grd_1", Mask, string(b)+","+codes)})
		if unread > 0 {
			continue // nothing is left of a word
		}
		var text strings.Builder
		for range 12 {
			text.WriteString(rewritten(r, append(list, "foo", "bar", "plain", "words")[r.IntN(8)]) + []string{"", " ", " some more of the answer "}[r.IntN(3)])
		}
		was, is := newOldAnswer(oldSet(set)), NewAnswer(set)
		for runes := []rune(text.String()); len(runes) > 0; {
			n := min(1+r.IntN(6), len(runes))
			e := chunkOf(string(runes[:n]))
			runes = runes[n:]
			want, wantErr := was.Push(e)
			got, err := is.Push(e)
			require.Equal(t, wantErr, err)
			require.Equal(t, want, got, "%+q in %+q", list, text.String())
		}
		want, wantErr := was.End()
		got, err := is.End()
		require.Equal(t, wantErr, err)
		require.Equal(t, want, got, "%+q in %+q", list, text.String())
		require.Equal(t, was.fired, is.Fired())
		fired += len(is.Fired())
	}
	require.Greater(t, fired, 200)
}

func TestSameAsBefore_Body(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 6))
	for range 1500 {
		set := randomSet(t, r)
		body, err := json.Marshal(map[string]any{"id": "x", "text": randomText(r, 6), "content": randomText(r, 6), "input": randomValue(r, 2),
			"list": []any{randomText(r, 4), randomText(r, 4), map[string]any{"text": randomText(r, 4)}}, "logprobs": []int{1}})
		require.NoError(t, err)
		was, is := newOldAnswer(oldSet(set)), NewAnswer(set)
		is.Everything = r.IntN(2) == 0
		was.Everything = is.Everything
		want, wantErr := was.Plain(body)
		got, err := is.Plain(body)
		require.Equal(t, wantErr, err)
		require.Equal(t, string(want), string(got))
		require.Equal(t, was.fired, is.Fired())
	}
}
