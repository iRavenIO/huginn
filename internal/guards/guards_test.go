package guards

import (
	"encoding/json"
	"math/rand/v2"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
)

func guard(id, action, detectors string) domain.Guard {
	return domain.Guard{ID: id, Kind: Pattern, Stage: Output, Action: action, StreamMode: Chunk, OnError: Refuse,
		Config: json.RawMessage(`{"detectors":[` + detectors + `]}`), Enabled: true}
}

const (
	emails = `{"detector":"email"}`
	words  = `{"detector":"words","words":["blue heron","secret"]}`
	codes  = `{"detector":"regex","patterns":["KEY-[0-9]{4,12}"]}`
)

func compiled(t *testing.T, list ...domain.Guard) Set {
	t.Helper()
	set, unread := Compile(list)
	require.Zero(t, unread)
	return set
}

func chunkOf(content string) []byte {
	b, _ := json.Marshal(map[string]any{"choices": []any{map[string]any{"index": 0, "delta": map[string]any{"content": content}}}})
	return driver.FormatEvent("", b)
}

// said is the content of the events of a chat.
func said(t *testing.T, events [][]byte) string {
	t.Helper()
	var b strings.Builder
	for _, raw := range events {
		data, ok := driver.EventData(raw)
		if !ok || string(data) == "[DONE]" {
			continue
		}
		var m struct {
			Choices []struct {
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
			} `json:"choices"`
		}
		require.NoError(t, json.Unmarshal(data, &m))
		for _, c := range m.Choices {
			b.WriteString(c.Delta.Content)
		}
	}
	return b.String()
}

// However a text is cut into events, chunk gives what a mask of the whole text gives, for finds of at most 64
// characters, and it keeps back at least that many.
func TestOutput_Chunk_AnyCutMasksAsTheWhole(t *testing.T) {
	set := compiled(t, guard("grd_1", Mask, emails+","+codes), guard("grd_2", Mask, words))
	pieces := []string{"the ", "a ", "ünï ", "日本 ", "ann@example.com", "bob.long-name+tag@mail.example.org", "KEY-123456",
		"blue heron", "secret", "secretary", ". ", "\n", "x", "  ", "heron ", "@ ", "KEY- ", "[email] "}
	random := rand.New(rand.NewPCG(1, 2))
	for round := range 400 {
		var text strings.Builder
		for range 5 + random.IntN(150) {
			text.WriteString(pieces[random.IntN(len(pieces))])
			if random.IntN(3) == 0 {
				text.WriteByte(' ')
			}
		}
		whole := set.Look(text.String())
		runes := []rune(text.String())
		a := NewAnswer(set)
		require.False(t, a.Holds())
		var out [][]byte
		pushed := 0
		for at := 0; at < len(runes); {
			n := 1 + random.IntN(1+random.IntN(90))
			n = min(n, len(runes)-at)
			got, err := a.Push(chunkOf(string(runes[at : at+n])))
			require.NoError(t, err)
			out = append(out, got...)
			at, pushed = at+n, at+n
			// Nothing of the last 64 characters has gone out.
			sent := said(t, out)
			require.LessOrEqual(t, utf8.RuneCountInString(sent), utf8.RuneCountInString(set.Look(string(runes[:pushed])).Text), "round %d", round)
			require.True(t, strings.HasPrefix(whole.Text, sent), "round %d: %q of %q", round, sent, whole.Text)
		}
		got, err := a.End()
		require.NoError(t, err)
		require.Equal(t, whole.Text, said(t, append(out, got...)), "round %d: %q", round, text.String())
		require.Zero(t, a.Held())
	}
}

// A refusing guard lets nothing of the find go out, however the text is cut.
func TestOutput_Chunk_RefuseSendsNothingOfTheFind(t *testing.T) {
	set := compiled(t, guard("grd_1", Refuse, emails))
	filler := strings.Repeat("plain words ", 20)
	text := filler + "ann@example.com" + filler
	for size := 1; size < 100; size++ {
		a := NewAnswer(set)
		var out [][]byte
		var err error
		for at := 0; at < len(text) && err == nil; at += size {
			var got [][]byte
			got, err = a.Push(chunkOf(text[at:min(at+size, len(text))]))
			out = append(out, got...)
		}
		var refused *Refusal
		require.ErrorAs(t, err, &refused, "size %d", size)
		assert.Equal(t, Fired{Guard: "grd_1", Stage: Output, Action: Refuse, Detector: "email"}, refused.Fired)
		assert.True(t, strings.HasPrefix(filler, said(t, out)), "size %d: %q", size, said(t, out))
	}
}

func TestArguments_MaskLeavesJSON(t *testing.T) {
	set := compiled(t, guard("grd_1", Mask, emails+`,{"detector":"card"},`+words))
	for _, c := range []struct{ in, want string }{
		{`{"to":"ann@example.com","n":1}`, `{"n":1,"to":"[email]"}`},
		{`{"card":4111111111111111}`, `{"card":"[card]"}`},
		{`{"ann@example.com":true}`, `{"[email]":true}`},
		{`["secret",{"a":"x"}]`, `["[words]",{"a":"x"}]`},
		{`{"a":"nothing"}`, `{"a":"nothing"}`},
		// The first of two values under one name is seen only in the whole.
		{`{"a":"ann@example.com","a":"b"}`, `{"masked":"[email]"}`},
		{`not JSON ann@example.com`, `not JSON [email]`},
	} {
		got := set.Arguments(c.in)
		assert.Equal(t, c.want, got.Text, c.in)
	}
}

// A pattern that uses up its budget has not seen the rest of the text, so the whole of it is a find.
func TestOverBudget_IsAFind(t *testing.T) {
	const slow = `{"detector":"regex","patterns":["x+y|x"]}`
	long := strings.Repeat("x", 100_000)
	masked := compiled(t, guard("grd_1", Mask, slow)).Look("ab" + long)
	assert.Equal(t, "[regex]", masked.Text)
	refused := compiled(t, guard("grd_1", Refuse, slow)).Look("ab" + long)
	require.NotNil(t, refused.Refused)
	assert.Equal(t, "regex", refused.Refused.Detector)
}

func TestParse_Wrong(t *testing.T) {
	for field, g := range map[string]domain.Guard{
		"kind":                      {Kind: "other", Stage: Input, Action: Mask},
		"stage":                     {Kind: Pattern, Stage: "x", Action: Mask},
		"action":                    {Kind: Model, Stage: Input, Action: Mask},
		"stream_mode":               {Kind: Pattern, Stage: Input, Action: Mask, StreamMode: "x"},
		"config.detectors":          guard("g", Mask, ""),
		"config.detectors.detector": guard("g", Mask, emails+","+emails),
		"config.name":               {Kind: Model, Stage: Input, Action: Refuse, Config: json.RawMessage(`{}`)},
		"config.send":               {Kind: Model, Stage: Input, Action: Refuse, Config: json.RawMessage(`{"name":"n","instruction":"i","send":"answer"}`)},
	} {
		_, err := Parse(g)
		assert.Equal(t, Invalid{field}, err, field)
	}
	_, err := Parse(guard("g", Mask, `{"detector":"regex","patterns":["(marker-9"]}`))
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "marker-9")
}

// A guard of a newer version stays in the set and block unless they flag.
func TestCompile_UnreadStays(t *testing.T) {
	newer := guard("grd_1", "quarantine", emails)
	newer.Stage = "tool"
	set, unread := Compile([]domain.Guard{newer, guard("grd_2", Flag, `{"detector":"face"}`)})
	assert.Equal(t, 2, unread)
	require.Len(t, set, 2)
	assert.True(t, set[0].Unread)
	g, blocks := set.Blocks()
	assert.True(t, blocks)
	assert.Equal(t, "grd_1", g.ID)
	_, blocks = set[1:].Blocks()
	assert.False(t, blocks)
}

func TestTry(t *testing.T) {
	g := compiled(t, guard("grd_1", Refuse, emails+","+words))[0]
	finds, masked := g.Try("ann@example.com and bo@example.com keep the secret")
	assert.Equal(t, []Find{{"email", 2}, {"words", 1}}, finds)
	assert.Equal(t, "[email] and [email] keep the [words]", masked)
}
