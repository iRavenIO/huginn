package guards

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/driver"
)

// everyDetector are all detectors, with a list of twenty patterns. max_chars, which makes an answer be held, only
// on demand.
func everyDetector(maxChars bool) string {
	var patterns []string
	for i := range 18 {
		patterns = append(patterns, fmt.Sprintf(`\bPRJ%c-[0-9]{3,}\b`, 'A'+i))
	}
	list, _ := json.Marshal(append(patterns, `sk-[A-Za-z0-9]{20,}`, `(?i)password: *\S+`))
	all := []string{emails, words, `{"detector":"phone"}`, `{"detector":"card"}`, `{"detector":"iban"}`, `{"detector":"ip_address"}`,
		`{"detector":"regex","patterns":` + string(list) + `}`}
	if maxChars {
		all = append(all, `{"detector":"max_chars","max":100000000}`)
	}
	return strings.Join(all, ",")
}

// ordinary is an answer as people read it, in events of four characters, with an address now and then.
func ordinary(events int) [][]byte {
	const some = "The council met on Tuesday, and most of its members spoke for the bridge. It is 120 metres long; the old one was " +
		"shorter. \"We waited long enough,\" said one of them (the others agreed). Nobody asked what it costs, or who will pay. "
	var text strings.Builder
	for i := 0; text.Len() < 4*events; i++ {
		text.WriteString(some)
		if i%20 == 19 {
			text.WriteString("Write to ann@example.com. ")
		}
	}
	out := make([][]byte, 0, events)
	for i := range events {
		out = append(out, chunkOf(text.String()[4*i:4*i+4]))
	}
	return out
}

// perCharacter is the most steps that all detectors and twenty patterns may take for one character of an ordinary
// answer in small events. To judge the last 320 characters again for each four takes more than 2,000. About 100 are
// for reading each character once; the rest is for the windows with a mask in them, which are judged in full, since
// a later detector may find something in the masked text that is not in the text as given.
const perCharacter = 400

// A long answer costs in proportion to its length, also in the smallest events, and never the same characters
// again and again. No length of it is refused.
func TestWork_LongAnswerInSmallEvents(t *testing.T) {
	for _, mode := range []string{Chunk, Hold} {
		t.Run(mode, func(t *testing.T) {
			g := guard("grd_1", Mask, everyDetector(mode == Hold))
			g.StreamMode = mode
			set := compiled(t, g)
			run := func(events int) int {
				list := ordinary(events)
				return worked(func() {
					a, sent := NewAnswer(set), 0
					for _, e := range list {
						out, err := a.Push(e)
						if err != nil {
							require.NoError(t, err)
						}
						sent += len(out)
					}
					out, err := a.End()
					require.NoError(t, err)
					require.Equal(t, events, sent+len(out))
					require.Equal(t, []Fired{{Guard: "grd_1", Stage: Output, Action: Mask, Detector: "email"}}, a.Fired())
				})
			}
			one, four := run(50_000), run(200_000)
			t.Logf("%d steps for 50,000 events, %d for 200,000: %d for a character", one, four, four/800_000)
			assert.LessOrEqual(t, four, 5*one)
			assert.LessOrEqual(t, four, perCharacter*800_000)
		})
	}
}

// lanes are n texts beside each other, each opened by an event of its own.
func lanes(n int) (out [][]byte) {
	for i := range n {
		out = append(out, driver.FormatEvent("", fmt.Appendf(nil, `{"type":"content_block_delta","index":%d,"delta":{"text":"a@b.co"}}`, i)))
	}
	return out
}

// Texts that are all open at once and then end one by one: the end of one does not go through all the others.
func TestWork_ManyOpenTextsEnd(t *testing.T) {
	set := compiled(t, guard("grd_1", Mask, emails))
	linear(t, 1000, func(n int) func() {
		return func() {
			a, sent := NewAnswer(set), 0
			for _, e := range lanes(n) {
				out, err := a.Push(e)
				require.NoError(t, err)
				require.Empty(t, out)
			}
			for i := range n {
				out, err := a.Push(driver.FormatEvent("", fmt.Appendf(nil, `{"type":"content_block_stop","index":%d}`, i)))
				require.NoError(t, err)
				require.NotEmpty(t, out, "the text that ended goes out")
				sent += len(out)
			}
			require.Equal(t, 2*n, sent)
		}
	})
}

// An answer may have so many texts open at once and not more. Guards that only flag let it go and say so.
func TestAnswer_TooManyOpenTexts(t *testing.T) {
	const most = 4096
	events := lanes(most + 1)
	for _, mode := range []string{Chunk, Hold} {
		for _, action := range []string{Mask, Refuse} {
			g := guard("grd_1", action, codes)
			g.StreamMode = mode
			a := NewAnswer(compiled(t, g))
			for _, e := range events[:most] {
				_, err := a.Push(e)
				require.NoError(t, err)
			}
			out, err := a.Push(events[most])
			var refused *Refusal
			require.ErrorAs(t, err, &refused)
			require.Empty(t, out)
			require.Equal(t, Fired{Guard: "grd_1", Stage: Output, Action: Refuse, Reason: "too_many_texts"}, refused.Fired)
			require.Contains(t, a.Fired(), refused.Fired)
		}
	}
	a := NewAnswer(compiled(t, guard("grd_1", Flag, codes)))
	for _, e := range events {
		out, err := a.Push(e)
		require.NoError(t, err)
		require.Equal(t, [][]byte{e}, out)
	}
	require.Equal(t, []Fired{{Guard: "grd_1", Stage: Output, Action: Flag, Reason: "too_many_texts"}}, a.Fired())

	// Those that ended do not count.
	a = NewAnswer(compiled(t, guard("grd_1", Mask, codes)))
	for i := range events {
		for _, e := range [][]byte{events[i], driver.FormatEvent("", fmt.Appendf(nil, `{"type":"content_block_stop","index":%d}`, i))} {
			_, err := a.Push(e)
			require.NoError(t, err)
		}
	}
}

// responseEvent is an event of the door openai_responses.
func responseEvent(kind, id string, output int, more string) []byte {
	return driver.FormatEvent("", fmt.Appendf(nil, `{"type":"response.%s","item_id":%q,"output_index":%d,"content_index":0%s}`, kind, id, output, more))
}

// A provider may give the item another id in every event. The end of a text ends it all the same, by its place in
// the answer, and the pieces of it no longer count as open.
func TestAnswer_TextEndsWhateverItsID(t *testing.T) {
	a := NewAnswer(compiled(t, guard("grd_1", Mask, emails)))
	sent, events := 0, 0
	push := func(e []byte) {
		out, err := a.Push(e)
		require.NoError(t, err)
		events, sent = events+1, sent+len(out)
	}
	for text := range 10 {
		for piece := range 1000 {
			push(responseEvent("output_text.delta", fmt.Sprintf("msg_%d_%d", text, piece), text, `,"delta":"word "`))
		}
		push(responseEvent("output_text.done", fmt.Sprintf("msg_%d_end", text), text, `,"text":""`))
		require.Equal(t, events, sent, "nothing waits once the text has ended")
	}

	// An end without an id, and one for pieces without it.
	push(responseEvent("output_text.delta", "msg_x", 20, `,"delta":"word"`))
	push(driver.FormatEvent("", []byte(`{"type":"response.output_text.done","output_index":20,"content_index":0}`)))
	require.Equal(t, events, sent)
	push(driver.FormatEvent("", []byte(`{"type":"response.output_text.delta","output_index":21,"content_index":0,"delta":"word"}`)))
	push(responseEvent("output_text.done", "msg_y", 21, ""))
	require.Equal(t, events, sent)
}

// Where the ids do tell two texts apart, the end of one is not the end of the other, also when they claim one place.
func TestAnswer_EndOfOneIDLeavesTheOther(t *testing.T) {
	a := NewAnswer(compiled(t, guard("grd_1", Mask, emails)))
	for _, e := range [][]byte{responseEvent("output_text.delta", "msg_b", 0, `,"delta":"to ann@"`), responseEvent("output_text.delta", "msg_a", 0, `,"delta":"hello"`),
		responseEvent("output_text.done", "msg_a", 0, "")} {
		out, err := a.Push(e)
		require.NoError(t, err)
		require.Empty(t, out, "the other text goes on")
	}
	_, err := a.Push(responseEvent("output_text.delta", "msg_b", 0, `,"delta":"example.com now"`))
	require.NoError(t, err)
	out, err := a.Push(responseEvent("output_text.done", "msg_b", 0, ""))
	require.NoError(t, err)
	require.Len(t, out, 5)
	require.Contains(t, string(out[0]), "to [email]")
	require.NotContains(t, string(out[3]), "example")
	require.Zero(t, a.opened)
}

// A mask and a refusal cannot be passed by a text that takes long: wherever the look of an answer is stopped, the
// find is not in what goes out. A flag can be passed that way, and says so.
func TestTime_OnlyAFlagLetsThrough(t *testing.T) {
	for _, mode := range []string{Hold, Chunk} {
		for _, action := range []string{Mask, Refuse, Flag} {
			t.Run(mode+" "+action, func(t *testing.T) {
				set := compiled(t, timed(mode, action))
				stopped := 0
				for n := range 400 {
					a := NewAnswer(set.Until(&ending{t.Context(), n, ErrTime}))
					out, err := runStream(a)
					late := fmt.Sprintf("%v", a.Fired())
					if action == Flag {
						require.NoError(t, err)
						require.Contains(t, string(out), "b.co")
						require.Equal(t, a.Late(), strings.Contains(late, NotInTime))
						continue
					}
					require.NotContains(t, string(out), "b.co")
					require.NotContains(t, string(out), "KEY-1234")
					if strings.Contains(late, NotInTime) {
						require.Error(t, err)
						stopped++
					}
				}
				if action != Flag {
					require.Greater(t, stopped, 3)
				}
			})
		}
	}
}
