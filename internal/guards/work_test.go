package guards

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/driver"
)

// worked is how many steps the guards take in f.
func worked(f func()) int {
	total := 0
	work = func(n int) { total += n }
	defer func() { work = nil }()
	f()
	return total
}

// linear holds that four times the text is about four times the work. The square of it would be sixteen.
func linear(t *testing.T, n int, run func(n int) func()) {
	t.Helper()
	one, four := worked(run(n)), worked(run(4*n))
	t.Logf("%d steps, and %d for four times the text", one, four)
	require.Positive(t, one)
	require.LessOrEqual(t, four, 6*one)
}

// addresses are n e-mail addresses, each apart.
func addresses(n int) string {
	var b strings.Builder
	for i := range n {
		fmt.Fprintf(&b, "a%05d@b.co ", i)
	}
	return b.String()
}

func TestWork_ManyFindsOfOneDetector(t *testing.T) {
	set := compiled(t, guard("grd_1", Mask, emails))
	linear(t, 500, func(n int) func() {
		text := addresses(n)
		return func() { require.Equal(t, strings.Repeat("[email] ", n), set.Look(text).Text) }
	})
}

// The second guard finds something for each mark of the first. It masks nothing, so only the way back to the
// places of the text as given is added.
func TestWork_FindsOfALaterDetector(t *testing.T) {
	for _, action := range []string{Flag, Mask} {
		t.Run(action, func(t *testing.T) {
			set := compiled(t, guard("grd_1", Mask, emails), guard("grd_2", action, words))
			linear(t, 500, func(n int) func() {
				text := strings.ReplaceAll(addresses(n), " ", " secret ")
				return func() { require.Len(t, set.Look(text).Fired, 2) }
			})
		})
	}
}

func TestWork_NamesWithOneMark(t *testing.T) {
	set := compiled(t, guard("grd_1", Mask, emails))
	linear(t, 500, func(n int) func() {
		m := map[string]int{}
		for i, name := range strings.Fields(addresses(n)) {
			m[name] = i
		}
		text, err := json.Marshal(m)
		require.NoError(t, err)
		return func() {
			var out map[string]int
			require.NoError(t, json.Unmarshal([]byte(set.Arguments(string(text)).Text), &out))
			require.Len(t, out, n, "every value is still there")
		}
	})
}

func argumentsOf(call int, piece string) []byte {
	b, _ := json.Marshal(map[string]any{"choices": []any{map[string]any{"index": 0, "delta": map[string]any{"tool_calls": []any{
		map[string]any{"index": call, "function": map[string]any{"arguments": piece}}}}}}})
	return driver.FormatEvent("", b)
}

// A stream in many pieces, however its guards treat it: kept whole, let go piece by piece, only watched, and
// kept back behind the arguments of a call that do not end.
func TestWork_AnswerInManyPieces(t *testing.T) {
	hold := guard("grd_1", Mask, emails)
	hold.StreamMode = Hold
	for name, c := range map[string]struct {
		set    Set
		before []byte
	}{
		"hold":    {set: compiled(t, hold)},
		"chunk":   {set: compiled(t, guard("grd_1", Mask, emails))},
		"flag":    {set: compiled(t, guard("grd_1", Flag, emails))},
		"blocked": {set: compiled(t, guard("grd_1", Mask, emails)), before: argumentsOf(0, `{"to":`)},
	} {
		t.Run(name, func(t *testing.T) {
			linear(t, 500, func(n int) func() {
				var events [][]byte
				if c.before != nil {
					events = append(events, c.before)
				}
				for _, one := range strings.SplitAfter(addresses(n), "@") {
					events = append(events, chunkOf(one))
				}
				return func() {
					a := NewAnswer(c.set)
					for _, e := range events {
						_, err := a.Push(e)
						require.NoError(t, err)
					}
					_, err := a.End()
					require.NoError(t, err)
					require.Len(t, a.Fired(), 1)
				}
			})
		})
	}
}

// Many texts beside each other: in one body, in one event, and one block after the other.
func TestWork_AnswerOfManyTexts(t *testing.T) {
	set := compiled(t, guard("grd_1", Mask, emails))
	list := func(n int) string {
		b, _ := json.Marshal(strings.Fields(addresses(n)))
		return string(b)
	}
	t.Run("body", func(t *testing.T) {
		linear(t, 500, func(n int) func() {
			body := []byte(`{"texts":` + list(n) + `}`)
			return func() {
				a := NewAnswer(set)
				a.Everything = true
				out, err := a.Plain(body)
				require.NoError(t, err)
				require.Equal(t, n, strings.Count(string(out), `"[email]"`))
			}
		})
	})
	t.Run("event", func(t *testing.T) {
		linear(t, 500, func(n int) func() {
			e := driver.FormatEvent("", []byte(`{"choices":[{"index":0,"delta":{"texts":`+list(n)+`}}]}`))
			return func() {
				a := NewAnswer(set)
				a.Everything = true
				_, err := a.Push(e)
				require.NoError(t, err)
				_, err = a.End()
				require.NoError(t, err)
			}
		})
	})
	t.Run("blocks", func(t *testing.T) {
		linear(t, 500, func(n int) func() {
			return func() {
				a := NewAnswer(set)
				for i := range n {
					for _, data := range []string{
						fmt.Sprintf(`{"type":"content_block_delta","index":%d,"delta":{"type":"text_delta","text":"a@b.co"}}`, i),
						fmt.Sprintf(`{"type":"content_block_stop","index":%d}`, i),
					} {
						_, err := a.Push(driver.FormatEvent("", []byte(data)))
						require.NoError(t, err)
					}
				}
			}
		})
	})
}
