package guards

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
)

// ending is a context that ends when it was asked a number of times, so that a look can be stopped at every place.
type ending struct {
	context.Context
	left  int
	cause error
}

func (e *ending) Err() error {
	if e.left--; e.left < 0 {
		return e.cause
	}
	return nil
}

func (e *ending) Done() <-chan struct{} {
	if e.left > 0 {
		return nil
	}
	done := make(chan struct{})
	close(done)
	return done
}

// everywhere runs f with an end at each place in turn, up to the first that comes after the work.
func everywhere(t *testing.T, cause error, f func(ctx context.Context) (whole bool)) {
	t.Helper()
	stopped := 0
	for n := 0; ; n++ {
		require.Less(t, n, 10_000)
		e := &ending{t.Context(), n, cause}
		whole := f(e)
		if e.left >= 0 {
			require.True(t, whole)
			require.Greater(t, stopped, 3)
			return
		}
		stopped++
	}
}

const beforeMark = "some words that are long enough to be let go before what comes after them is there, "

func timed(mode, action string) domain.Guard {
	g := guard("grd_1", action, emails+","+codes+","+words)
	g.StreamMode = mode
	return g
}

var timedStream = [][]byte{chunkOf(beforeMark), chunkOf("then a@"), chunkOf("b.co and KEY-1234 "), argumentsOf(0, `{"to":"a@b.co","my secret":[1]}`),
	eventOf(map[string]any{"type": "x", "output": "a@b.co"}), chunkOf(beforeMark), []byte("data: [DONE]\n\n")}

func runStream(a *Answer) (out []byte, err error) {
	for _, e := range timedStream {
		more, err := a.Push(e)
		out = append(out, bytes.Join(more, nil)...)
		if err != nil {
			return out, err
		}
	}
	more, err := a.End()
	return append(out, bytes.Join(more, nil)...), err
}

// Wherever the time ends, nothing goes out that a guard that masks or refuses has not seen.
func TestTime_NothingUnseenOfAnAnswer(t *testing.T) {
	body := []byte(`{"choices":[{"message":{"content":"to a@b.co","tool_calls":[{"function":{"arguments":"{\"k\":\"KEY-1234\"}"}}]}}]}`)
	for _, mode := range []string{Hold, Chunk} {
		for name, run := range map[string]func(*Answer) ([]byte, error){
			"stream": runStream,
			"plain":  func(a *Answer) ([]byte, error) { return a.Plain(body) },
		} {
			t.Run(mode+" "+name, func(t *testing.T) {
				set := compiled(t, timed(mode, Mask))
				right, err := run(NewAnswer(set))
				require.NoError(t, err)
				require.NotContains(t, string(right), "b.co")
				for _, cause := range []error{ErrTime, context.Canceled} {
					everywhere(t, cause, func(ctx context.Context) bool {
						a := NewAnswer(set.Until(ctx))
						out, err := run(a)
						if err == nil {
							require.Equal(t, string(right), string(out))
							return true
						}
						if name == "stream" { // a plain body is not sent with an error
							require.True(t, bytes.HasPrefix(right, out), "%s", out)
						}
						if cause != ErrTime {
							require.ErrorIs(t, err, ErrStopped)
							return false
						}
						var refused *Refusal
						require.ErrorAs(t, err, &refused)
						require.Equal(t, Fired{Guard: "grd_1", Stage: Output, Action: Refuse, Reason: NotInTime}, refused.Fired)
						require.Contains(t, a.Fired(), refused.Fired)
						return false
					})
				}
			})
		}
	}
}

// A guard that only flags stops nothing, and says that it has not seen all.
func TestTime_AFlagLetsGo(t *testing.T) {
	set := compiled(t, timed(Chunk, Flag))
	a := NewAnswer(set)
	right, err := runStream(a)
	require.NoError(t, err)
	require.Len(t, a.Fired(), 3)
	require.False(t, a.Late())
	everywhere(t, ErrTime, func(ctx context.Context) bool {
		a := NewAnswer(set.Until(ctx))
		out, err := runStream(a)
		require.NoError(t, err)
		require.Equal(t, string(right), string(out))
		if a.Late() {
			require.Contains(t, a.Fired(), Fired{Guard: "grd_1", Stage: Output, Action: Flag, Reason: NotInTime})
			return false
		}
		require.Len(t, a.Fired(), 3)
		return true
	})
}

func TestTime_Texts(t *testing.T) {
	g := timed(Hold, Mask)
	g.Stage = Input
	set := compiled(t, g)
	parts := []driver.TextPart{{Pointer: "/a", Text: "to a@b.co"}, {Pointer: "/b/arguments", Text: `{"a@b.co":"KEY-1234"}`}, {Pointer: "/c", Text: "a secret"}}
	want, _, _ := set.Texts(parts)
	require.Len(t, want, 3)
	for _, cause := range []error{ErrTime, context.Canceled} {
		everywhere(t, cause, func(ctx context.Context) bool {
			changed, _, refused := set.Until(ctx).Texts(parts)
			require.Nil(t, refused)
			if ctx.Err() != nil {
				return false // what it says has no meaning, and its caller asks
			}
			require.Equal(t, want, changed)
			return true
		})
	}
}

func TestLate(t *testing.T) {
	model := domain.Guard{ID: "grd_m", Kind: Model, Stage: Input, Action: Refuse, Config: []byte(`{"name":"n","instruction":"i","send":"all_messages"}`)}
	flag, mask := guard("grd_1", Flag, emails), guard("grd_2", Mask, emails)
	fired, refused := compiled(t, model, flag, mask, guard("grd_3", Refuse, emails)).Late()
	require.Equal(t, &Fired{Guard: "grd_2", Stage: Output, Action: Refuse, Reason: NotInTime}, refused)
	require.Equal(t, []Fired{{Guard: "grd_1", Stage: Output, Action: Flag, Reason: NotInTime}, *refused}, fired)
	fired, refused = compiled(t, model, flag).Late()
	require.Nil(t, refused, "a model guard has a time of its own")
	require.Len(t, fired, 1)
}

// Of a long text that is only watched not every piece is worth a look. When the answer is cut, Rest looks at what
// was left, also after the guards were stopped, and once.
func TestRest(t *testing.T) {
	set := compiled(t, guard("grd_1", Flag, emails))
	a := NewAnswer(set)
	plain := chunkOf(strings.Repeat("plain ", 20))
	for range 74 { // 8880 characters, of which 8160 were looked at
		_, err := a.Push(plain)
		require.NoError(t, err)
	}
	for _, e := range [][]byte{chunkOf("to a@b.co "), plain} {
		_, err := a.Push(e)
		require.NoError(t, err)
	}
	require.Empty(t, a.Fired(), "the piece came between two looks")
	a.Rest(t.Context())
	require.Len(t, a.Fired(), 1)

	ctx, leave := context.WithCancel(t.Context())
	a = NewAnswer(set.Until(ctx))
	_, err := a.Push(chunkOf("to a@b.co"))
	require.NoError(t, err)
	e := &ending{t.Context(), 2, context.Canceled}
	a.set = set.Until(e)
	_, err = a.Push(plain)
	require.ErrorIs(t, err, ErrStopped)
	leave()
	require.Empty(t, a.Fired())
	a.Rest(t.Context())
	require.Len(t, a.Fired(), 1)
}

// An event may bring many whole texts, and each is compared with what was heard so that it is not judged twice.
func TestWork_WholeTextsForAModelGuard(t *testing.T) {
	set := compiled(t, domain.Guard{ID: "grd_1", Kind: Model, Stage: Output, Action: Flag, StreamMode: Chunk,
		Config: []byte(`{"name":"n","instruction":"i","send":"answer"}`)})
	a := NewAnswer(set)
	texts := strings.Fields(addresses(20_000))
	steps := worked(func() {
		for part := range slices.Chunk(texts, 1000) {
			var list []any
			for _, x := range part {
				list = append(list, map[string]any{"text": x})
			}
			_, err := a.Push(eventOf(map[string]any{"type": "x", "items": list}))
			require.NoError(t, err)
		}
	})
	require.Equal(t, 20_000*len("a00000@b.co"), a.Total())
	require.Less(t, steps, 2*mostCompared*(a.Total()+keptHeard))
	require.False(t, errors.Is(a.ended(), ErrStopped))
}
