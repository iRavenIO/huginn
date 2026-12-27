package driver

import (
	"encoding/json"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// taken is how many bytes f asks of the memory. Each copy of the body counts, on a busy machine as on a quiet one.
func taken(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// A mask may change every message of a long talk. Four times the talk takes about four times the memory.
func TestMessagesReplaceText_ManyParts(t *testing.T) {
	run := func(n int) uint64 {
		one := `{"role":"user","content":"a@b.co"}`
		body := []byte(`{"model":"m","max_tokens":1,"messages":[` + strings.Repeat(one+",", n-1) + one + `]}`)
		parts, err := MessagesTextParts(body)
		require.NoError(t, err)
		require.Len(t, parts, n)
		for i := range parts {
			parts[i].Text = "[email]"
		}
		var out []byte
		size := taken(func() { out, err = MessagesReplaceText(body, parts) })
		require.NoError(t, err)
		require.Equal(t, strings.ReplaceAll(string(body), "a@b.co", "[email]"), string(out))
		return size
	}
	one, four := run(500), run(2000)
	t.Logf("%d bytes, and %d for four times the parts", one, four)
	require.LessOrEqual(t, four, 6*one)
}

func TestSpliceAll(t *testing.T) {
	body := []byte(`{"a":"one","b":"two","c":3}`)
	d, err := Parse(body)
	require.NoError(t, err)
	top, err := d.Members(d.Root(), nil)
	require.NoError(t, err)
	out := SpliceAll(body, []Change{{top[2].Value, []byte("4")}, {top[0].Value, nil}, {top[1].Value, Quote("longer")}})
	require.Equal(t, `{"a":,"b":"longer","c":4}`, string(out), "in any order, also with nothing")
	require.True(t, json.Valid(body), "the body given is as it was")
	require.Equal(t, string(body), string(SpliceAll(body, nil)))
}
