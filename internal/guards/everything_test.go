package guards

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const mail = "ann@example.org"

// In the doors Huginn translates every string of the answer is text, but what a client needs as it is.
func TestAnswer_EveryStringIsText(t *testing.T) {
	set := compiled(t, guard("grd_a", Mask, emails))
	body := `{"id":"x-` + mail + `","model":"` + mail + `","object":"chat.completion","choices":[{"index":0,"finish_reason":"stop",` +
		`"message":{"role":"assistant","content":"hi","annotations":[{"type":"url_citation","title":"` + mail + `","url":"https://x.test/?u=` + mail + `"}],` +
		`"parsed":{"who":"` + mail + `","also":["` + mail + `"]},"audio":{"data":"` + mail + `"},` +
		`"tool_calls":[{"id":"call-` + mail + `","type":"function","function":{"name":"` + mail + `","arguments":"{}"}}]}}],` +
		`"signature":"` + mail + `","message":"` + mail + `"}`
	a := NewAnswer(set)
	a.Everything = true
	out, err := a.Plain([]byte(body))
	require.NoError(t, err)
	for _, hidden := range []string{`"title":"` + mail, `?u=` + mail, `"who":"` + mail, `["` + mail, `"message":"` + mail} {
		assert.NotContains(t, string(out), hidden)
	}
	for _, kept := range []string{`"id":"x-` + mail, `"model":"` + mail, `"data":"` + mail, `"id":"call-` + mail, `"name":"` + mail, `"signature":"` + mail} {
		assert.Contains(t, string(out), kept)
	}
}

// A stream: pieces of a member that was not known are read together, and ids and roles are left alone.
func TestAnswer_EveryStringIsText_Stream(t *testing.T) {
	set := compiled(t, guard("grd_a", Mask, emails))
	a := NewAnswer(set)
	a.Everything = true
	var events [][]byte
	for _, piece := range []string{"ann@exa", "mple.org and more"} {
		out, err := a.Push([]byte("data: " + `{"id":"c1","choices":[{"index":0,"delta":{"role":"assistant","heading":"` + piece + `"}}]}` + "\n\n"))
		require.NoError(t, err)
		events = append(events, out...)
	}
	rest, err := a.End()
	require.NoError(t, err)
	var all string
	for _, e := range append(events, rest...) {
		all += string(e)
	}
	assert.NotContains(t, all, "ann@exa")
	assert.Contains(t, all, `"role":"assistant"`)
}
