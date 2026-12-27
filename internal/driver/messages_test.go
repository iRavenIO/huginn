package driver_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/driver"
)

// Everything a caller sends as text is given to the guards: system, thinking, documents given as text, the
// results of tools and every value of the arguments, numbers too.
func TestMessagesTextParts_Everything(t *testing.T) {
	body := []byte(`{"system":[{"type":"text","text":"a"}],"messages":[{"role":"assistant","content":[` +
		`{"type":"thinking","thinking":"b","signature":"s"},{"type":"tool_use","input":{"card":4111111111111111,"x":["c"]}}]},` +
		`{"role":"user","content":[{"type":"tool_result","content":[{"type":"text","text":"d"}]},` +
		`{"type":"document","title":"e","source":{"type":"text","data":"f"}},` +
		`{"type":"document","source":{"type":"content","content":[{"type":"text","text":"g"}]}},` +
		`{"type":"image","source":{"type":"base64","data":"AAAA"}}]}]}`)
	parts, err := driver.MessagesTextParts(body)
	require.NoError(t, err)
	var texts []string
	for i := range parts {
		texts = append(texts, parts[i].Text)
		parts[i].Text = "[x]"
	}
	assert.Equal(t, []string{"a", "b", "4111111111111111", "c", "d", "e", "f", "g"}, texts)
	out, err := driver.MessagesReplaceText(body, parts)
	require.NoError(t, err)
	assert.Contains(t, string(out), `"card":"[x]"`)
	assert.NotContains(t, string(out), "4111111111111111")
}
