package anthropic

import (
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/driver"
)

const twoRequests = `{"requests":[` +
	`{"custom_id":"a","params":{"max_tokens":10,"messages":[{"role":"user","content":"abcdef"}]}},` +
	`{"custom_id":"b","params":{"model":"mine","max_tokens":20,"messages":[{"role":"user","content":"abc"}]}}]}`

var target = driver.Target{BaseURL: "https://api.anthropic.com", Secret: "key-1", UpstreamModel: "claude-up"}

func TestBatch_Read(t *testing.T) {
	b, err := New().JobRead("batch", []byte(twoRequests))
	require.NoError(t, err)
	require.Len(t, b.Requests, 2)
	assert.EqualValues(t, 10, b.Requests[0].OutputToken)
	assert.EqualValues(t, 20, b.Requests[1].OutputToken)
	assert.Positive(t, b.Requests[0].InputToken)
	require.Len(t, b.Texts, 2)
	assert.Equal(t, "abcdef", b.Texts[0].Text)

	out, err := New().JobReplace("batch", []byte(twoRequests), []driver.TextPart{{Pointer: b.Texts[1].Pointer, Text: "masked"}})
	require.NoError(t, err)
	assert.Contains(t, string(out), `"masked"`)
	assert.Contains(t, string(out), `"abcdef"`)
	assert.NotContains(t, string(out), `"abc"`)
}

func TestBatch_Refused(t *testing.T) {
	one := func(params string) string { return `{"requests":[{"custom_id":"a","params":` + params + `}]}` }
	const ok = `"max_tokens":1,"messages":[{"role":"user","content":"x"}]`
	for name, body := range map[string]string{
		"empty":          `{"requests":[]}`,
		"another member": `{"requests":[],"model":"x"}`,
		"no id":          `{"requests":[{"params":{` + ok + `}}]}`,
		"an id twice":    `{"requests":[{"custom_id":"a","params":{` + ok + `}},{"custom_id":"a","params":{` + ok + `}}]}`,
		"no max_tokens":  one(`{"messages":[{"role":"user","content":"x"}]}`),
		"stream":         one(`{"stream":true,` + ok + `}`),
		"a server tool":  one(`{"tools":[{"type":"web_search_20250305","name":"web_search"}],` + ok + `}`),
		"speed":          one(`{"speed":"fast",` + ok + `}`),
		"long cache":     one(`{"cache_control":{"type":"ephemeral","ttl":"1h"},` + ok + `}`),
	} {
		_, err := New().JobRead("batch", []byte(body))
		assert.Error(t, err, name)
	}
}

func TestBatch_Requests(t *testing.T) {
	d := New()
	r, err := d.JobStart(t.Context(), "batch", []byte(twoRequests), target)
	require.NoError(t, err)
	assert.Equal(t, "POST https://api.anthropic.com/v1/messages/batches", r.Method+" "+r.URL.String())
	assert.Equal(t, "key-1", r.Header.Get("x-api-key"))
	assert.Equal(t, apiVersion, r.Header.Get("anthropic-version"))
	sent, err := io.ReadAll(r.Body)
	require.NoError(t, err)
	assert.NotContains(t, string(sent), `"mine"`)
	assert.Equal(t, 2, countOf(string(sent), `"claude-up"`))

	id, err := d.JobStarted([]byte(`{"id":"msgbatch_1","type":"message_batch"}`))
	require.NoError(t, err)
	assert.Equal(t, "msgbatch_1", id)

	r, err = d.JobPoll(t.Context(), "batch", id, target)
	require.NoError(t, err)
	assert.Equal(t, "GET https://api.anthropic.com/v1/messages/batches/msgbatch_1", r.Method+" "+r.URL.String())
	r, err = d.JobCancel(t.Context(), "batch", id, target)
	require.NoError(t, err)
	assert.Equal(t, "POST https://api.anthropic.com/v1/messages/batches/msgbatch_1/cancel", r.Method+" "+r.URL.String())

	r, err = d.JobFetch(t.Context(), "https://api.anthropic.com/v1/messages/batches/msgbatch_1/results", driver.Target{})
	require.NoError(t, err)
	assert.Empty(t, r.Header.Get("x-api-key"))
}

func TestBatch_States(t *testing.T) {
	ended := func(s, e, c, x string) string {
		return `{"processing_status":"ended","results_url":"https://h/r","request_counts":{"processing":0,"succeeded":` + s +
			`,"errored":` + e + `,"canceled":` + c + `,"expired":` + x + `}}`
	}
	for answer, want := range map[string]string{
		`{"processing_status":"in_progress"}`: driver.JobRunning,
		`{"processing_status":"canceling"}`:   driver.JobRunning,
		ended("1", "1", "1", "1"):             driver.JobSucceeded,
		ended("0", "1", "1", "0"):             driver.JobFailed,
		ended("0", "0", "1", "1"):             driver.JobCancelled,
		ended("0", "0", "0", "2"):             driver.JobExpired,
	} {
		got, err := New().JobPolled("batch", []byte(answer))
		require.NoError(t, err)
		assert.Equal(t, want, got.State, answer)
		assert.True(t, got.UsageInResult)
	}
	_, err := New().JobPolled("batch", []byte(`{"processing_status":"new"}`))
	assert.Error(t, err)
}

func TestBatch_Lines(t *testing.T) {
	u, ok := New().JobLine("batch", []byte(`{"custom_id":"a","result":{"type":"succeeded","message":{"usage":`+
		`{"input_tokens":3,"output_tokens":4,"cache_read_input_tokens":5,"cache_creation_input_tokens":6}}}}`))
	require.True(t, ok)
	assert.Equal(t, driver.Usage{InputToken: 3, OutputToken: 4, CachedInputToken: 5, CacheWriteToken: 6}, u)
	for _, kind := range []string{"errored", "canceled", "expired"} {
		u, ok := New().JobLine("batch", []byte(`{"result":{"type":"`+kind+`"}}`))
		assert.True(t, ok, kind)
		assert.Zero(t, u, kind)
	}
	for _, line := range []string{`{`, `{}`, `{"result":{"type":"succeeded"}}`, `{"result":{"type":"succeeded","message":{}}}`} {
		_, ok := New().JobLine("batch", []byte(line))
		assert.False(t, ok, line)
	}
}

func countOf(s, part string) int { return strings.Count(s, part) }
