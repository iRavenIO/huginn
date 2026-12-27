package minimax

import (
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/driver"
)

const clip = `{"content":[{"type":"text","text":"a boat"},` +
	`{"type":"image_url","image_url":{"url":"https://example.test/a.png"},"role":"first_frame"}],` +
	`"resolution":"768P","duration":6,"ratio":"16:9"}`

var target = driver.Target{BaseURL: "https://api.minimax.io/v1", Secret: "key-1", UpstreamModel: "MiniMax-H3"}

func TestVideo_Read(t *testing.T) {
	b, err := New().JobRead("video", []byte(clip))
	require.NoError(t, err)
	assert.Equal(t, []driver.Usage{{VideoSecond: 6}}, b.Requests)
	assert.True(t, b.HasImages)
	require.Len(t, b.Texts, 1)
	assert.Equal(t, "a boat", b.Texts[0].Text)
	out, err := New().JobReplace("video", []byte(clip), []driver.TextPart{{Pointer: b.Texts[0].Pointer, Text: "masked"}})
	require.NoError(t, err)
	assert.Contains(t, string(out), `"masked"`)
	assert.NotContains(t, string(out), "a boat")
}

func TestVideo_Refused(t *testing.T) {
	const text = `"content":[{"type":"text","text":"x"}],"resolution":"768P"`
	for name, body := range map[string]string{
		"no duration":    `{` + text + `}`,
		"too long":       `{` + text + `,"duration":16}`,
		"too short":      `{` + text + `,"duration":3}`,
		"a fraction":     `{` + text + `,"duration":5.5}`,
		"no resolution":  `{"content":[{"type":"text","text":"x"}],"duration":5}`,
		"no text":        `{"content":[],"resolution":"768P","duration":5}`,
		"a callback":     `{` + text + `,"duration":5,"callback_url":"https://example.test"}`,
		"a model":        `{` + text + `,"duration":5,"model":"x"}`,
		"a video put in": `{"content":[{"type":"text","text":"x"},{"type":"video_url","video_url":{"url":"u"}}],"resolution":"768P","duration":5}`,
		"a sound put in": `{"content":[{"type":"text","text":"x"},{"type":"audio_url","audio_url":{"url":"u"}}],"resolution":"768P","duration":5}`,
	} {
		_, err := New().JobRead("video", []byte(body))
		assert.Error(t, err, name)
	}
}

func TestVideo_Requests(t *testing.T) {
	d := New()
	r, err := d.JobStart(t.Context(), "video", []byte(clip), target)
	require.NoError(t, err)
	assert.Equal(t, "POST https://api.minimax.io/v2/video_generation", r.Method+" "+r.URL.String())
	assert.Equal(t, "Bearer key-1", r.Header.Get("Authorization"))
	sent, err := io.ReadAll(r.Body)
	require.NoError(t, err)
	assert.Contains(t, string(sent), `"model":"MiniMax-H3"`)

	id, err := d.JobStarted([]byte(`{"task_id":"123"}`))
	require.NoError(t, err)
	assert.Equal(t, "123", id)
	r, err = d.JobPoll(t.Context(), "video", id, target)
	require.NoError(t, err)
	assert.Equal(t, "GET https://api.minimax.io/v2/query/video_generation/123", r.Method+" "+r.URL.String())
	r, err = d.JobCancel(t.Context(), "video", id, target)
	require.NoError(t, err)
	assert.Equal(t, "DELETE https://api.minimax.io/v2/video_generation/123", r.Method+" "+r.URL.String())
	r, err = d.JobFetch(t.Context(), "https://cdn.example.test/v.mp4?sig=1", driver.Target{})
	require.NoError(t, err)
	assert.Empty(t, r.Header.Get("Authorization"))
	assert.True(t, d.JobCancellable("video", driver.JobQueued))
	assert.False(t, d.JobCancellable("video", driver.JobRunning))
}

func TestVideo_States(t *testing.T) {
	got, err := New().JobPolled("video", []byte(`{"task":{"status":"succeeded","content":{"url":"https://h/v"},"usage":{"output_seconds":6,"total_seconds":6}}}`))
	require.NoError(t, err)
	assert.Equal(t, driver.JobStatus{State: driver.JobSucceeded, ResultURL: "https://h/v", Usage: &driver.Usage{VideoSecond: 6}}, got)
	got, err = New().JobPolled("video", []byte(`{"task":{"status":"cancelled"}}`))
	require.NoError(t, err)
	assert.True(t, got.Unbilled)
	got, err = New().JobPolled("video", []byte(`{"task":{"status":"failed","error":{"code":"x"}}}`))
	require.NoError(t, err)
	assert.False(t, got.Unbilled)
	assert.Nil(t, got.Usage)
	_, err = New().JobPolled("video", []byte(`{"task":{"status":"new"}}`))
	assert.Error(t, err)
}
