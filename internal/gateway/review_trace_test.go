package gateway

import (
	"strings"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLift_BareBase64_ByDocumentPlace(t *testing.T) {
	data := b64(strings.Repeat("a file ", 20))
	for name, c := range map[string]struct{ in, typ string }{
		"messages picture":  {`{"messages":[{"content":[{"type":"image","source":{"type":"base64","media_type":"image/jpeg","data":"D"}}]}]}`, "image/jpeg"},
		"inside a result":   {`{"messages":[{"content":[{"type":"tool_result","content":[{"type":"image","source":{"data":"D","media_type":"image/png","type":"base64"}}]}]}]}`, "image/png"},
		"messages document": {`{"messages":[{"content":[{"type":"document","source":{"type":"base64","media_type":"application/pdf","data":"D"}}]}]}`, "application/pdf"},
		"chat sound in":     {`{"messages":[{"content":[{"type":"input_audio","input_audio":{"data":"D","format":"wav"}}]}]}`, "audio/wav"},
		"chat file":         {`{"messages":[{"content":[{"type":"file","file":{"filename":"A.PDF","file_data":"D"}}]}]}`, "application/pdf"},
		"responses file":    {`{"input":[{"content":[{"type":"input_file","file_data":"D","filename":"a.pdf"}]}]}`, "application/pdf"},
		"made picture":      {`{"created":1,"data":[{"b64_json":"D"}],"output_format":"webp"}`, "image/webp"},
		"made picture, png": {`{"data":[{"b64_json":"D"}]}`, "image/png"},
		"chat sound out":    {`{"choices":[{"message":{"audio":{"id":"x","data":"D","transcript":"t"}}}]}`, "audio/mpeg"},
		"responses sound":   {`{"output":[{"type":"message","content":[{"type":"output_audio","data":"D"}]}]}`, "audio/mpeg"},
		"responses picture": {`{"output":[{"type":"image_generation_call","result":"D","output_format":"jpeg"}]}`, "image/jpeg"},
		"picture in an event": {"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"output\":" +
			"[{\"type\":\"image_generation_call\",\"result\":\"D\"}]}}\n\n", "image/png"},
		"part of a picture": {"data: {\"type\":\"response.image_generation_call.partial_image\",\"partial_image_b64\":\"D\"}\n\n", "image/png"},
		"event of pictures": {"data: {\"type\":\"image_generation.completed\",\"b64_json\":\"D\",\"output_format\":\"jpeg\"}\n\n", "image/jpeg"},
	} {
		f := &files{}
		l := lift(f)
		in := strings.ReplaceAll(c.in, `"D"`, `"`+data+`"`)
		kind := "application/json"
		if strings.Contains(c.in, "data: {") {
			kind = "text/event-stream"
		}
		out := l.body(kind, []byte(in), "mp3")
		require.Len(t, l.refs, 1, name)
		assert.True(t, strings.HasSuffix(l.refs[0], "/"+c.typ), "%s: %s", name, l.refs[0])
		assert.Equal(t, strings.ReplaceAll(c.in, `"D"`, `"`+l.refs[0]+`"`), out, name)
	}
	// A type that is not on the list: a note stands there, not the file.
	for name, in := range map[string]string{
		"source":  `{"source":{"type":"base64","media_type":"text/html","data":"D"}}`,
		"sound":   `{"input_audio":{"data":"D","format":"pcm16"}}`,
		"file":    `{"file":{"filename":"a.exe","file_data":"D"}}`,
		"picture": `{"data":[{"b64_json":"D"}],"output_format":"tiff"}`,
	} {
		l := lift(&files{})
		out := l.body("application/json", []byte(strings.ReplaceAll(in, "D", data)), "")
		assert.NotContains(t, out, data, name)
		assert.Contains(t, out, notKept, name)
		assert.Equal(t, []string{"media:type"}, l.notes, name)
	}
	// Elsewhere a string is never taken for a file, however it looks.
	for _, in := range []string{
		`{"messages":[{"content":"D","data":"D","result":"D"}]}`,
		`{"source":{"type":"url","data":"D"},"audio":{"data":"D"},"metadata":{"b64_json":"D","format":"wav"}}`,
		`{"data":[{"embedding":"D"}]}`,
	} {
		l := lift(&files{})
		in = strings.ReplaceAll(in, `"D"`, `"`+data+`"`)
		assert.Equal(t, in, l.body("application/json", []byte(in), "mp3"))
		assert.Empty(t, l.refs)
	}
	// A text that was cut off inside a file keeps nothing of it.
	for _, in := range []string{`{"data":[{"b64_json":"` + data, `{"source":{"data":"` + data, `{"input_audio":{"data":"` + data} {
		l := lift(&files{})
		out := l.body("application/json", []byte(in), "")
		assert.NotContains(t, out, data[:16], in[:20])
		assert.Equal(t, []string{"media:size"}, l.notes)
	}
}

func TestTrace_ShareOfOneCaller(t *testing.T) {
	g := New(Config{})
	g.maxHeld = 100
	sent := func(key string, n int) bool {
		c := &call{g: g, tr: tracing{level: levelContent}}
		c.caller.Key, c.caller.User = key, "usr_"+key
		c.sent([]byte(strings.Repeat("x", n)))
		return !c.tr.lost
	}
	assert.True(t, sent("a", 25))
	assert.False(t, sent("a", 1), "a quarter is all one caller gets")
	assert.True(t, sent("b", 25))
}

func TestOpenAPI_DoorsDescribeTraceHeaders(t *testing.T) {
	doc, err := openapi3.NewLoader().LoadFromFile("../../openapi.yaml")
	require.NoError(t, err)
	for _, path := range []string{"/huginn/v1/chat/completions", "/huginn/v1/responses", "/huginn/v1/embeddings", "/huginn/v1/messages", "/huginn/p/{driver}/{path}"} {
		op := doc.Paths.Value(path).Post
		for _, name := range []string{"Odin-Trace", "Odin-Trace-Id", "Odin-Parent-Id", "traceparent", "Odin-Session-Id", "Odin-Prompt", "Odin-Tag-{name}"} {
			p := op.Parameters.GetByInAndName("header", name)
			if assert.NotNil(t, p, "%s %s", path, name) {
				assert.NotEmpty(t, p.Description, "%s %s", path, name)
			}
		}
	}
}
