package openai

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"strings"
	"testing"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/driver"
)

// allocated is the bytes that reading one body four ways takes. What is refused costs what it took to
// refuse it.
func allocated(door driver.Door, body []byte) uint64 {
	d := New()
	req := driver.Request{Door: door, Body: body}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, _ = d.Estimate(req)
	_, _ = d.Build(context.Background(), req, target)
	if parts, err := d.TextParts(door, body); err == nil && len(parts) > 0 {
		_, _ = d.ReplaceText(door, body, parts[:min(len(parts), 2000)])
	}
	_ = driver.ReplaceModel(body, "asked")
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func list(head, item, tail string, size int) []byte {
	return []byte(head + strings.Repeat(item+",", size/(len(item)+1)) + item + tail)
}

// Memory stays a small multiple of the body, so it and the work grow no faster than the body.
func TestMemory_SmallMultipleOfBody(t *testing.T) {
	nest := strings.Repeat("[", 9000) + strings.Repeat("]", 9000)
	for name, c := range map[string]struct {
		door driver.Door
		body []byte
	}{
		"deep":           {driver.DoorEmbeddings, []byte(`{"model":"m","input":[` + strings.Repeat(nest+",", 9) + nest + `]}`)},
		"numbers 2MB":    {driver.DoorEmbeddings, list(`{"model":"m","input":[`, "1", `]}`, 2<<20)},
		"numbers 20MB":   {driver.DoorEmbeddings, list(`{"model":"m","input":[`, "1", `]}`, 20<<20)},
		"objects 20MB":   {driver.DoorOpenAIChat, list(`{"model":"m","messages":[`, `{"a":1}`, `]}`, 20<<20)},
		"texts 1MB":      {driver.DoorEmbeddings, list(`{"model":"m","input":[`, `"a"`, `]}`, 1<<20)},
		"texts 20MB":     {driver.DoorEmbeddings, list(`{"model":"m","input":[`, `"a"`, `]}`, 20<<20)},
		"messages 100KB": {driver.DoorOpenAIChat, list(`{"model":"m","messages":[`, `{"content":"abcdefgh"}`, `]}`, 100<<10)},
	} {
		got := allocated(c.door, c.body)
		require.Less(t, got, uint64(16*len(c.body))+32<<20, "%s: %d for %d", name, got, len(c.body))
	}
}

func TestDepth_Over128_Refused(t *testing.T) {
	for depth, ok := range map[int]bool{128: true, 129: false} {
		body := `{"model":"m","x":` + strings.Repeat("[", depth-1) + strings.Repeat("]", depth-1) + `}`
		_, err := New().Build(context.Background(), driver.Request{Door: driver.DoorOpenAIChat, Body: []byte(body)}, target)
		require.Equal(t, ok, err == nil, depth)
	}
}

func refused(t *testing.T, err error, key, value string) {
	t.Helper()
	var e *errs.Error
	require.True(t, errors.As(err, &e), "%v", err)
	require.Equal(t, "invalid_request", e.Code)
	require.Equal(t, value, e.Details[key])
}

// Each body has a second name in another case, before and after the real one.
func TestNames_ReadExactly(t *testing.T) {
	for _, c := range []struct {
		real, other string
		want        int64
	}{
		{`"max_tokens":100000`, `"MAX_TOKENS":1`, 100000},
		{`"max_completion_tokens":500`, `"Max_Completion_Tokens":1`, 500},
		{`"max_tokens":10,"n":64`, `"N":1`, 10},
	} {
		for _, body := range []string{"{" + c.real + "," + c.other + "}", "{" + c.other + "," + c.real + "}"} {
			require.Equal(t, c.want, estimate(t, driver.DoorOpenAIChat, body).MaxOutputTokens, body)
		}
	}
	for _, body := range []string{`{"model":"a","stream":true,"Stream":false}`, `{"model":"a","Stream":false,"stream":true}`} {
		_, out := build(t, driver.Request{Door: driver.DoorOpenAIChat, Body: []byte(body)})
		require.Contains(t, out, `"include_usage":true`, body)
	}
	for _, body := range []string{
		`{"stream_options":{"include_usage":false,"Include_Usage":true}}`,
		`{"stream_options":{"Include_Usage":true,"include_usage":false}}`,
		`{"stream_options":{},"Stream_Options":{"include_usage":true}}`,
	} {
		r := drain(t, driver.DoorOpenAIChat, body, true, respond(200, "text/event-stream", piece+count+end))
		require.Equal(t, piece+end, r.out, body)
	}
}

func TestLimits_AsNumbers(t *testing.T) {
	for body, want := range map[string]int64{
		`{"max_tokens":1e5}`:                                    100000,
		`{"max_tokens":100000.0}`:                               100000,
		`{"max_tokens":10.2}`:                                   11,
		`{"max_tokens":900,"max_completion_tokens":10}`:         900,
		`{"max_tokens":10,"max_completion_tokens":900,"n":2.0}`: 900,
		`{"max_tokens":null,"n":null}`:                          0,
	} {
		require.Equal(t, want, estimate(t, driver.DoorOpenAIChat, body).MaxOutputTokens, body)
	}
	require.Equal(t, int64(100000), estimate(t, driver.DoorOpenAIResponses, `{"max_output_tokens":1e5}`).MaxOutputTokens)
	for door, fields := range map[driver.Door][]string{
		driver.DoorOpenAIChat:      {"max_tokens", "max_completion_tokens", "n"},
		driver.DoorOpenAIResponses: {"max_output_tokens"},
	} {
		for _, field := range fields {
			for _, value := range []string{"0", "-5", `"100"`, "true", "[1]"} {
				body := []byte(`{"model":"a","` + field + `":` + value + `}`)
				_, err := New().Estimate(driver.Request{Door: door, Body: body})
				refused(t, err, "field", field)
				_, err = New().Build(context.Background(), driver.Request{Door: door, Body: body}, target)
				refused(t, err, "field", field)
			}
		}
	}
}

func TestBackground_Refused(t *testing.T) {
	body := []byte(`{"model":"a","background":true}`)
	for _, req := range []driver.Request{
		{Door: driver.DoorOpenAIResponses, Body: body},
		{Door: driver.DoorNative, Path: "responses", Body: body},
	} {
		_, err := New().Build(context.Background(), req, target)
		refused(t, err, "feature", "background")
	}
	_, out := build(t, driver.Request{Door: driver.DoorOpenAIResponses, Body: []byte(`{"model":"a","background":false}`)})
	require.Contains(t, out, `"background":false`)
}

func TestModelNameReplaced_InResponse(t *testing.T) {
	in := `data: {"type":"response.created","response":{"model":"up","x":{"model":"inner"}}}` + "\n\n"
	require.Equal(t, strings.Replace(in, `"up"`, `"asked"`, 1), string(driver.ReplaceModel([]byte(in), "asked")))
}

func TestDescribe_ShapeOfTheRoute(t *testing.T) {
	raw, err := json.Marshal(New().Describe())
	require.NoError(t, err)
	var got struct {
		Name    string
		Doors   []string
		BaseURL map[string]any `json:"base_url"`
		Options []map[string]any
		Models  []map[string]any
	}
	require.NoError(t, json.Unmarshal(raw, &got))
	require.Equal(t, "openai", got.Name)
	require.Len(t, got.Doors, 4)
	require.Equal(t, map[string]any{"free": true}, got.BaseURL)
	require.Equal(t, map[string]any{"name": "organization", "label": "Organization", "type": "string", "required": false}, got.Options[0])
	m := got.Models[0]
	require.ElementsMatch(t, []string{"upstream_model", "doors", "context_tokens", "output_tokens", "prices"}, keys(m))
	require.Equal(t, []any{
		map[string]any{"tier_from": 0.0, "credits": 8e6, "per": 1e6},
		map[string]any{"tier_from": 272001.0, "credits": 16e6, "per": 1e6},
	}, m["prices"].(map[string]any)["input_token"])
}

func keys(m map[string]any) (out []string) {
	for k := range m {
		out = append(out, k)
	}
	return out
}

// What is not plain text of a message is paid for too, and is counted from its characters.
func TestEstimate_CountsWhatIsNotPlainText(t *testing.T) {
	long := strings.Repeat("a", 3000)
	for door, bodies := range map[driver.Door][]string{
		driver.DoorOpenAIChat: {
			`{"messages":[{"role":"user","name":"L","content":"x"}]}`,
			`{"messages":[{"tool_call_id":"L","role":"tool","content":"x"}]}`,
			`{"messages":[{"tool_calls":[{"function":{"name":"L"}}]}]}`,
			`{"response_format":{"type":"json_schema","json_schema":{"schema":{"description":"L"}}}}`,
			`{"prediction":{"type":"content","content":"L"}}`,
			`{"messages":[{"content":[{"type":"input_audio","input_audio":{"data":"L"}}]}]}`,
			`{"messages":[{"content":[{"type":"image_url","image_url":{"url":"https://x.test/L"}}]}]}`,
		},
		driver.DoorOpenAIResponses: {
			`{"text":{"format":{"type":"json_schema","schema":{"description":"L"}}}}`,
			`{"input":[{"type":"custom_tool_call","input":"L"}]}`,
		},
	} {
		for _, body := range bodies {
			body = strings.Replace(body, "L", long, 1)
			require.GreaterOrEqual(t, estimate(t, door, body).InputTokens, int64(1000), body[:60])
		}
	}
	// The base64 data of a picture or a file is not counted as characters.
	for door, body := range map[driver.Door]string{
		driver.DoorOpenAIChat: `{"messages":[{"content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,L"}},` +
			`{"type":"file","file":{"file_data":"data:application/pdf;base64,L"}}]}]}`,
		driver.DoorOpenAIResponses: `{"input":[{"content":[{"type":"input_image","image_url":"data:image/png;base64,L"},` +
			`{"type":"input_file","file_data":"data:application/pdf;base64,L"}]}]}`,
	} {
		require.Less(t, estimate(t, door, strings.ReplaceAll(body, "L", long)).InputTokens, int64(100), door)
	}
}
