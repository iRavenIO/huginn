package anthropic

import (
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/errs"

	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/driver/drivertest"
)

const native = `{"model":"n", "max_tokens":50,"messages":[{"role":"user","content":"Hello <&>"}], "stream":true}`

func TestFromChat_anthropic(t *testing.T) { drivertest.Run(t, New()) }

func TestBuild_BodyUnchangedButModel(t *testing.T) {
	out, err := drivertest.Build(t, New(), drivertest.Request(driver.DoorAnthropicMessages, native), "claude-up")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(out.Body)
	if want := strings.Replace(native, `"n"`, `"claude-up"`, 1); string(body) != want {
		t.Errorf("body %s", body)
	}
}

func TestBuild_DropsOdinHeadersAndCallerCredential(t *testing.T) {
	for _, door := range []driver.Door{driver.DoorAnthropicMessages, driver.DoorOpenAIChat} {
		req := drivertest.Request(door, native)
		req.Header.Set("Authorization", "Bearer caller")
		req.Header.Set("X-Api-Key", "caller")
		req.Header.Set("Odin-Policy", "split")
		req.Header.Set("Cookie", "a=b")
		req.Header.Set("Anthropic-Beta", "some-beta")
		out, err := drivertest.Build(t, New(), req, "claude-up")
		if err != nil {
			t.Fatal(err)
		}
		h := out.Header
		if h.Get("x-api-key") != drivertest.Secret || h.Get("Authorization") != "" || h.Get("Odin-Policy") != "" || h.Get("Cookie") != "" {
			t.Errorf("%s headers %v", door, h)
		}
		if h.Get("anthropic-version") == "" || (h.Get("anthropic-beta") == "some-beta") != (door == driver.DoorAnthropicMessages) {
			t.Errorf("%s version and beta %v", door, h)
		}
	}
}

// What would be charged in a way the units cannot count is refused.
func TestBuild_UncountableCostRefused(t *testing.T) {
	for feature, extra := range map[string]string{
		"speed":          `"speed":"fast"`,
		"inference_geo":  `"inference_geo":"us"`,
		"fallbacks":      `"fallbacks":[{"model":"x"}]`,
		"server_tool":    `"tools":[{"type":"web_search_20260318","name":"web_search"}]`,
		"cache_ttl":      `"system":[{"type":"text","text":"a","cache_control":{"type":"ephemeral","ttl":"1h"}}]`,
		"context_manage": `"context_management":{"edits":[{"type":"compact_20260112"}]}`,
		"spelled":        `"tools":[{"type":"web_search_20260318","Type":"custom"}]`,
	} {
		body := `{"model":"n","max_tokens":5,"messages":[],` + extra + `}`
		_, err := drivertest.Build(t, New(), drivertest.Request(driver.DoorAnthropicMessages, body), "claude-up")
		if feature == "context_manage" {
			feature = "compaction"
		}
		if feature == "spelled" {
			feature = "server_tool"
		}
		drivertest.Refused(t, err, feature)
	}
}

func TestTranslation_UnsupportedFeatureRefused(t *testing.T) {
	for feature, extra := range map[string]string{
		"n": `"n":2`, "response_format": `"response_format":{"type":"json_object"}`, "logit_bias": `"logit_bias":{"1":2}`,
		"temperature": `"temperature":0`, "top_p": `"top_p":1`, "functions": `"functions":[]`, "Max_Tokens": `"Max_Tokens":5`,
		"max_tokens": `"seed":null`,
	} {
		body := `{"model":"n","messages":[{"role":"user","content":"a"}],` + extra + `}`
		_, err := drivertest.Build(t, New(), drivertest.Request(driver.DoorOpenAIChat, body), "unknown-model")
		drivertest.Refused(t, err, feature)
	}
	for feature, message := range map[string]string{
		"input_audio": `{"role":"user","content":[{"type":"input_audio","input_audio":{}}]}`,
		"name":        `{"role":"user","name":"a","content":"a"}`,
		"image_url":   `{"role":"user","content":[{"type":"image_url","image_url":{"url":"file:///etc/passwd"}}]}`,
	} {
		body := `{"model":"n","max_tokens":5,"messages":[` + message + `]}`
		_, err := drivertest.Build(t, New(), drivertest.Request(driver.DoorOpenAIChat, body), "claude-up")
		drivertest.Refused(t, err, feature)
	}
}

func TestEffort_NoLevelIsChangedInSilence(t *testing.T) {
	build := func(model, effort string) error {
		body := `{"model":"n","max_tokens":5,"messages":[{"role":"user","content":"a"}],"reasoning_effort":` + effort + `}`
		_, err := drivertest.Build(t, New(), drivertest.Request(driver.DoorOpenAIChat, body), model)
		return err
	}
	for _, m := range known() {
		require.NoError(t, build(m.UpstreamModel, `"xhigh"`), m.UpstreamModel)
		for _, other := range []string{"none", "minimal", "High", "highest"} {
			err := build(m.UpstreamModel, `"`+other+`"`)
			drivertest.Refused(t, err, "reasoning_effort")
			var e *errs.Error
			require.ErrorAs(t, err, &e)
			require.Equal(t, other, e.Details["value"])
		}
	}
	drivertest.Refused(t, build("a-model-not-in-the-list", `"high"`), "reasoning_effort")
	require.NoError(t, build("a-model-not-in-the-list", `null`))
	require.Error(t, build("claude-opus-5-6", `""`))
	require.Error(t, build("claude-opus-5-6", `3`))
}

func TestStopReasons(t *testing.T) {
	for stop, want := range map[string]string{"end_turn": "stop", "stop_sequence": "stop", "max_tokens": "length",
		"model_context_window_exceeded": "length", "tool_use": "tool_calls", "refusal": "content_filter",
		"pause_turn": "", "schema_enforcement_failed": "", "something_new": ""} {
		req := drivertest.Request(driver.DoorOpenAIChat, `{"model":"n","max_tokens":5,"messages":[{"role":"user","content":"a"}]}`)
		reply := `{"id":"m","content":[],"stop_reason":"` + stop + `","usage":{"input_tokens":3,"output_tokens":2}}`
		got, u, err := answer(t, req, 200, "application/json", reply)
		var out struct {
			Choices []struct {
				Finish string `json:"finish_reason"`
			} `json:"choices"`
		}
		_ = json.Unmarshal(got, &out)
		if want == "" && err == nil || want != "" && (err != nil || len(out.Choices) != 1 || out.Choices[0].Finish != want) {
			t.Errorf("%s: %s %v", stop, got, err)
		}
		if u != (driver.Usage{InputToken: 3, OutputToken: 2}) {
			t.Errorf("%s: what was used is counted even when the answer is refused: %+v", stop, u)
		}
	}
}

func answer(t *testing.T, req driver.Request, status int, contentType, reply string) ([]byte, driver.Usage, error) {
	t.Helper()
	out, err := drivertest.Build(t, New(), req, "claude-up")
	if err != nil {
		t.Fatal(err)
	}
	a, err := New().Read(req, drivertest.Response(out, status, contentType, reply))
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := drivertest.Drain(a)
	return got, a.Usage(), err
}

const started = "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m\",\"model\":\"claude-up\"," +
	"\"usage\":{\"input_tokens\":10,\"cache_read_input_tokens\":4,\"output_tokens\":1}}}\n\n"

const delta = "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"abcdefghi\"}}\n\n"

func TestRead_Plain_Usage(t *testing.T) {
	reply := `{"usage":{"input_tokens":10,"cache_read_input_tokens":4,"cache_creation_input_tokens":15,` +
		`"cache_creation":{"ephemeral_5m_input_tokens":10,"ephemeral_1h_input_tokens":5},"output_tokens":20,"output_tokens_details":{"thinking_tokens":8}}}`
	_, u, err := answer(t, drivertest.Request(driver.DoorAnthropicMessages, native), 200, "application/json", reply)
	// A token written for an hour costs 8/5 of one written for five minutes.
	if want := (driver.Usage{InputToken: 10, CachedInputToken: 4, CacheWriteToken: 18, OutputToken: 12, ReasoningToken: 8}); err != nil || u != want {
		t.Errorf("%+v %v", u, err)
	}
	// Steps of a compaction are not in the totals.
	reply = `{"usage":{"input_tokens":10,"output_tokens":2,"iterations":[{"input_tokens":100,"output_tokens":30},{"input_tokens":10,"output_tokens":2}]}}`
	_, u, _ = answer(t, drivertest.Request(driver.DoorAnthropicMessages, native), 200, "application/json", reply)
	if want := (driver.Usage{InputToken: 110, OutputToken: 32}); u != want {
		t.Errorf("iterations %+v", u)
	}
}

// A stream that stops early keeps the input the provider counted and estimates the output.
func TestRead_Stream_EndsEarly(t *testing.T) {
	for _, door := range []driver.Door{driver.DoorAnthropicMessages, driver.DoorOpenAIChat} {
		for _, tail := range []string{"", "event: con", "event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"secret words\"}}\n\n", "data: {broken\n\n"} {
			got, u, err := answer(t, drivertest.Request(door, native), 200, "text/event-stream", started+delta+tail)
			if err == nil || strings.Contains(string(got)+err.Error(), "secret words") {
				t.Errorf("%s %q: %v %s", door, tail, err, got)
			}
			if want := (driver.Usage{InputToken: 10, CachedInputToken: 4, OutputToken: 3, Estimated: true}); u != want {
				t.Errorf("%s %q: %+v", door, tail, u)
			}
		}
	}
}

func TestRead_NoUsage_Estimated(t *testing.T) {
	req := drivertest.Request(driver.DoorAnthropicMessages, native)
	_, u, _ := answer(t, req, 200, "text/event-stream", delta)
	est, _ := New().Estimate(req)
	if want := (driver.Usage{InputToken: est.InputTokens, OutputToken: 3, Estimated: true}); u != want || est.InputTokens == 0 {
		t.Errorf("%+v", u)
	}
}

func TestRead_Refusal(t *testing.T) {
	body := `{"type":"error","error":{"type":"invalid_request_error","message":"no ` + drivertest.Secret + ` here"}}`
	for door, shape := range map[driver.Door]string{driver.DoorAnthropicMessages: `"type":"error"`, driver.DoorOpenAIChat: `"param":null`} {
		got, u, err := answer(t, drivertest.Request(door, native), 400, "application/json", body)
		if err != nil || u != (driver.Usage{}) || strings.Contains(string(got), drivertest.Secret) ||
			!strings.Contains(string(got), shape) || !strings.Contains(string(got), "[removed]") {
			t.Errorf("%s: %s %v %+v", door, got, err, u)
		}
		got, _, _ = answer(t, drivertest.Request(door, native), 401, "application/json", body)
		if strings.Contains(string(got), "here") {
			t.Errorf("%s: a refusal of the key is not passed on: %s", door, got)
		}
	}
}

func TestModelNameReplaced_OtherBytesKept(t *testing.T) {
	got := string(driver.ReplaceModel([]byte(started), "mine"))
	if want := strings.Replace(started, `"claude-up"`, `"mine"`, 1); got != want {
		t.Errorf("%q", got)
	}
}

func TestContract(t *testing.T) {
	drivertest.Classify(t, New())
	drivertest.ErrorShapes(t, New())
	drivertest.TextParts(t, New(), driver.DoorOpenAIChat, `{"messages":[{"role":"user","content":"one"}]}`, "one")
	drivertest.TextParts(t, New(), driver.DoorAnthropicMessages,
		`{"system":"s","messages":[{"role":"user","content":[{"type":"text","text":"t"},{"type":"tool_result","content":"r"}]},`+
			`{"role":"assistant","content":[{"type":"tool_use","input":{"a":["u"]}}]}]}`, "s", "t", "r", "u")
}

func TestEstimate(t *testing.T) {
	for door, body := range map[driver.Door]string{
		driver.DoorAnthropicMessages: `{"max_tokens":50,"tools":[{}],"messages":[{"role":"user","content":[{"type":"image","source":{"type":"base64","data":"` + strings.Repeat("A", 3000) + `"}}]}]}`,
		driver.DoorOpenAIChat:        `{"max_tokens":50,"tools":[{"type":"function","function":{"name":"a"}}],"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,` + strings.Repeat("A", 3000) + `"}}]}]}`,
	} {
		e, err := New().Estimate(drivertest.Request(door, body))
		if err != nil || e.MaxOutputTokens != 50 || !e.HasTools || !e.HasImages || e.InputTokens == 0 || e.InputTokens > 100 {
			t.Errorf("%s %+v %v", door, e, err)
		}
	}
}

func FuzzStream(f *testing.F) {
	f.Add(started + delta + "event: message_delta\ndata: {\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":3}}\n\n")
	f.Add("data: {\"type\":\"content_block_start\",\"content_block\":{\"type\":\"tool_use\"}}\n\n")
	drivertest.Fuzz(f, New(), "claude-up", driver.DoorAnthropicMessages, driver.DoorOpenAIChat)
}
