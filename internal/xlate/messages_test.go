package xlate

import (
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/driver/drivertest"
	"github.com/iRavenIO/huginn/internal/driver/openai"
)

func translated() Messages { return NewMessages(openai.New()) }

func TestMessagesToChat(t *testing.T) { drivertest.Run(t, translated()) }

func request(body string) driver.Request {
	return drivertest.Request(driver.DoorAnthropicMessages, body)
}

func TestTranslation_UnsupportedFeatureRefused(t *testing.T) {
	for feature, extra := range map[string]string{
		"thinking": `"thinking":{"type":"adaptive"}`, "top_k": `"top_k":5`, "output_config": `"output_config":{"effort":"low"}`,
		"speed": `"speed":"fast"`, "Max_Tokens": `"Max_Tokens":9`, "server_tool": `"tools":[{"type":"web_search_20260318","name":"a"}]`,
	} {
		_, err := drivertest.Build(t, translated(), request(`{"model":"n","max_tokens":5,"messages":[],`+extra+`}`), "m")
		drivertest.Refused(t, err, feature)
	}
	for feature, message := range map[string]string{
		"document":                  `{"role":"user","content":[{"type":"document","source":{}}]}`,
		"thinking":                  `{"role":"assistant","content":[{"type":"thinking","thinking":"a"}]}`,
		"redacted_thinking":         `{"role":"assistant","content":[{"type":"redacted_thinking","data":"a"}]}`,
		"tool_result.image":         `{"role":"user","content":[{"type":"tool_result","tool_use_id":"a","content":[{"type":"image"}]}]}`,
		"tool_result_after_content": `{"role":"user","content":[{"type":"text","text":"a"},{"type":"tool_result","tool_use_id":"a"}]}`,
		"image_source":              `{"role":"user","content":[{"type":"image","source":{"type":"file","file_id":"a"}}]}`,
		"role":                      `{"role":"system","content":"a"}`,
	} {
		_, err := drivertest.Build(t, translated(), request(`{"model":"n","max_tokens":5,"messages":[`+message+`]}`), "m")
		drivertest.Refused(t, err, feature)
	}
}

// sent is what goes out for a request with these members beside its model and limit.
func sent(t *testing.T, members string) string {
	t.Helper()
	out, err := drivertest.Build(t, translated(), request(`{"model":"n","max_tokens":5,`+members+`}`), "m")
	if err != nil {
		t.Fatalf("%s: %v", members, err)
	}
	body, _ := io.ReadAll(out.Body)
	return string(body)
}

// A wish about price is left out wherever it stands.
func TestTranslation_CacheControlLeftOut(t *testing.T) {
	const c = `,"cache_control":{"type":"ephemeral","ttl":"1h"}`
	with := `"system":[{"type":"text","text":"s"` + c + `}],"tools":[{"name":"f","input_schema":{}` + c + `}],"messages":[` +
		`{"role":"user","content":[{"type":"text","text":"u"` + c + `},{"type":"image","source":{"type":"url","url":"https://a.test/b"}` + c + `}]},` +
		`{"role":"assistant","content":[{"type":"tool_use","id":"i","name":"f","input":{}` + c + `}]},` +
		`{"role":"user","content":[{"type":"tool_result","tool_use_id":"i","content":[{"type":"text","text":"r"` + c + `}]` + c + `}]}]` + c
	if got, want := sent(t, with), sent(t, strings.ReplaceAll(with, c, "")); got != want || strings.Contains(got, "cache_control") {
		t.Errorf("%s\n%s", got, want)
	}
}

func TestTranslation_Thinking(t *testing.T) {
	if got := sent(t, `"thinking":{"type":"disabled"},"messages":[]`); strings.Contains(got, "thinking") {
		t.Error(got)
	}
	for _, kind := range []string{`{"type":"enabled","budget_tokens":2000}`, `{"type":"adaptive"}`, `{"type":"disabled","x":1}`} {
		_, err := drivertest.Build(t, translated(), request(`{"model":"n","max_tokens":5,"messages":[],"thinking":`+kind+`}`), "m")
		drivertest.Refused(t, err, "thinking")
	}
}

// The model learns that a tool failed from the words of the result.
func TestTranslation_ToolError(t *testing.T) {
	result := func(more string) string {
		return `"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"i"` + more + `}]}]`
	}
	for more, want := range map[string]string{
		`,"is_error":true,"content":"no file"`:                          `"content":"Error: no file"`,
		`,"is_error":true,"content":[{"type":"text","text":"no file"}]`: `"text":"Error: no file"`,
		`,"is_error":true`:                   `"content":"Error: "`,
		`,"is_error":true,"content":[]`:      `"content":"Error: "`,
		`,"is_error":false,"content":"fine"`: `"content":"fine"`,
	} {
		if got := sent(t, result(more)); !strings.Contains(got, want) {
			t.Errorf("%s: %s", more, got)
		}
	}
}

func ask(t *testing.T, stream bool, status int, contentType, reply string) ([]byte, driver.Usage, error) {
	t.Helper()
	body := `{"model":"n","max_tokens":5,"messages":[{"role":"user","content":"a"}]}`
	if stream {
		body = `{"stream":true,` + body[1:]
	}
	req := request(body)
	out, err := drivertest.Build(t, translated(), req, "gpt-test")
	if err != nil {
		t.Fatal(err)
	}
	a, err := translated().Read(req, drivertest.Response(out, status, contentType, reply))
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := drivertest.Drain(a)
	return got, a.Usage(), err
}

func TestStopReasons(t *testing.T) {
	for finish, want := range map[string]string{"stop": "end_turn", "length": "max_tokens", "tool_calls": "tool_use",
		"content_filter": "refusal", "function_call": "", "something_new": ""} {
		reply := `{"choices":[{"message":{"content":"a"},"finish_reason":"` + finish + `"}],"usage":{"prompt_tokens":3,"completion_tokens":2}}`
		got, u, err := ask(t, false, 200, "application/json", reply)
		var out struct {
			Stop string `json:"stop_reason"`
		}
		_ = json.Unmarshal(got, &out)
		if want == "" && err == nil || want != "" && (err != nil || out.Stop != want) {
			t.Errorf("%s: %s %v", finish, got, err)
		}
		if u != (driver.Usage{InputToken: 3, OutputToken: 2}) {
			t.Errorf("%s: %+v", finish, u)
		}
	}
}

const piece = "data: {\"id\":\"c\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"abcdefghi\"}}]}\n\n"

func TestRead_Stream_EndsEarly(t *testing.T) {
	// The last one ends without saying why.
	for _, tail := range []string{"", "data: {\"cho", "data: {broken\n\n", "data: {\"error\":{\"message\":\"secret words\"}}\n\n", "data: [DONE]\n\n"} {
		got, u, err := ask(t, true, 200, "text/event-stream", piece+tail)
		if err == nil || strings.Contains(string(got)+err.Error(), "secret words") || strings.Contains(string(got), "message_stop") {
			t.Errorf("%q: %v %s", tail, err, got)
		}
		if u.OutputToken != 3 || !u.Estimated || u.InputToken == 0 {
			t.Errorf("%q: %+v", tail, u)
		}
	}
}

func TestRead_Refusal(t *testing.T) {
	body := `{"error":{"message":"no ` + drivertest.Secret + ` here"}}`
	got, u, err := ask(t, false, 400, "application/json", body)
	if err != nil || u != (driver.Usage{}) || strings.Contains(string(got), drivertest.Secret) ||
		!strings.Contains(string(got), `"type":"error"`) || !strings.Contains(string(got), "[removed]") {
		t.Errorf("%s %v", got, err)
	}
}

func TestContract(t *testing.T) {
	drivertest.Classify(t, translated())
	drivertest.ErrorShapes(t, translated())
	drivertest.TextParts(t, translated(), driver.DoorAnthropicMessages, `{"system":"s","messages":[{"role":"user","content":"u"}]}`, "s", "u")
	e, err := translated().Estimate(request(`{"max_tokens":7,"messages":[{"role":"user","content":"abcdef"}]}`))
	if err != nil || e.MaxOutputTokens != 7 || e.InputTokens == 0 {
		t.Errorf("%+v %v", e, err)
	}
	if d := translated().Describe(); len(d.Doors) != 5 || len(d.Models[0].Doors) != 3 {
		t.Errorf("%v %v", d.Doors, d.Models[0].Doors)
	}
}

func FuzzStream(f *testing.F) {
	f.Add(piece + "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"t\"}]},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n")
	drivertest.Fuzz(f, translated(), "gpt-test", driver.DoorAnthropicMessages)
}
