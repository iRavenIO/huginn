//go:build integration

package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/textproto"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/logx"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/driver/fake"
)

const (
	marker = "zq7marker@example.com"
	emails = `{"detector":"email"}`
)

func guarded(id string, position int64, stage, action, mode, detectors string, names ...string) domain.Guard {
	return domain.Guard{ID: id, Position: position, Kind: "pattern", Stage: stage, Action: action, StreamMode: mode,
		OnError: "refuse", Enabled: true, Names: names, Config: json.RawMessage(`{"detectors":[` + detectors + `]}`)}
}

// with is a harness with guards, at the level content, so that traces can be read.
func with(t *testing.T, o options, list ...domain.Guard) *harness {
	t.Helper()
	o.edit = func(rows *domain.Rows) { rows.Guards = list }
	if o.driver != "" && o.doors == nil {
		o.doors = []string{"native"}
	}
	h := newHarness(t, o)
	h.capture(map[string]any{"saga.capture": "content"})
	return h
}

// text is a JSON string that holds the marker.
func text(before string) string {
	b, _ := json.Marshal(before + " " + marker + " end")
	return string(b)
}

var usageTail = []string{`{"model":"up-alpha","choices":[],"usage":{"prompt_tokens":2,"completion_tokens":3}}`, "[DONE]"}

// pieces cuts a text into events of a chat, the marker across two of them.
func pieces(field, value string) []string {
	var out []string
	for at := 0; at < len(value); at += 7 {
		delta, _ := json.Marshal(map[string]any{field: value[at:min(at+7, len(value))]})
		out = append(out, `{"model":"up-alpha","choices":[{"index":0,"delta":`+string(delta)+`}]}`)
	}
	return out
}

func toolPieces(arguments string) []string {
	out := []string{`{"model":"up-alpha","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"send","arguments":""}}]}}]}`}
	for at := 0; at < len(arguments); at += 5 {
		a, _ := json.Marshal(arguments[at:min(at+5, len(arguments))])
		out = append(out, `{"model":"up-alpha","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":`+string(a)+`}}]}}]}`)
	}
	return out
}

// streamOf is a whole chat stream: thinking, text, a tool call and the end.
func streamOf(thinking, content, arguments string) []string {
	out := pieces("reasoning_content", thinking)
	out = append(out, pieces("content", content)...)
	out = append(out, toolPieces(arguments)...)
	out = append(out, `{"model":"up-alpha","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`)
	return append(out, usageTail...)
}

// joined puts the text of the events of a stream together by the name of its field, for every format.
func joined(t *testing.T, stream string) map[string]string {
	t.Helper()
	out := map[string]string{}
	events := driver.NewEvents(strings.NewReader(stream), 1<<20)
	for {
		ev, err := events.Next()
		if err != nil {
			require.ErrorIs(t, err, io.EOF)
			return out
		}
		var m struct {
			Type    string          `json:"type"`
			Delta   json.RawMessage `json:"delta"`
			Choices []struct {
				Delta struct {
					Content   string `json:"content"`
					Reasoning string `json:"reasoning_content"`
					Calls     []struct {
						Function struct {
							Arguments string `json:"arguments"`
						} `json:"function"`
					} `json:"tool_calls"`
				} `json:"delta"`
			} `json:"choices"`
		}
		if json.Unmarshal(ev.Data, &m) != nil {
			continue
		}
		for _, c := range m.Choices {
			out["content"] += c.Delta.Content
			out["reasoning_content"] += c.Delta.Reasoning
			for _, call := range c.Delta.Calls {
				out["arguments"] += call.Function.Arguments
			}
		}
		var piece string
		if json.Unmarshal(m.Delta, &piece) == nil && m.Type != "" {
			out[m.Type] += piece
		}
		var block struct {
			Text    string `json:"text"`
			Partial string `json:"partial_json"`
		}
		if m.Type == "content_block_delta" && json.Unmarshal(m.Delta, &block) == nil {
			out["content"] += block.Text
			out["arguments"] += block.Partial
		}
	}
}

// each is one door with a request that holds the marker wherever a caller can write text.
type each struct {
	name, path, driver, request string
}

func inputs() []each {
	chatBody := `"messages":[{"role":"system","content":` + text("system") + `},{"role":"user","content":[{"type":"text","text":` + text("part") + `}]},` +
		`{"role":"assistant","reasoning_content":` + text("thought") + `,"tool_calls":[{"id":"c","type":"function","function":{"name":"f","arguments":` +
		string(must(`{"to":"`+marker+`"}`)) + `}}]},{"role":"tool","tool_call_id":"c","content":` + text("result") + `}]`
	messages := `"max_tokens":20,"system":` + text("system") + `,"messages":[{"role":"user","content":` + text("user") + `},` +
		`{"role":"assistant","content":[{"type":"tool_use","id":"t","name":"f","input":{"to":"` + marker + `"}}]},` +
		`{"role":"user","content":[{"type":"tool_result","tool_use_id":"t","content":` + text("result") + `}]}]`
	gemini := `{"model":"house","systemInstruction":{"parts":[{"text":` + text("system") + `}]},"contents":[{"role":"user","parts":[{"text":` + text("user") +
		`}]},{"role":"model","parts":[{"functionCall":{"name":"f","args":{"to":"` + marker + `"}}}]}]}`
	return []each{
		{"chat", path, "", `{"model":"house",` + chatBody + `}`},
		{"chat stream", path, "", `{"model":"house","stream":true,` + chatBody + `}`},
		{"messages", "/huginn/v1/messages", "", `{"model":"house",` + messages + `}`},
		{"messages stream", "/huginn/v1/messages", "", `{"model":"house","stream":true,` + messages + `}`},
		{"responses", "/huginn/v1/responses", "", `{"model":"house","instructions":` + text("system") + `,"input":[{"role":"user","content":` + text("user") +
			`},{"type":"function_call","call_id":"c","name":"f","arguments":` + string(must(`{"to":"`+marker+`"}`)) + `},{"type":"function_call_output","call_id":"c","output":` + text("result") + `}]}`},
		{"embeddings", "/huginn/v1/embeddings", "", `{"model":"house","input":[` + text("one") + `,` + text("two") + `]}`},
		{"native completions", "/huginn/p/fake/completions", "", `{"model":"house","prompt":` + text("prompt") + `}`},
		{"native moderations", "/huginn/p/fake/moderations", "", `{"model":"house","input":` + text("input") + `}`},
		{"native gemini", "/huginn/p/gemini/generateContent", "gemini", gemini},
		{"native anthropic", "/huginn/p/anthropic/v1/messages", "anthropic", `{"model":"house",` + messages + `}`},
		{"native minimax", "/huginn/p/minimax/chat/completions", "minimax", `{"model":"house",` + chatBody + `}`},
	}
}

func must(s string) []byte { b, _ := json.Marshal(s); return b }

// answerFor scripts an answer the door can read, with no find in it.
func answerFor(e each) fake.Answer {
	switch {
	case strings.HasSuffix(e.path, "embeddings"):
		return fake.Answer{Body: `{"data":[{"embedding":[1]}],"usage":{"prompt_tokens":1}}`}
	case strings.Contains(e.path, "gemini"):
		return fake.Answer{Body: `{"candidates":[{"content":{"parts":[{"text":"ok"}]}}],"usageMetadata":{"promptTokenCount":1,"candidatesTokenCount":1}}`}
	case strings.Contains(e.path, "anthropic"):
		return fake.Answer{Body: `{"type":"message","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`}
	case strings.HasSuffix(e.path, "responses"):
		return fake.Answer{Body: `{"status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}}`}
	case strings.Contains(e.request, `"stream":true`):
		return fake.Answer{Events: append([]string{`{"model":"up-alpha","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}`}, usageTail...)}
	}
	return fake.Answer{Body: `{"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`}
}

func (h *harness) sendTo(e each) (*http.Response, string) {
	h.t.Helper()
	resp := h.request(h.t.Context(), h.key, e.path, e.request)
	return resp, read(h.t, resp)
}

// traced is everything that was published of the calls, as one text.
func (h *harness) traced() (string, []traceRecord) {
	h.t.Helper()
	traces := h.traces()
	var b bytes.Buffer
	for _, subject := range []string{Settled, TraceSubject} {
		for _, s := range h.queue.Sent(subject) {
			raw, err := json.Marshal(s.Message.Data)
			require.NoError(h.t, err)
			b.Write(raw)
		}
	}
	return b.String(), traces
}

func TestInput_Mask_BodySentIsMasked(t *testing.T) {
	for _, e := range inputs() {
		t.Run(e.name, func(t *testing.T) {
			h := with(t, options{driver: e.driver}, guarded("grd_1", 10, "input", "mask", "hold", emails))
			h.a.Script(answerFor(e))
			resp, body := h.sendTo(e)
			require.Equal(t, 200, resp.StatusCode, body)
			h.g.calls.Wait()
			asked := h.a.Asked()
			require.Len(t, asked, 1)
			assert.NotContains(t, string(asked[0].Body), "zq7marker")
			assert.Contains(t, string(asked[0].Body), "[email]")
			assert.True(t, json.Valid(asked[0].Body))
			published, traces := h.traced()
			assert.NotContains(t, published, "zq7marker")
			require.Len(t, traces, 1)
			assert.Contains(t, traces[0].Input, "[email]")
			assert.Equal(t, []any{map[string]any{"guard": "grd_1", "action": "mask", "detector": "email", "stage": "input"}}, traces[0].Guards)
		})
	}
}

func TestInput_Refuse(t *testing.T) {
	for _, e := range inputs() {
		t.Run(e.name, func(t *testing.T) {
			h := with(t, options{driver: e.driver}, guarded("grd_1", 10, "input", "refuse", "hold", emails))
			resp, body := h.sendTo(e)
			require.Equal(t, 400, resp.StatusCode, body)
			assert.Contains(t, body, `"guard_refused"`)
			assert.Contains(t, body, `"details":{"detector":"email","guard":"grd_1"}`)
			assert.NotContains(t, body, "zq7marker")
			h.g.calls.Wait()
			assert.Empty(t, h.a.Asked())
			assert.Empty(t, h.counting())
			assert.Zero(t, h.counted())
		})
	}
}

func TestInput_Flag(t *testing.T) {
	for _, e := range inputs() {
		t.Run(e.name, func(t *testing.T) {
			h := with(t, options{driver: e.driver}, guarded("grd_1", 10, "input", "flag", "hold", emails))
			h.a.Script(answerFor(e))
			resp, body := h.sendTo(e)
			require.Equal(t, 200, resp.StatusCode, body)
			h.g.calls.Wait()
			assert.Contains(t, string(h.a.Asked()[0].Body), marker)
			_, traces := h.traced()
			require.Len(t, traces, 1)
			assert.Equal(t, []any{map[string]any{"guard": "grd_1", "action": "flag", "detector": "email", "stage": "input"}}, traces[0].Guards)
		})
	}
}

// reply is a door with an answer that holds the marker in the text, in the thinking and in the arguments.
type reply struct {
	each
	answer fake.Answer
	stream bool
}

func replies() []reply {
	args := `{"to":"` + marker + `","n":1}`
	chatPlain := `{"choices":[{"index":0,"message":{"role":"assistant","content":` + text("said") + `,"reasoning_content":` + text("thought") +
		`,"refusal":` + text("no") + `,"tool_calls":[{"id":"c","type":"function","function":{"name":"send","arguments":` + string(must(args)) +
		`}}]},"logprobs":{"content":[{"token":"zq7marker"}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":2,"completion_tokens":3}}`
	chatStream := streamOf("thought "+marker+" end", "said "+marker+" end", args)
	part := `{"type":"output_text","text":` + text("said") + `,"logprobs":[{"token":"zq7marker"}]}`
	item := `{"type":"message","id":"m","content":[` + part + `]}`
	call := `{"type":"function_call","id":"f","call_id":"c","name":"send","arguments":` + string(must(args)) + `}`
	done := `{"status":"completed","instructions":"x","output":[` + item + `,` + call + `],"usage":{"input_tokens":2,"output_tokens":3}}`
	said := "said " + marker + " end"
	responses := []string{`{"type":"response.created","response":{"output":[]}}`}
	for at := 0; at < len(said); at += 7 {
		responses = append(responses, `{"type":"response.output_text.delta","item_id":"m","output_index":0,"content_index":0,"delta":`+string(must(said[at:min(at+7, len(said))]))+`}`)
	}
	responses = append(responses, `{"type":"response.output_text.done","item_id":"m","output_index":0,"content_index":0,"text":`+string(must(said))+`}`)
	for at := 0; at < len(args); at += 5 {
		responses = append(responses, `{"type":"response.function_call_arguments.delta","item_id":"f","output_index":1,"delta":`+string(must(args[at:min(at+5, len(args))]))+`}`)
	}
	responses = append(responses, `{"type":"response.function_call_arguments.done","item_id":"f","output_index":1,"arguments":`+string(must(args))+`}`,
		`{"type":"response.output_item.done","output_index":0,"item":`+item+`}`, `{"type":"response.completed","response":`+done+`}`)
	ask := `"messages":[{"role":"user","content":"hello"}]`
	messages := `"max_tokens":20,` + ask
	return []reply{
		{each{"chat", path, "", `{"model":"house",` + ask + `}`}, fake.Answer{Body: chatPlain}, false},
		{each{"chat stream", path, "", `{"model":"house","stream":true,` + ask + `}`}, fake.Answer{Events: chatStream}, true},
		{each{"messages", "/huginn/v1/messages", "", `{"model":"house",` + messages + `}`},
			fake.Answer{Body: `{"choices":[{"index":0,"message":{"role":"assistant","content":` + text("said") + `,"tool_calls":[{"id":"c","function":{"name":"send","arguments":` +
				string(must(args)) + `}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":2,"completion_tokens":3}}`}, false},
		{each{"messages stream", "/huginn/v1/messages", "", `{"model":"house","stream":true,` + messages + `}`}, fake.Answer{Events: chatStream}, true},
		{each{"responses", "/huginn/v1/responses", "", `{"model":"house","input":"hello"}`}, fake.Answer{Body: done}, false},
		{each{"responses stream", "/huginn/v1/responses", "", `{"model":"house","stream":true,"input":"hello"}`}, fake.Answer{Events: responses}, true},
		{each{"native completions", "/huginn/p/fake/completions", "", `{"model":"house","prompt":"hello"}`},
			fake.Answer{Body: `{"choices":[{"index":0,"text":` + text("said") + `}],"usage":{"prompt_tokens":2,"completion_tokens":3}}`}, false},
		{each{"native gemini", "/huginn/p/gemini/generateContent", "gemini", `{"model":"house","contents":[{"parts":[{"text":"hello"}]}]}`},
			fake.Answer{Body: `{"candidates":[{"content":{"parts":[{"text":` + text("thought") + `,"thought":true},{"text":` + text("said") + `},{"functionCall":{"name":"send","args":` + args +
				`}}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":2,"candidatesTokenCount":3}}`}, false},
		{each{"native anthropic", "/huginn/p/anthropic/v1/messages", "anthropic", `{"model":"house",` + messages + `}`},
			fake.Answer{Body: `{"type":"message","content":[{"type":"thinking","thinking":` + text("thought") + `,"signature":"s"},{"type":"text","text":` + text("said") +
				`},{"type":"tool_use","id":"t","name":"send","input":` + args + `}],"stop_reason":"tool_use","usage":{"input_tokens":2,"output_tokens":3}}`}, false},
		{each{"native minimax", "/huginn/p/minimax/chat/completions", "minimax", `{"model":"house",` + ask + `}`}, fake.Answer{Body: chatPlain}, false},
	}
}

func modes(r reply) []string {
	if r.stream {
		return []string{"hold", "chunk"}
	}
	return []string{"hold"}
}

func TestOutput_Hold(t *testing.T) { outputs(t, "hold") }

func TestOutput_Chunk_EveryDoor(t *testing.T) { outputs(t, "chunk") }

// outputs runs each action on each door's answer in one stream mode.
func outputs(t *testing.T, mode string) {
	for _, r := range replies() {
		if mode == "chunk" && !r.stream {
			continue
		}
		for _, action := range []string{"mask", "refuse", "flag"} {
			t.Run(r.name+" "+action, func(t *testing.T) {
				h := with(t, options{driver: r.driver}, guarded("grd_1", 10, "output", action, mode, emails))
				h.a.Script(r.answer)
				resp, body := h.sendTo(r.each)
				row := h.once(1)[0]
				published, traces := h.traced()
				require.Len(t, traces, 1)
				assert.Equal(t, []any{map[string]any{"guard": "grd_1", "action": action, "detector": "email", "stage": "output"}}, traces[0].Guards)
				switch action {
				case "flag":
					require.Equal(t, 200, resp.StatusCode, body)
					assert.Contains(t, body, "zq7")
					assert.Equal(t, "ok", row["status"])
				case "refuse":
					assert.Contains(t, body, "guard_refused")
					assert.NotContains(t, body, "zq7marker@")
					assert.NotContains(t, published, "zq7marker@")
					assert.Equal(t, "refused", row["status"])
					assert.Equal(t, "guard_refused", row["error_code"])
					if mode == "hold" {
						assert.Equal(t, 400, resp.StatusCode, "nothing was sent before the guard passed")
						assert.EqualValues(t, 3, row["output_token"], "what was produced is settled")
					}
				case "mask":
					require.Equal(t, 200, resp.StatusCode, body)
					assert.NotContains(t, body, "zq7marker")
					assert.NotContains(t, published, "zq7marker")
					assert.Contains(t, body, "[email]")
					assert.EqualValues(t, 3, row["output_token"])
					if r.stream {
						all := joined(t, body)
						assert.NotContains(t, strings.Join([]string{all["content"], all["reasoning_content"], all["response.output_text.delta"]}, "|"), "zq7")
						for _, args := range []string{all["arguments"], all["response.function_call_arguments.delta"]} {
							if args != "" {
								assert.JSONEq(t, `{"to":"[email]","n":1}`, args)
							}
						}
					} else {
						assert.True(t, json.Valid([]byte(body)))
					}
				}
			})
		}
	}
}

func TestOutput_Chunk_FindAcrossTwoEvents(t *testing.T) {
	h := with(t, options{}, guarded("grd_1", 10, "output", "mask", "chunk", emails))
	h.a.Script(fake.Answer{Events: append(events("write to zq7mar", "ker@exa", "mple.com today"), usageTail...)})
	resp, body := h.call(streamed)
	require.Equal(t, 200, resp.StatusCode, body)
	assert.Equal(t, "write to [email] today", joined(t, body)["content"])
	assert.True(t, strings.HasSuffix(strings.TrimSpace(body), "data: [DONE]"), body)
	h.once(1)
}

// The first of a long answer goes out while the rest is still to come, and the refusal ends the stream with the
// door's error event.
func TestOutput_Chunk_RefuseEndsStream(t *testing.T) {
	h := with(t, options{}, guarded("grd_1", 10, "output", "refuse", "chunk", emails))
	start := strings.Repeat("plain ", 30)
	h.a.Script(fake.Answer{Events: append(events(start, start, "then "+marker, " and more"), usageTail...)})
	resp, body := h.call(streamed)
	require.Equal(t, 200, resp.StatusCode, body)
	assert.Contains(t, joined(t, body)["content"], "plain ")
	assert.Contains(t, body, `"guard_refused"`)
	assert.NotContains(t, body, "zq7marker")
	assert.NotContains(t, body, "[DONE]")
	row := h.once(1)[0]
	assert.Equal(t, "refused", row["status"])
	assert.Positive(t, row["credits"])
}

func TestGuardOrder_LaterSeesMasked(t *testing.T) {
	// The second guard looks for the mark of the first, and for what the first took away.
	first := guarded("grd_1", 10, "input", "mask", "hold", emails)
	second := guarded("grd_2", 20, "input", "mask", "hold", `{"detector":"regex","patterns":["to \\[email\\]","zq7marker"]}`)
	h := with(t, options{}, first, second)
	resp, body := h.call(`{"model":"house","messages":[{"role":"user","content":"to ` + marker + ` now"}]}`)
	require.Equal(t, 200, resp.StatusCode, body)
	h.g.calls.Wait()
	assert.Contains(t, string(h.a.Asked()[0].Body), `"[regex] now"`)

	out := with(t, options{}, guarded("grd_1", 10, "output", "mask", "chunk", emails),
		guarded("grd_2", 20, "output", "refuse", "chunk", `{"detector":"regex","patterns":["zq7marker"]}`))
	out.a.Script(fake.Answer{Events: append(events("to zq7mar", "ker@example.com now"), usageTail...)})
	resp, body = out.call(streamed)
	require.Equal(t, 200, resp.StatusCode, body)
	assert.Equal(t, "to [email] now", joined(t, body)["content"])
}

func TestGuardNames_Filter(t *testing.T) {
	refuse := func(id string, names ...string) domain.Guard {
		return guarded(id, 10, "input", "refuse", "hold", emails, names...)
	}
	asked := `{"model":"house","messages":[{"role":"user","content":"` + marker + `"}]}`
	h := newHarness(t, options{edit: func(rows *domain.Rows) {
		secondName(rows)
		rows.Guards = []domain.Guard{refuse("grd_1", "nam_b")}
	}})
	resp, body := h.call(asked)
	assert.Equal(t, 200, resp.StatusCode, body)

	// The name after rules is the one that counts.
	ruledTo := newHarness(t, options{edit: func(rows *domain.Rows) {
		secondName(rows)
		rows.Rules = []domain.Rule{ruled("rul_1", 10, `[{"field":"name","op":"eq","value":"house"}]`, `{"use_name":"other"}`)}
		rows.Guards = []domain.Guard{refuse("grd_1", "nam_b")}
	}})
	resp, body = ruledTo.call(asked)
	assert.Equal(t, 400, resp.StatusCode, body)

	listed := with(t, options{}, refuse("grd_1", "nam_a"))
	resp, body = listed.call(asked)
	assert.Equal(t, 400, resp.StatusCode, body)
}

// The marker goes through every way, and is in no log, event, usage row, trace, error or request.
func TestFoundTextNowhere(t *testing.T) {
	var logs bytes.Buffer
	logx.Setup(&logs, "huginn", true)
	t.Cleanup(func() { logx.Setup(os.Stdout, "", false) })
	seen := func(h *harness, body string, asked bool) {
		t.Helper()
		published, _ := h.traced()
		assert.NotContains(t, published, "zq7marker")
		assert.NotContains(t, body, "zq7marker")
		if asked {
			for _, a := range h.a.Asked() {
				assert.NotContains(t, string(a.Body), "zq7marker")
			}
		}
	}
	for _, action := range []string{"mask", "refuse"} {
		for _, e := range inputs() {
			h := with(t, options{driver: e.driver}, guarded("grd_1", 10, "input", action, "hold", emails))
			h.a.Script(answerFor(e))
			_, body := h.sendTo(e)
			seen(h, body, true)
		}
		for _, r := range replies() {
			for _, mode := range modes(r) {
				h := with(t, options{driver: r.driver}, guarded("grd_1", 10, "output", action, mode, emails))
				h.a.Script(r.answer)
				_, body := h.sendTo(r.each)
				seen(h, body, true)
			}
		}
	}
	// A broken stream and a refusal of the provider, under the guards.
	h := with(t, options{}, guarded("grd_1", 10, "output", "mask", "hold", emails))
	h.a.Script(fake.Answer{Events: events("to " + marker), Cut: true}, fake.Answer{Events: events(marker)})
	for range 2 {
		_, body := h.call(streamed)
		seen(h, body, false)
	}
	assert.Contains(t, logs.String(), "guard.fired")
	assert.NotContains(t, logs.String(), "zq7marker")
}

// A guard that masks or refuses, on a call whose text cannot be read, refuses it; one that flags lets it go.
func TestNotReadable(t *testing.T) {
	tokens := each{"token numbers", "/huginn/v1/embeddings", "", `{"model":"house","input":[[1,2,3]]}`}
	upload := each{"a body that is not JSON text", "/huginn/p/fake/completions", "", `{"model":"house","prompt":[1,2]}`}
	for _, e := range []each{tokens, upload} {
		h := with(t, options{}, guarded("grd_1", 10, "input", "mask", "hold", emails))
		resp, body := h.sendTo(e)
		require.Equal(t, 400, resp.StatusCode, body)
		assert.Contains(t, body, `"details":{"guard":"grd_1","reason":"not_readable"}`, e.name)
		assert.Empty(t, h.a.Asked())

		flagged := with(t, options{}, guarded("grd_1", 10, "input", "flag", "hold", emails))
		flagged.a.Script(answerFor(e))
		resp, body = flagged.sendTo(e)
		require.Equal(t, 200, resp.StatusCode, body)
		_, traces := flagged.traced()
		assert.Equal(t, []any{map[string]any{"guard": "grd_1", "action": "flag", "reason": "not_readable", "stage": "input"}}, traces[0].Guards)
	}
	// An answer: a body that is not JSON.
	for action, status := range map[string]int{"refuse": 400, "mask": 400, "flag": 200} {
		h := with(t, options{}, guarded("grd_1", 10, "output", action, "hold", emails))
		h.a.Script(fake.Answer{Body: "plain " + marker})
		resp := h.request(t.Context(), h.key, "/huginn/p/fake/completions", `{"model":"house","prompt":"hi"}`)
		b, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, status, resp.StatusCode, "%s %s", action, b)
		if status == 400 {
			assert.Contains(t, string(b), `"reason":"not_readable"`)
			assert.NotContains(t, string(b), "zq7marker")
		}
		h.once(1)
	}
}

// A guard of a newer version fails closed, unlike a rule, and costs nothing.
func TestGuard_UnreadRefuses(t *testing.T) {
	newer := guarded("grd_1", 10, "output", "refuse", "hold", `{"detector":"face"}`)
	h := with(t, options{}, newer)
	resp, body := h.call(chat)
	require.Equal(t, 400, resp.StatusCode, body)
	assert.Contains(t, body, `"reason":"not_readable"`)
	assert.Empty(t, h.a.Asked())
	assert.Empty(t, h.b.Asked())
	assert.Zero(t, h.counted())

	flag := guarded("grd_3", 10, "input", "flag", "hold", `{"detector":"face"}`)
	h = with(t, options{}, flag)
	resp, body = h.call(chat)
	require.Equal(t, 200, resp.StatusCode, body)
}

func TestHold_AnswerTooLarge(t *testing.T) {
	long := strings.Repeat("x", 9<<20)
	for _, stream := range []bool{false, true} {
		h := with(t, options{}, guarded("grd_1", 10, "output", "mask", "hold", emails))
		asked := chat
		if stream {
			asked = streamed
			h.a.Script(fake.Answer{Events: append(events(long[:3<<20], long[:3<<20], long[:3<<20]), usageTail...)})
		} else {
			h.a.Script(fake.Answer{Body: `{"choices":[{"index":0,"message":{"content":"` + long + `"}}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`})
		}
		resp, body := h.call(asked)
		require.Equal(t, 502, resp.StatusCode, "%.200s", body)
		assert.Contains(t, body, `"reason":"answer_too_large"`)
		h.once(1)
		h.g.mu.Lock()
		assert.Zero(t, h.g.answers, "the room is given back")
		h.g.mu.Unlock()
	}
}

// The room for held answers is one for the whole program.
func TestHold_NoRoom(t *testing.T) {
	h := with(t, options{}, guarded("grd_1", 10, "output", "mask", "hold", emails))
	h.g.maxAnswers = 100
	h.a.Script(fake.Answer{Events: append(events(strings.Repeat("y", 300)), usageTail...)})
	resp, body := h.call(streamed)
	require.Equal(t, 429, resp.StatusCode, body)
	h.once(1)
}

// While a stream is held, the caller hears that the call lives, and a refusal is still a plain 400. A caller who
// goes away stops it, and what was held is settled.
func TestHold_KeepsAliveAndCallerGone(t *testing.T) {
	h := with(t, options{}, guarded("grd_1", 10, "output", "refuse", "hold", emails))
	after := h.g.after
	beat := make(chan time.Time)
	h.g.after = func(d time.Duration) (<-chan time.Time, func()) {
		if d == keepAliveEvery {
			return beat, func() {}
		}
		return after(d)
	}
	release := make(chan struct{})
	heard := make(chan int, 8)
	ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
		Got1xxResponse: func(code int, _ textproto.MIMEHeader) error { heard <- code; return nil }})
	h.a.Script(fake.Answer{Last: release, Events: append(events(marker), usageTail...)})
	answered := make(chan *http.Response)
	go func() { answered <- h.request(ctx, h.key, path, streamed) }()
	beat <- time.Time{}
	beat <- time.Time{}
	assert.Equal(t, http.StatusProcessing, <-heard)
	close(release)
	resp := <-answered
	assert.Equal(t, 400, resp.StatusCode)
	assert.Contains(t, read(t, resp), "guard_refused")
	h.once(1)

	gone, leave := context.WithCancel(t.Context())
	h.a.Script(fake.Answer{Events: events("held"), Stall: true})
	left := make(chan struct{})
	go func() {
		defer close(left)
		req, _ := http.NewRequestWithContext(gone, http.MethodPost, h.srv.URL+path, strings.NewReader(streamed))
		req.Header.Set("Authorization", "Bearer "+h.key)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			_ = resp.Body.Close()
		}
	}()
	require.Eventually(t, func() bool { return len(h.a.Asked()) == 2 }, time.Minute, time.Millisecond)
	leave()
	<-left
	require.Eventually(t, func() bool { return len(h.records()) == 2 }, time.Minute, time.Millisecond)
	assert.Equal(t, "caller_gone", h.once(2)[1]["error_code"])
}

// A call by a model's slug, or a wish that leads to another name's model, does not go around a guard that
// lists names.
func TestGuardNames_BySlugAndWish(t *testing.T) {
	refuse := func(names ...string) domain.Guard {
		return guarded("grd_1", 10, "input", "refuse", "hold", emails, names...)
	}
	ask := func(model string) string {
		return `{"model":"` + model + `","messages":[{"role":"user","content":"` + marker + `"}]}`
	}
	with := func(edit func(*domain.Rows), visibleTo string, guards ...domain.Guard) *harness {
		return newHarness(t, options{visibleTo: visibleTo, edit: func(rows *domain.Rows) {
			secondName(rows)
			if edit != nil {
				edit(rows)
			}
			rows.Guards = guards
		}})
	}

	h := with(nil, "", refuse("nam_a"))
	resp, body := h.call(ask("the-model"))
	assert.Equal(t, 400, resp.StatusCode, "by slug: "+body)
	status, body := h.send(h.overKey("huginn.route.any_model"), ask("the-other"))
	assert.Equal(t, 200, status, "a model the listed name does not hold: "+body)

	hidden := with(nil, `["grp_01hzzzzzzzzzzzzzzzzzzzzzzz"]`, refuse("nam_a"))
	status, body = hidden.send(hidden.overKey("huginn.route.any_model"), ask("the-model"))
	assert.Equal(t, 400, status, "a name the caller does not see: "+body)

	off := with(func(rows *domain.Rows) { rows.Names[0].Enabled = false }, "", refuse("nam_a"))
	status, body = off.send(off.overKey("huginn.route.any_model"), ask("the-model"))
	assert.Equal(t, 200, status, "a name that is off: "+body)

	wished := with(nil, "", refuse("nam_b"))
	key := wished.overKey("huginn.route.any_model")
	status, body = wished.send(key, ask("house"), "odin-model", "the-other")
	assert.Equal(t, 400, status, "wished outside the chain: "+body)
	status, body = wished.send(key, ask("house"), "odin-model", "the-model")
	assert.Equal(t, 200, status, "wished inside the chain: "+body)
	// Without the right to any model, nobody learns that a guard stands there.
	status, body = wished.send(wished.overKey(), ask("house"), "odin-model", "the-other")
	assert.Equal(t, 403, status, body)
	narrow := wished.apiKey(t, nil, "huginn.call", "huginn.route.same_model", "huginn.route.any_model")
	status, body = wished.send(narrow, ask("house"), "odin-model", "the-other")
	assert.Equal(t, 403, status, "the narrow right: "+body)
	_, none := wished.send(narrow, ask("house"), "odin-model", "no-such-model")
	assert.Equal(t, none, body, "nobody learns what there is")

	asked := with(nil, "", refuse("nam_a"))
	status, body = asked.send(asked.overKey("huginn.route.any_model"), ask("house"), "odin-model", "the-other")
	assert.Equal(t, 400, status, "the asked name's guards go on applying: "+body)
}

// toolDoors are the doors where a caller defines tools, with a description and a fixed place for a value.
func toolDoors(description, schemaDescription, fixed string) []each {
	schema := func(kind, str string) string {
		return `{"type":"` + kind + `","properties":{"to":{"type":"` + str + `","description":` + schemaDescription + `,"enum":[` + fixed + `]}}}`
	}
	fn := `{"name":"f","description":` + description + `,"parameters":` + schema("object", "string") + `}`
	chat := `{"model":"house","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":` + fn + `}]}`
	messages := `{"model":"house","max_tokens":20,"messages":[{"role":"user","content":"hi"}],"tools":[{"name":"f","description":` +
		description + `,"input_schema":` + schema("object", "string") + `}]}`
	return []each{
		{"chat", path, "", chat},
		{"chat functions", path, "", `{"model":"house","messages":[{"role":"user","content":"hi"}],"functions":[` + fn + `]}`},
		{"messages", "/huginn/v1/messages", "", messages},
		{"responses", "/huginn/v1/responses", "", `{"model":"house","input":"hi","tools":[{"type":"function",` + fn[1:] + `]}`},
		{"native gemini", "/huginn/p/gemini/generateContent", "gemini", `{"model":"house","contents":[{"parts":[{"text":"hi"}]}],` +
			`"tools":[{"functionDeclarations":[{"name":"f","description":` + description + `,"parameters":` + schema("OBJECT", "STRING") + `}]}]}`},
		{"native anthropic", "/huginn/p/anthropic/v1/messages", "anthropic", messages},
		{"native minimax", "/huginn/p/minimax/chat/completions", "minimax", chat},
	}
}

// sent runs one request against one guard, and gives the answer and what the provider was asked.
func sent(t *testing.T, e each, action string) (int, string, []string) {
	t.Helper()
	o := options{driver: e.driver}
	// The door of messages, served by the driver that knows its signed blocks.
	if e.driver == "anthropic" && e.path == "/huginn/v1/messages" {
		o.doors = []string{"anthropic_messages"}
	}
	h := with(t, o, guarded("grd_1", 10, "input", action, "hold", emails))
	h.a.Script(answerFor(e))
	resp, body := h.sendTo(e)
	h.g.calls.Wait()
	var asked []string
	for _, a := range h.a.Asked() {
		asked = append(asked, string(a.Body))
	}
	return resp.StatusCode, body, asked
}

func TestInput_ToolDefinitions(t *testing.T) {
	for _, e := range toolDoors(text("send to"), text("address of"), `"a"`) {
		t.Run("description "+e.name, func(t *testing.T) {
			status, body, asked := sent(t, e, "mask")
			require.Equal(t, 200, status, body)
			require.Len(t, asked, 1)
			assert.NotContains(t, asked[0], marker)
			assert.Contains(t, asked[0], "send to [email] end")
			assert.Contains(t, asked[0], "address of [email] end")
		})
	}
	for _, e := range toolDoors(`"send"`, `"address"`, `"`+marker+`"`) {
		t.Run("enum "+e.name, func(t *testing.T) { fixedPlace(t, e) })
	}
	property := toolDoors(`"send"`, `"address"`, `"a"`)[0]
	property.request = strings.Replace(property.request, `"to":`, `"`+marker+`":`, 1)
	t.Run("property name", func(t *testing.T) { fixedPlace(t, property) })
}

// fixedPlace is a find in a text that cannot be changed: a mask refuses, refuse refuses, flag lets it go as it was.
func fixedPlace(t *testing.T, e each) {
	t.Helper()
	status, body, asked := sent(t, e, "mask")
	assert.Equal(t, 400, status, body)
	assert.Contains(t, body, "not_maskable")
	assert.NotContains(t, body, marker)
	assert.Empty(t, asked)
	status, body, asked = sent(t, e, "refuse")
	assert.Equal(t, 400, status, body)
	assert.Empty(t, asked)
	status, body, asked = sent(t, e, "flag")
	require.Equal(t, 200, status, body)
	require.Len(t, asked, 1)
	assert.Contains(t, asked[0], marker)
}

func TestInput_Signed(t *testing.T) {
	history := func(block string) string {
		return `{"model":"house","max_tokens":20,"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":[` +
			block + `]},{"role":"user","content":"go on"}]}`
	}
	thinking := history(`{"type":"thinking","thinking":` + text("thought") + `,"signature":"c2ln"}`)
	for _, e := range []each{
		{"messages", "/huginn/v1/messages", "anthropic", thinking},
		{"native anthropic", "/huginn/p/anthropic/v1/messages", "anthropic", thinking},
		{"responses", "/huginn/v1/responses", "", `{"model":"house","input":[{"type":"reasoning","encrypted_content":"c2ln",` +
			`"summary":[{"type":"summary_text","text":` + text("thought") + `}]},{"role":"user","content":"go on"}]}`},
		{"native gemini", "/huginn/p/gemini/generateContent", "gemini", `{"model":"house","contents":[{"role":"model","parts":[{"text":` +
			text("thought") + `,"thought":true,"thoughtSignature":"c2ln"}]},{"role":"user","parts":[{"text":"go on"}]}]}`},
	} {
		t.Run(e.name, func(t *testing.T) { fixedPlace(t, e) })
	}
	// What is encrypted cannot be read, is no text, and passes.
	redacted := each{"redacted", "/huginn/v1/messages", "anthropic", history(`{"type":"redacted_thinking","data":"` + marker + `"}`)}
	status, body, asked := sent(t, redacted, "mask")
	require.Equal(t, 200, status, body)
	require.Len(t, asked, 1)
	assert.Contains(t, asked[0], marker)
}
