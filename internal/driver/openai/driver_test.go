package openai

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/driver"
)

const key = "test-key-not-real"

var target = driver.Target{BaseURL: "https://provider.test/v1", Secret: key, UpstreamModel: "up-model"}

func build(t *testing.T, req driver.Request) (*http.Request, string) {
	t.Helper()
	out, err := New().Build(context.Background(), req, target)
	require.NoError(t, err)
	b, err := io.ReadAll(out.Body)
	require.NoError(t, err)
	return out, string(b)
}

func TestBuild_BodyUnchangedButModel(t *testing.T) {
	for door, path := range map[driver.Door]string{
		driver.DoorOpenAIChat: "/v1/chat/completions", driver.DoorOpenAIResponses: "/v1/responses", driver.DoorEmbeddings: "/v1/embeddings",
	} {
		in := "{ \"z\":\"<a&b>\",\n \"model\" :\"asked\", \"f\":1.0e1 }"
		out, body := build(t, driver.Request{Door: door, Body: []byte(in)})
		require.Equal(t, strings.Replace(in, `"asked"`, `"up-model"`, 1), body)
		require.Equal(t, path, out.URL.Path)
		require.Equal(t, int64(len(body)), out.ContentLength)
	}
}

func TestBuild_ChatStreamAsksForUsage(t *testing.T) {
	for in, want := range map[string]string{
		`{"model":"a","stream":true}`:                                               `{"stream_options":{"include_usage":true},"model":"up-model","stream":true}`,
		`{"model":"a","stream":true,"stream_options":null}`:                         `{"model":"up-model","stream":true,"stream_options":{"include_usage":true}}`,
		`{"model":"a","stream":true,"stream_options":{}}`:                           `{"model":"up-model","stream":true,"stream_options":{"include_usage":true}}`,
		`{"model":"a","stream":true,"stream_options":{"include_usage":false}}`:      `{"model":"up-model","stream":true,"stream_options":{"include_usage":true}}`,
		`{"model":"a","stream":true,"stream_options":{"include_obfuscation":true}}`: `{"model":"up-model","stream":true,"stream_options":{"include_usage":true,"include_obfuscation":true}}`,
	} {
		_, body := build(t, driver.Request{Door: driver.DoorOpenAIChat, Stream: true, Body: []byte(in)})
		require.Equal(t, want, body)
	}
}

func TestBuild_DropsOdinHeadersAndCallerCredential(t *testing.T) {
	h := http.Header{}
	for _, n := range []string{"Authorization", "X-Api-Key", "Cookie", "Odin-User", "Odin-Trace-Id", "Odin-Parent-Id", "Traceparent", "Tracestate", "Baggage", "OpenAI-Organization", "X-Other"} {
		h.Set(n, "caller-value")
	}
	h.Set("X-Client-Request-Id", "abc")
	out, _ := build(t, driver.Request{Door: driver.DoorOpenAIChat, Header: h, Body: []byte(`{"model":"a"}`)})
	require.Equal(t, http.Header{
		"Authorization": {"Bearer " + key}, "Content-Type": {"application/json"},
		"Accept": {"application/json"}, "X-Client-Request-Id": {"abc"},
		"Accept-Encoding": {"identity"},
	}, out.Header)
}

func TestBuild_Refusals_HoldNoKey(t *testing.T) {
	ok := []byte(`{"model":"a"}`)
	for _, c := range []struct {
		req    driver.Request
		target driver.Target
	}{
		{driver.Request{Door: driver.DoorOpenAIChat, Body: []byte(`{"model":"a","model":"b"}`)}, target},
		{driver.Request{Door: driver.DoorOpenAIChat, Body: []byte(`{}`)}, target},
		{driver.Request{Door: driver.DoorAnthropicMessages, Body: ok}, target},
		{driver.Request{Door: driver.DoorNative, Path: "../admin"}, target},
		{driver.Request{Door: driver.DoorNative, Path: "a/%2e%2e"}, target},
		{driver.Request{Door: driver.DoorNative, Path: "a?b=1"}, target},
		{driver.Request{Door: driver.DoorOpenAIChat, Body: ok}, driver.Target{BaseURL: "https://u:p@h.test", Secret: key}},
		{driver.Request{Door: driver.DoorOpenAIChat, Body: ok}, driver.Target{BaseURL: "https://h.test", Secret: key + "\n"}},
		{driver.Request{Door: driver.DoorOpenAIChat, Body: ok}, driver.Target{BaseURL: "://" + key, Secret: key}},
	} {
		_, err := New().Build(context.Background(), c.req, c.target)
		require.Error(t, err)
		require.NotContains(t, err.Error(), key)
	}
	var log bytes.Buffer
	slog.New(slog.NewJSONHandler(&log, nil)).Info("x", "target", target, "pointer", &target)
	require.NotContains(t, log.String()+fmt.Sprintf("%v %+v %#v %s", target, &target, target, target), key)
}

func respond(status int, contentType, body string) *http.Response {
	return &http.Response{
		StatusCode: status, Header: http.Header{"Content-Type": {contentType}, "X-Request-Id": {"r1"}, "Set-Cookie": {"c"}},
		Body:    io.NopCloser(strings.NewReader(body)),
		Request: &http.Request{Header: http.Header{"Authorization": {"Bearer " + key}}},
	}
}

type result struct {
	out, text string
	usage     driver.Usage
	err       error
}

func drain(t *testing.T, door driver.Door, reqBody string, stream bool, resp *http.Response) result {
	t.Helper()
	a, err := New().Read(driver.Request{Door: door, Body: []byte(reqBody), Stream: stream}, resp)
	require.NoError(t, err)
	defer func() { require.NoError(t, a.Close()) }()
	var r result
	for {
		chunk, text, done, err := a.Next()
		r.out, r.text = r.out+string(chunk), r.text+text
		if done {
			r.err, r.usage = err, a.Usage()
			_, _, _, err = a.Next()
			require.Equal(t, io.EOF, err)
			return r
		}
		require.NoError(t, err)
	}
}

const chatAsk = `{"model":"a","messages":[{"role":"user","content":"123456"}]}`

func TestRead_Plain_Usage(t *testing.T) {
	want := driver.Usage{InputToken: 50, CachedInputToken: 30, CacheWriteToken: 20, OutputToken: 3, ReasoningToken: 7}
	chat := `{"choices":[{"message":{"content":"hi"}}],"usage":{"prompt_tokens":100,"completion_tokens":10,` +
		`"prompt_tokens_details":{"cached_tokens":30,"cache_write_tokens":20},"completion_tokens_details":{"reasoning_tokens":7}}}`
	r := drain(t, driver.DoorOpenAIChat, chatAsk, false, respond(200, "application/json", chat))
	require.Equal(t, result{chat, "hi", want, nil}, r)
	resp := `{"output":[{"type":"message","content":[{"type":"output_text","text":"yo"}]}],"usage":{"input_tokens":100,"output_tokens":10,` +
		`"input_tokens_details":{"cached_tokens":30,"cache_write_tokens":20},"output_tokens_details":{"reasoning_tokens":7}}}`
	r = drain(t, driver.DoorOpenAIResponses, `{}`, false, respond(200, "application/json", resp))
	require.Equal(t, result{resp, "yo", want, nil}, r)
	r = drain(t, driver.DoorEmbeddings, `{}`, false, respond(200, "application/json", `{"usage":{"prompt_tokens":9,"total_tokens":9}}`))
	require.Equal(t, driver.Usage{InputToken: 9}, r.usage)
	bad := `{"usage":{"prompt_tokens":5,"completion_tokens":-4,"prompt_tokens_details":{"cached_tokens":99},"completion_tokens_details":{"reasoning_tokens":9}}}`
	r = drain(t, driver.DoorOpenAIChat, chatAsk, false, respond(200, "application/json", bad))
	require.Equal(t, driver.Usage{CachedInputToken: 5}, r.usage)
}

const (
	piece = `data: {"model":"m","choices":[{"delta":{"content":"abcd"}}],"usage":null}` + "\n\n"
	count = `data: {"model":"m","choices":[],"usage":{"prompt_tokens":4,"completion_tokens":2}}` + "\n\n"
	end   = "data: [DONE]\n\n"
	asked = `{"stream_options":{"include_usage":true},"messages":[{"content":"123456"}]}`
)

func TestRead_Stream_Usage(t *testing.T) {
	r := drain(t, driver.DoorOpenAIChat, asked, true, respond(200, "text/event-stream", ": k\n\n"+piece+count+end))
	require.Equal(t, result{": k\n\n" + piece + count + end, "abcd", driver.Usage{InputToken: 4, OutputToken: 2}, nil}, r)

	stream := `event: response.output_text.delta` + "\n" + `data: {"type":"response.output_text.delta","delta":"yo"}` + "\n\n" +
		`data: {"type":"response.completed","response":{"usage":{"input_tokens":4,"output_tokens":2}}}` + "\n\n"
	r = drain(t, driver.DoorOpenAIResponses, `{}`, true, respond(200, "text/event-stream", stream))
	require.Equal(t, result{stream, "yo", driver.Usage{InputToken: 4, OutputToken: 2}, nil}, r)
}

func TestRead_Stream_UsageEventDroppedWhenNotAsked(t *testing.T) {
	r := drain(t, driver.DoorOpenAIChat, chatAsk, true, respond(200, "text/event-stream", piece+count+end))
	require.Equal(t, piece+end, r.out)
	require.Equal(t, driver.Usage{InputToken: 4, OutputToken: 2}, r.usage)
}

func TestRead_NoUsage_Estimated(t *testing.T) {
	estimate := driver.Usage{InputToken: driver.CharTokens(int64(len(chatAsk))), OutputToken: 2, Estimated: true}
	for name, c := range map[string]struct {
		body string
		err  error
	}{
		"never sent":       {piece + end, nil},
		"no last event":    {piece, driver.ErrBroken},
		"cut in an event":  {piece + "data: {", driver.ErrBroken},
		"error in middle":  {piece + `data: {"error":{"message":"secret words ` + key + `"}}` + "\n\n" + end, driver.ErrProvider},
		"error event name": {piece + "event: error\ndata: secret words\n\n", driver.ErrProvider},
	} {
		r := drain(t, driver.DoorOpenAIChat, chatAsk, true, respond(200, "text/event-stream", c.body))
		require.Equal(t, c.err, r.err, name)
		require.Equal(t, estimate, r.usage, name)
		require.NotContains(t, r.out, "secret words", name)
	}
	// Usage that arrived before the break is the provider's count.
	r := drain(t, driver.DoorOpenAIChat, chatAsk, true, respond(200, "text/event-stream", piece+count))
	require.Equal(t, driver.ErrBroken, r.err)
	require.False(t, r.usage.Estimated)
	// A failed response tells its usage and keeps its words.
	failed := `data: {"type":"response.failed","response":{"error":{"message":"secret words"},"usage":{"input_tokens":4}}}` + "\n\n"
	r = drain(t, driver.DoorOpenAIResponses, `{}`, true, respond(200, "text/event-stream", failed))
	require.Equal(t, result{usage: driver.Usage{InputToken: 4}, err: driver.ErrProvider}, r)
}

func TestRead_Refusal_KeyAndTextKeptBack(t *testing.T) {
	body := `{"error":{"message":"bad key ` + key + `"}}`
	for _, status := range []int{400, 404, 422} {
		r := drain(t, driver.DoorOpenAIChat, chatAsk, true, respond(status, "application/json", body))
		require.Equal(t, `{"error":{"message":"bad key [removed]"}}`, r.out)
		require.Equal(t, driver.Usage{}, r.usage)
	}
	for _, status := range []int{401, 403, 429, 500} {
		r := drain(t, driver.DoorOpenAIChat, chatAsk, false, respond(status, "application/json", body))
		require.NotContains(t, r.out, "bad key")
	}
	a, err := New().Read(driver.Request{}, respond(200, "application/json", "{}"))
	require.NoError(t, err)
	require.Equal(t, http.Header{"Content-Type": {"application/json"}, "X-Request-Id": {"r1"}}, a.Header())
}

func classify(t *testing.T, err error, want driver.Outcome, statuses ...int) {
	t.Helper()
	if err != nil {
		require.Equal(t, want, New().Classify(nil, err))
	}
	for _, s := range statuses {
		require.Equal(t, want, New().Classify(&http.Response{StatusCode: s}, nil), s)
	}
}

func TestClassify_NotConnectedOrTimedOut(t *testing.T) {
	classify(t, context.DeadlineExceeded, driver.RetrySameRoute)
	classify(t, io.ErrUnexpectedEOF, driver.RetrySameRoute)
}
func TestClassify_5xxAnd429(t *testing.T) {
	classify(t, nil, driver.RetrySameRoute, 500, 503, 599, 429)
}
func TestClassify_KeyRefused(t *testing.T) { classify(t, nil, driver.NextCandidate, 401, 403) }
func TestClassify_RequestRefused(t *testing.T) {
	classify(t, nil, driver.ReturnToCaller, 400, 404, 422)
}
func TestClassify_AnsweredAndCallerGone(t *testing.T) {
	classify(t, nil, driver.OK, 200)
	classify(t, context.Canceled, driver.ReturnToCaller)
}

func TestClassify_StreamBrokeAfterFirstByte(t *testing.T) {
	// The answer began well, so the try was OK; the break is told by Next and nothing is tried again.
	resp := respond(200, "text/event-stream", piece)
	require.Equal(t, driver.OK, New().Classify(resp, nil))
	require.Equal(t, driver.ErrBroken, drain(t, driver.DoorOpenAIChat, chatAsk, true, resp).err)
	require.NoError(t, drain(t, driver.DoorNative, "", true, respond(200, "text/event-stream", piece)).err)
}

func shape(t *testing.T, door driver.Door) {
	t.Helper()
	require.JSONEq(t, `{"error":{"message":"m","type":"rate_limit_error","param":null,"code":"ceiling_reached"}}`,
		string(New().ErrorBody(door, 429, "ceiling_reached", "m")))
}

func TestErrorBody_Shape_openai_chat(t *testing.T)      { shape(t, driver.DoorOpenAIChat) }
func TestErrorBody_Shape_openai_responses(t *testing.T) { shape(t, driver.DoorOpenAIResponses) }
func TestErrorBody_Shape_embeddings(t *testing.T)       { shape(t, driver.DoorEmbeddings) }
func TestErrorBody_Shape_native(t *testing.T)           { shape(t, driver.DoorNative) }

func roundTrip(t *testing.T, door driver.Door, body string, texts ...string) {
	t.Helper()
	d := New()
	parts, err := d.TextParts(door, []byte(body))
	require.NoError(t, err)
	var got []string
	for _, p := range parts {
		got = append(got, p.Text)
	}
	require.Equal(t, texts, got)
	same, err := d.ReplaceText(door, []byte(body), parts)
	require.NoError(t, err)
	require.Equal(t, body, string(same))
	want := body
	for i := range parts {
		want = strings.Replace(want, `"`+parts[i].Text+`"`, `"<`+parts[i].Text+`>"`, 1)
		parts[i].Text = "<" + parts[i].Text + ">"
	}
	changed, err := d.ReplaceText(door, []byte(body), parts)
	require.NoError(t, err)
	require.Equal(t, want, string(changed))
	_, err = d.ReplaceText(door, []byte(body), []driver.TextPart{{Pointer: "/model", Text: "x"}})
	require.Error(t, err)
}

func TestTextParts_RoundTrip_openai_chat(t *testing.T) {
	roundTrip(t, driver.DoorOpenAIChat, `{"model":"m", "messages":[{"role":"system","content":"s"},{"content":[{"type":"text","text":"a"},`+
		`{"type":"image_url","image_url":{"url":"u"}}]},{"tool_calls":[{"function":{"arguments":"args"}}]},{"role":"tool","content":"r"}]}`,
		"s", "a", "args", "r")
}

func TestTextParts_RoundTrip_openai_responses(t *testing.T) {
	roundTrip(t, driver.DoorOpenAIResponses, `{"model":"m","instructions":"i","input":[{"role":"user","content":"a"},`+
		`{"content":[{"type":"input_text","text":"b"}]},{"type":"function_call","arguments":"c"},{"type":"function_call_output","output":"d"}]}`,
		"i", "a", "b", "c", "d")
	roundTrip(t, driver.DoorOpenAIResponses, `{"model":"m","input":"a"}`, "a")
}

func TestTextParts_RoundTrip_embeddings(t *testing.T) {
	roundTrip(t, driver.DoorEmbeddings, `{"model":"m","input":["a","b"]}`, "a", "b")
	roundTrip(t, driver.DoorEmbeddings, `{"model":"m","input":"a"}`, "a")
}

// The bodies of completions and moderations are read; token numbers are not text, which is an error, so that
// a guard does not take them for no text.
func TestTextParts_RoundTrip_native(t *testing.T) {
	roundTrip(t, driver.DoorNative, `{"model":"m","prompt":["a","b"],"suffix":"c"}`, "c", "a", "b")
	roundTrip(t, driver.DoorNative, `{"model":"m","input":[{"type":"text","text":"a"},"b"]}`, "a", "b")
	for _, body := range []string{`{"model":"m","prompt":[1,2]}`, `{"model":"m","prompt":[[1,2]]}`, `not an object`} {
		_, err := New().TextParts(driver.DoorNative, []byte(body))
		require.Error(t, err, body)
	}
	_, err := New().TextParts(driver.DoorEmbeddings, []byte(`{"input":["a",[1,2]]}`))
	require.Error(t, err)
}

// Everything a caller sends as text: history of thinking, the free input of a tool, a predicted answer.
func TestTextParts_Everything(t *testing.T) {
	roundTrip(t, driver.DoorOpenAIChat, `{"model":"m","messages":[{"role":"assistant","reasoning_content":"a","function_call":{"arguments":"b"}},`+
		`{"tool_calls":[{"custom":{"input":"c"}}]}],"prediction":{"type":"content","content":"d"}}`, "a", "b", "c", "d")
	roundTrip(t, driver.DoorOpenAIResponses, `{"model":"m","input":[{"type":"reasoning","summary":[{"type":"summary_text","text":"a"}]},`+
		`{"type":"custom_tool_call","input":"b"}]}`, "a", "b")
}

func estimate(t *testing.T, door driver.Door, body string) driver.Estimate {
	t.Helper()
	e, err := New().Estimate(driver.Request{Door: door, Body: []byte(body)})
	require.NoError(t, err)
	return e
}

func TestEstimate_openai_chat(t *testing.T) {
	e := estimate(t, driver.DoorOpenAIChat, `{"messages":[{"content":[{"text":"éééé"},{"type":"image_url","image_url":{"url":"u"}}]}],"max_tokens":9,"max_completion_tokens":10,"n":2}`)
	require.Equal(t, driver.Estimate{InputTokens: 46, MaxOutputTokens: 10, Answers: 2, HasImages: true}, e)
	// An escaped character counts as one, a pair of escapes too.
	require.Equal(t, estimate(t, driver.DoorOpenAIChat, `{"messages":[{"content":"abc"}]}`).InputTokens,
		estimate(t, driver.DoorOpenAIChat, `{"messages":[{"content":"\u0061\ud83d\ude00\n"}]}`).InputTokens)
}

func TestEstimate_openai_responses(t *testing.T) {
	e := estimate(t, driver.DoorOpenAIResponses, `{"input":[{"content":[{"type":"input_image"}]}],"tools":[{"type":"function"}],"max_output_tokens":7}`)
	require.Equal(t, driver.Estimate{InputTokens: 34, MaxOutputTokens: 7, HasTools: true, HasImages: true}, e)
}

func TestEstimate_embeddings(t *testing.T) {
	require.Equal(t, int64(1), estimate(t, driver.DoorEmbeddings, `{"input":"abc"}`).InputTokens)
	require.Equal(t, int64(3), estimate(t, driver.DoorEmbeddings, `{"input":[5,6,7]}`).InputTokens)
	require.Equal(t, int64(3), estimate(t, driver.DoorEmbeddings, `{"input":[[5,6],[7]]}`).InputTokens)
}

func TestEstimate_native(t *testing.T) {
	require.Equal(t, driver.Estimate{}, estimate(t, driver.DoorNative, `x`))
}

// gpt-6.3-astra lists 8.00 dollars for a million input tokens. A credit is a millionth of a dollar,
// so the row is 8,000,000 credits per 1,000,000 tokens: 1,000 tokens cost 8,000 credits.
func TestKnown_ListPriceAsCredits(t *testing.T) {
	d := New().Describe()
	p := d.Models[0].Prices["input_token"][0]
	require.Equal(t, driver.Price{Credits: 8_000_000, Per: 1_000_000}, p)
	require.Equal(t, int64(8_000), 1_000*p.Credits/p.Per)
	_, err := json.Marshal(d)
	require.NoError(t, err)
}

// Nothing that the provider bills by itself is passed on: no price covers it.
func TestEstimate_RefusesPaidServices(t *testing.T) {
	refused := func(door driver.Door, field, body string) {
		_, err := New().Estimate(driver.Request{Door: door, Body: []byte(body)})
		var e *errs.Error
		if assert.ErrorAs(t, err, &e, body) {
			assert.Equal(t, "invalid_request", e.Code, body)
			assert.Equal(t, field, e.Details["field"], body)
		}
	}
	for field, part := range map[string]string{
		"tools": `"tools":[{"type":"web_search"}]`, "web_search_options": `"web_search_options":{}`,
		"service_tier": `"service_tier":"priority"`, "modalities": `"modalities":["text","audio"]`, "audio": `"audio":{"voice":"x"}`,
	} {
		refused(driver.DoorOpenAIChat, field, `{"messages":[],`+part+`}`)
	}
	for field, body := range map[string]string{
		"tools": `{"tools":[{"type":"function"},{"type":"file_search"}]}`, "prompt": `{"prompt":{"id":"pmpt_1"}}`,
		"service_tier": `{"service_tier":"flex"}`, "input": `{"input":[{"type":"additional_tools","tools":[{"type":"mcp"}]}]}`,
	} {
		refused(driver.DoorOpenAIResponses, field, body)
	}
	for _, body := range []string{`{"tools":[{"type":"function"},{"type":"custom"}],"service_tier":"auto","web_search_options":null,"modalities":["text"]}`,
		`{"tools":[],"service_tier":"default"}`, `{"tools":null,"service_tier":null}`} {
		estimate(t, driver.DoorOpenAIChat, body)
	}
}

func TestBuild_ServiceTierOfOpenAIItself(t *testing.T) {
	own := driver.Target{BaseURL: "https://api.openai.com/v1", Secret: "k", UpstreamModel: "m"}
	other := driver.Target{BaseURL: "https://compatible.example/v1", Secret: "k", UpstreamModel: "m"}
	sent := func(door driver.Door, body string, to driver.Target) string {
		out, err := New().Build(t.Context(), driver.Request{Door: door, Body: []byte(body), Header: http.Header{}}, to)
		require.NoError(t, err)
		b, err := io.ReadAll(out.Body)
		require.NoError(t, err)
		return string(b)
	}
	for _, door := range []driver.Door{driver.DoorOpenAIChat, driver.DoorOpenAIResponses} {
		assert.JSONEq(t, `{"model":"m","service_tier":"default"}`, sent(door, `{"model":"x"}`, own))
		assert.JSONEq(t, `{"model":"m","service_tier":"default"}`, sent(door, `{"model":"x","service_tier":"auto"}`, own))
		assert.JSONEq(t, `{"model":"m"}`, sent(door, `{"model":"x"}`, other))
	}
	assert.JSONEq(t, `{"model":"m","stream":true,"service_tier":"default","stream_options":{"include_usage":true}}`,
		sent(driver.DoorOpenAIChat, `{"model":"x","stream":true,"service_tier":null}`, own))
}

// A compatible provider may repeat its own address in a refusal: the caller does not learn it.
func TestRead_Refusal_HostKeptBack(t *testing.T) {
	resp := respond(400, "application/json", `{"error":{"message":"see https://models.internal.test:8443/v1"}}`)
	resp.Request.URL = &url.URL{Scheme: "https", Host: "models.internal.test:8443"}
	r := drain(t, driver.DoorOpenAIChat, chatAsk, false, resp)
	require.Equal(t, `{"error":{"message":"see https://[removed]/v1"}}`, r.out)
}
