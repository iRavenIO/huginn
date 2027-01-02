package gemini

import (
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/driver/drivertest"
)

const nativeBody = `{"contents":[{"parts":[{"text":"Hello <&>"}]}],"model":"n", "generationConfig":{"maxOutputTokens":50,"candidateCount":2}}`

const chat = `{"model":"n","stream":true,"max_tokens":5,"messages":[{"role":"user","content":"a"}]}`

func call(path, body string) driver.Request {
	r := drivertest.Request(driver.DoorNative, body)
	r.Path = path
	return r
}

func TestFromChat_gemini(t *testing.T) { drivertest.Run(t, New()) }

// The provider takes the model in the address, so the one change of a native body is that it goes.
func TestBuild_BodyUnchangedButModel(t *testing.T) {
	out, err := drivertest.Build(t, New(), call("generateContent", nativeBody), "gemini-up")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(out.Body)
	if want := strings.Replace(nativeBody, `"model":"n", `, ``, 1); string(body) != want || !strings.HasSuffix(out.URL.Path, "/v1beta/models/gemini-up:generateContent") {
		t.Errorf("%s %s", out.URL, body)
	}
	for body, want := range map[string]string{`{"a":1, "model":"n"}`: `{"a":1}`, `{ "model" : "n" }`: `{  }`} {
		out, err := drivertest.Build(t, New(), call("generateContent", body), "g")
		if err != nil {
			t.Fatal(err)
		}
		if got, _ := io.ReadAll(out.Body); string(got) != want {
			t.Errorf("%s became %q", body, got)
		}
	}
	for _, model := range []string{"a/../b", "a:b", "a?b", ""} {
		if _, err := drivertest.Build(t, New(), call("generateContent", nativeBody), model); err == nil {
			t.Errorf("model %q was accepted", model)
		}
	}
}

func TestBuild_DropsOdinHeadersAndCallerCredential(t *testing.T) {
	req := drivertest.Request(driver.DoorOpenAIChat, chat)
	req.Header.Set("Authorization", "Bearer caller")
	req.Header.Set("X-Goog-Api-Key", "caller")
	req.Header.Set("Odin-Policy", "split")
	req.Header.Set("Cookie", "a=b")
	out, err := drivertest.Build(t, New(), req, "gemini-up")
	if err != nil {
		t.Fatal(err)
	}
	h := out.Header
	if h.Get("x-goog-api-key") != drivertest.Secret || h.Get("Authorization") != "" || h.Get("Odin-Policy") != "" ||
		h.Get("Cookie") != "" || strings.Contains(out.URL.String(), drivertest.Secret) {
		t.Errorf("headers %v of %s", h, out.URL)
	}
}

func TestBuild_UncountableCostRefused(t *testing.T) {
	for feature, extra := range map[string]string{
		"service_tier":        `"serviceTier":"priority"`,
		"server_tool":         `"tools":[{"google_search":{}}]`,
		"response_modalities": `"generationConfig":{"response_modalities":["IMAGE"]}`,
		"speech_config":       `"generationConfig":{"speechConfig":{}}`,
	} {
		_, err := drivertest.Build(t, New(), call("generateContent", `{"model":"n","contents":[],`+extra+`}`), "g")
		drivertest.Refused(t, err, feature)
	}
	for _, path := range []string{"streamGenerateContent", "v1beta/cachedContents"} {
		if _, err := drivertest.Build(t, New(), call(path, nativeBody), "g"); err == nil {
			t.Errorf("path %q was accepted", path)
		}
	}
}

func TestTranslation_UnsupportedFeatureRefused(t *testing.T) {
	for feature, extra := range map[string]string{
		"user": `"user":"u"`, "parallel_tool_calls": `"parallel_tool_calls":false`, "seed": `"seed":1`, "reasoning_effort": `"reasoning_effort":"low"`,
	} {
		_, err := drivertest.Build(t, New(), drivertest.Request(driver.DoorOpenAIChat, `{"model":"n","messages":[],`+extra+`}`), "g")
		drivertest.Refused(t, err, feature)
	}
	gif := `{"model":"n","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/gif;base64,AA"}}]}]}`
	_, err := drivertest.Build(t, New(), drivertest.Request(driver.DoorOpenAIChat, gif), "g")
	drivertest.Refused(t, err, "image_type")
	for feature, body := range map[string]string{
		"encoding_format": `{"model":"n","input":"a","encoding_format":"base64"}`,
		"token_input":     `{"model":"n","input":[1,2]}`,
		"user":            `{"model":"n","input":"a","user":"u"}`,
	} {
		_, err := drivertest.Build(t, New(), drivertest.Request(driver.DoorEmbeddings, body), "g")
		drivertest.Refused(t, err, feature)
	}
}

func answer(t *testing.T, req driver.Request, status int, contentType, reply string) ([]byte, driver.Usage, error) {
	t.Helper()
	out, err := drivertest.Build(t, New(), req, "gemini-up")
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

func TestStopReasons(t *testing.T) {
	for stop, want := range map[string]string{"STOP": "stop", "MAX_TOKENS": "length", "SAFETY": "content_filter",
		"RECITATION": "content_filter", "PROHIBITED_CONTENT": "content_filter", "BLOCKLIST": "content_filter",
		"SPII": "content_filter", "LANGUAGE": "content_filter", "IMAGE_SAFETY": "content_filter",
		"OTHER": "", "MALFORMED_FUNCTION_CALL": "", "CONTINUATION": "", "SOMETHING_NEW": ""} {
		reply := `{"candidates":[{"finishReason":"` + stop + `"}],"usageMetadata":{"promptTokenCount":3,"thoughtsTokenCount":2}}`
		got, u, err := answer(t, drivertest.Request(driver.DoorOpenAIChat, `{"model":"n","messages":[]}`), 200, "application/json", reply)
		var out struct {
			Choices []struct {
				Finish string `json:"finish_reason"`
			} `json:"choices"`
		}
		_ = json.Unmarshal(got, &out)
		if want == "" && err == nil || want != "" && (err != nil || len(out.Choices) != 1 || out.Choices[0].Finish != want) {
			t.Errorf("%s: %s %v", stop, got, err)
		}
		if u != (driver.Usage{InputToken: 3, ReasoningToken: 2}) {
			t.Errorf("%s: %+v", stop, u)
		}
	}
	got, u, err := answer(t, drivertest.Request(driver.DoorOpenAIChat, chat), 200, "text/event-stream",
		"data: {\"promptFeedback\":{\"blockReason\":\"SAFETY\"},\"usageMetadata\":{\"promptTokenCount\":3}}\n\n")
	if err != nil || !strings.Contains(string(got), `"content_filter"`) || u != (driver.Usage{InputToken: 3}) {
		t.Errorf("a blocked prompt: %s %v %+v", got, err, u)
	}
}

const partEvent = "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"abcdefghi\"}]}}]," +
	"\"usageMetadata\":{\"promptTokenCount\":14,\"cachedContentTokenCount\":4,\"candidatesTokenCount\":1}}\n\n"

func TestRead_Plain_Usage(t *testing.T) {
	reply := `{"usageMetadata":{"promptTokenCount":14,"cachedContentTokenCount":4,"toolUsePromptTokenCount":6,"candidatesTokenCount":15,"thoughtsTokenCount":5},"candidates":[{"finishReason":"STOP"}]}`
	_, u, err := answer(t, call("generateContent", nativeBody), 200, "application/json", reply)
	if want := (driver.Usage{InputToken: 16, CachedInputToken: 4, OutputToken: 15, ReasoningToken: 5}); err != nil || u != want {
		t.Errorf("%+v %v", u, err)
	}
}

func TestRead_Stream_EndsEarly(t *testing.T) {
	for _, tail := range []string{"", "data: {\"cand", "data: {\"error\":{\"message\":\"secret words\"}}\n\n", "data: {broken\n\n"} {
		got, u, err := answer(t, drivertest.Request(driver.DoorOpenAIChat, chat), 200, "text/event-stream", partEvent+tail)
		if err == nil || strings.Contains(string(got)+err.Error(), "secret words") {
			t.Errorf("%q: %v %s", tail, err, got)
		}
		if want := (driver.Usage{InputToken: 10, CachedInputToken: 4, OutputToken: 3, Estimated: true}); u != want {
			t.Errorf("%q: %+v", tail, u)
		}
	}
}

func TestRead_NoUsage_Estimated(t *testing.T) {
	req := call("generateContent", nativeBody)
	_, u, _ := answer(t, req, 200, "application/json", `{"candidates":[{"content":{"parts":[{"text":"abcdefghi"}]},"finishReason":"STOP"}]}`)
	est, _ := New().Estimate(req)
	if u.OutputToken != 3 || !u.Estimated || u.InputToken != est.InputTokens {
		t.Errorf("%+v", u)
	}
}

func TestRead_Refusal(t *testing.T) {
	body := `{"error":{"code":400,"message":"no ` + drivertest.Secret + ` here","status":"INVALID_ARGUMENT"}}`
	got, u, err := answer(t, drivertest.Request(driver.DoorOpenAIChat, chat), 400, "application/json", body)
	if err != nil || u != (driver.Usage{}) || strings.Contains(string(got), drivertest.Secret) ||
		!strings.Contains(string(got), `"param":null`) || !strings.Contains(string(got), "[removed]") {
		t.Errorf("%s %v", got, err)
	}
}

// The provider answers 400 to a key that is wrong, which is for the next provider and not the caller.
func TestClassify_WrongKey(t *testing.T) {
	const body = `{"error":{"code":400,"status":"INVALID_ARGUMENT","details":[{"reason":"API_KEY_INVALID"}]}}`
	resp := drivertest.Response(nil, 400, "application/json", body)
	if New().Classify(resp, nil) != driver.NextCandidate {
		t.Error("not the next candidate")
	}
	if left, _ := io.ReadAll(resp.Body); string(left) != body {
		t.Errorf("the body was eaten: %s", left)
	}
}

func TestContract(t *testing.T) {
	drivertest.Classify(t, New())
	drivertest.TextParts(t, New(), driver.DoorOpenAIChat, `{"messages":[{"role":"user","content":"one"}]}`, "one")
	drivertest.TextParts(t, New(), driver.DoorEmbeddings, `{"input":["one"]}`, "one")
}

// Guards read what the caller wrote in a native body, under either spelling.
func TestTextParts_Native(t *testing.T) {
	const body = `{"system_instruction":{"parts":[{"text":"s"}]},"contents":[{"parts":[{"text":"u"},{"inlineData":{"data":"AA"}}]},` +
		`{"role":"model","parts":{"functionCall":{"name":"f","args":{"q":["a"]}}}},{"parts":[{"function_response":{"name":"f","response":{"r":"b"}}}]}]}`
	drivertest.TextParts(t, New(), driver.DoorNative, body, "s", "u", "a", "b")
}

// An error of the native door has the provider's own shape, with the code of the table as its reason.
func TestErrorBody_Shape(t *testing.T) {
	want := `{"error":{"code":429,"message":"Slow down.","reason":"rate_limited","status":"RESOURCE_EXHAUSTED"}}`
	if got := string(New().ErrorBody(driver.DoorNative, 429, "rate_limited", "Slow down.")); got != want {
		t.Error(got)
	}
	got := string(New().ErrorBody(driver.DoorOpenAIChat, 429, "rate_limited", "Slow down."))
	if !strings.Contains(got, `"code":"rate_limited"`) {
		t.Error(got)
	}
}

func TestEstimate(t *testing.T) {
	e, err := New().Estimate(call("generateContent", nativeBody))
	if err != nil || e.MaxOutputTokens != 50 || e.Answers != 2 {
		t.Errorf("%+v %v", e, err)
	}
	// Both spellings of a name are one field to the provider.
	e, err = New().Estimate(call("generateContent", `{"generation_config":{"max_output_tokens":9}}`))
	if err != nil || e.MaxOutputTokens != 9 {
		t.Errorf("%+v %v", e, err)
	}
	if _, err = New().Estimate(call("generateContent", `{"generationConfig":{},"generation_config":{"maxOutputTokens":9}}`)); err == nil {
		t.Error("one field twice")
	}
	e, err = New().Estimate(drivertest.Request(driver.DoorEmbeddings, `{"input":"abcdef"}`))
	if err != nil || e.InputTokens != 2 {
		t.Errorf("%+v %v", e, err)
	}
}

func FuzzStream(f *testing.F) {
	f.Add(partEvent + "data: {\"candidates\":[{\"finishReason\":\"STOP\",\"content\":{\"parts\":[{\"functionCall\":{\"name\":\"a\"}}]}}]}\n\n")
	drivertest.Fuzz(f, New(), "gemini-up", driver.DoorOpenAIChat)
}
