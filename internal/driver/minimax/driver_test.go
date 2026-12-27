package minimax

import (
	"io"
	"strings"
	"testing"

	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/driver/drivertest"
)

const native = `{"model":"n", "messages":[{"role":"user","content":"Hello <&>"}],"max_completion_tokens":50}`

const streaming = `{"model":"n","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"a"}]}`

func TestFromChat_minimax(t *testing.T) { drivertest.Run(t, New()) }

func TestBuild_BodyUnchangedButModel(t *testing.T) {
	out, err := drivertest.Build(t, New(), drivertest.Request(driver.DoorOpenAIChat, native), "MiniMax-M4")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(out.Body)
	if want := strings.Replace(native, `"n"`, `"MiniMax-M4"`, 1); string(body) != want {
		t.Errorf("%s", body)
	}
}

func TestBuild_DropsOdinHeadersAndCallerCredential(t *testing.T) {
	req := drivertest.Request(driver.DoorOpenAIChat, native)
	req.Header.Set("Authorization", "Bearer caller")
	req.Header.Set("Odin-Policy", "split")
	req.Header.Set("Cookie", "a=b")
	out, err := drivertest.Build(t, New(), req, "MiniMax-M4")
	if err != nil {
		t.Fatal(err)
	}
	if h := out.Header; h.Get("Authorization") != "Bearer "+drivertest.Secret || h.Get("Odin-Policy") != "" || h.Get("Cookie") != "" {
		t.Errorf("%v", h)
	}
}

func TestTranslation_UnsupportedFeatureRefused(t *testing.T) {
	_, err := drivertest.Build(t, New(), drivertest.Request(driver.DoorOpenAIChat, `{"model":"n","service_tier":"priority","messages":[]}`), "m")
	if err == nil {
		t.Error("the priority tier costs more")
	}
	for _, path := range []string{"t2a_v2", "video_generation", "responses"} {
		r := drivertest.Request(driver.DoorNative, native)
		r.Path = path
		if _, err := drivertest.Build(t, New(), r, "m"); err == nil {
			t.Errorf("path %q was accepted", path)
		}
	}
}

func answer(t *testing.T, body string, status int, contentType, reply string) ([]byte, driver.Usage, error) {
	t.Helper()
	req := drivertest.Request(driver.DoorOpenAIChat, body)
	out, err := drivertest.Build(t, New(), req, "MiniMax-M4")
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

const part = "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"abcdef\",\"content\":\"ghi\"}}],\"base_resp\":{\"status_code\":0}}\n\n"

const finished = "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n"

// The provider reports a fault with status 200 in base_resp.
func TestRead_FaultWithStatus200(t *testing.T) {
	reply := `{"base_resp":{"status_code":1002,"status_msg":"secret words"}}`
	got, _, err := answer(t, native, 200, "application/json", reply)
	if err == nil || strings.Contains(string(got)+err.Error(), "secret words") {
		t.Errorf("plain: %s %v", got, err)
	}
	got, _, err = answer(t, streaming, 200, "text/event-stream", "data: "+reply+"\n\n")
	if err == nil || strings.Contains(string(got), "secret words") {
		t.Errorf("stream: %s %v", got, err)
	}
}

// Thinking is produced and billed, so it counts when the provider's count does not arrive.
func TestRead_Stream_EndsEarly(t *testing.T) {
	for _, tail := range []string{"", "data: {\"cho", "data: {broken\n\n", "data: [DONE]\n\n"} {
		_, u, err := answer(t, streaming, 200, "text/event-stream", part+tail)
		if err == nil {
			t.Errorf("%q: no error", tail)
		}
		est, _ := New().Estimate(drivertest.Request(driver.DoorOpenAIChat, streaming))
		if want := (driver.Usage{InputToken: est.InputTokens, OutputToken: 3, Estimated: true}); u != want {
			t.Errorf("%q: %+v", tail, u)
		}
	}
}

// No end marker is documented: a stream that has a finish reason is whole with or without one.
func TestRead_Stream_End(t *testing.T) {
	for _, tail := range []string{"", "data: [DONE]\n\n"} {
		_, u, err := answer(t, streaming, 200, "text/event-stream", part+finished+tail)
		if err != nil || !u.Estimated || u.OutputToken != 3 {
			t.Errorf("%q: %+v %v", tail, u, err)
		}
	}
}

func TestRead_Refusal(t *testing.T) {
	got, u, err := answer(t, native, 400, "application/json", `{"error":{"message":"no `+drivertest.Secret+`"}}`)
	if err != nil || u != (driver.Usage{}) || strings.Contains(string(got), drivertest.Secret) {
		t.Errorf("%s %v", got, err)
	}
}

func TestContract(t *testing.T) {
	drivertest.Classify(t, New())
	drivertest.ErrorShapes(t, New())
	drivertest.TextParts(t, New(), driver.DoorOpenAIChat, `{"messages":[{"role":"user","content":"one"}]}`, "one")
}

func TestEstimate(t *testing.T) {
	e, err := New().Estimate(drivertest.Request(driver.DoorOpenAIChat, native))
	if err != nil || e.MaxOutputTokens != 50 || e.InputTokens == 0 {
		t.Errorf("%+v %v", e, err)
	}
}

func FuzzStream(f *testing.F) {
	f.Add(part + finished + "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2}}\n\ndata: [DONE]\n\n")
	drivertest.Fuzz(f, New(), "MiniMax-M4", driver.DoorOpenAIChat)
}
