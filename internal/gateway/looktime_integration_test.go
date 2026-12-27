//go:build integration

package gateway

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/driver/fake"
)

func notInTime(stage, action string) []any {
	return []any{map[string]any{"guard": "grd_1", "action": action, "reason": "not_in_time", "stage": stage}}
}

// refusedLate holds that an error names the guard and the reason, and nothing of the text.
func refusedLate(t *testing.T, body string) {
	t.Helper()
	assert.Contains(t, body, `"guard_refused"`)
	assert.Contains(t, body, `"guard":"grd_1"`)
	assert.Contains(t, body, `"reason":"not_in_time"`)
	assert.NotContains(t, body, "zq7")
}

// A question that the guards could not look at in their time is refused before anything is held or sent. Guards
// that only flag let it go and say so, and its answer is not kept for others.
func TestInput_OutOfTime(t *testing.T) {
	asked := `{"model":"house","messages":[{"role":"user","content":"to ` + marker + `"}]}`
	for _, action := range []string{"mask", "refuse"} {
		h := with(t, options{}, guarded("grd_1", 10, "input", action, "hold", emails))
		h.g.lookTime = 0
		resp, body := h.call(asked)
		assert.Equal(t, 400, resp.StatusCode, body)
		refusedLate(t, body)
		h.once(0)
		assert.Empty(t, h.a.Asked())
		published, _ := h.traced()
		assert.NotContains(t, published, "zq7")
	}
	h := with(t, options{}, guarded("grd_1", 10, "input", "flag", "hold", emails))
	h.g.lookTime = 0
	resp, body := h.call(asked)
	require.Equal(t, 200, resp.StatusCode, body)
	h.once(1)
	_, traces := h.traced()
	require.Len(t, traces, 1)
	assert.Equal(t, notInTime("input", "flag"), traces[0].Guards)
	for _, stage := range []string{"input", "output"} {
		kept := cachedName(t, "user", options{}, guarded("grd_1", 10, stage, "flag", "hold", emails))
		kept.g.lookTime = 0
		assert.Equal(t, "miss", kept.cacheOf(chat))
		assert.Equal(t, "miss", kept.cacheOf(chat), stage)
	}
}

func TestOutput_OutOfTime(t *testing.T) {
	plain := fake.Answer{Body: `{"model":"up-alpha","choices":[{"message":{"content":"to ` + marker + `"},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":3}}`}
	stream := fake.Answer{Events: append(events("to "+marker+" now"), usageTail...)}
	for _, c := range []struct {
		name, mode, body string
		answer           fake.Answer
	}{{"plain", "hold", chat, plain}, {"hold", "hold", streamed, stream}, {"chunk", "chunk", streamed, stream}} {
		for _, action := range []string{"mask", "refuse", "flag"} {
			t.Run(c.name+" "+action, func(t *testing.T) {
				h := with(t, options{}, guarded("grd_1", 10, "output", action, c.mode, emails))
				h.g.lookTime = 0
				h.a.Script(c.answer)
				resp, body := h.call(c.body)
				row := h.once(1)[0]
				published, traces := h.traced()
				require.Len(t, traces, 1)
				if action == "flag" {
					require.Equal(t, 200, resp.StatusCode, body)
					assert.Contains(t, body, marker)
					assert.Equal(t, notInTime("output", "flag"), traces[0].Guards)
					assert.Equal(t, "ok", row["status"])
					return
				}
				refusedLate(t, body)
				assert.Equal(t, 400, resp.StatusCode)
				assert.Equal(t, notInTime("output", "refuse"), traces[0].Guards)
				assert.NotContains(t, published, "zq7")
				assert.Equal(t, "refused", row["status"])
				assert.Equal(t, "guard_refused", row["error_code"])
				assert.Positive(t, row["credits"], "what was produced is paid for")
			})
		}
	}
}

// takes makes every look of a gateway last a time, by a clock that goes on by it whenever it is read.
func (h *harness) takes(d time.Duration) {
	var mu sync.Mutex
	at := time.Unix(0, 0)
	h.g.lookNow = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		at = at.Add(d)
		return at
	}
}

// The time is of one look and not of the whole answer: forty events whose looks take a second each are more than
// 15 seconds together, and all of them pass.
func TestOutput_LongAnswerIsNotOutOfTime(t *testing.T) {
	var texts []string
	for i := range 40 {
		texts = append(texts, fmt.Sprintf("part %d of a long answer. ", i))
	}
	for _, mode := range []string{"chunk", "hold"} {
		for _, action := range []string{"mask", "refuse", "flag"} {
			t.Run(mode+" "+action, func(t *testing.T) {
				h := with(t, options{}, guarded("grd_1", 10, "output", action, mode, emails))
				h.takes(time.Second)
				h.a.Script(fake.Answer{Events: append(events(texts...), usageTail...)})
				resp, body := h.call(streamed)
				require.Equal(t, 200, resp.StatusCode, body)
				assert.NotContains(t, body, "guard_refused")
				assert.Equal(t, strings.Join(texts, ""), joined(t, body)["content"])
				assert.Equal(t, "ok", h.once(1)[0]["status"])
				_, traces := h.traced()
				require.Len(t, traces, 1)
				assert.Empty(t, traces[0].Guards)
			})
		}
	}
}

// A single look that takes longer than it may lets nothing through, wherever in the answer it is.
func TestOutput_SlowLookIsRefused(t *testing.T) {
	stream := fake.Answer{Events: append(events("to "+marker+" now"), usageTail...)}
	for _, mode := range []string{"chunk", "hold"} {
		for _, action := range []string{"mask", "refuse"} {
			t.Run(mode+" "+action, func(t *testing.T) {
				h := with(t, options{}, guarded("grd_1", 10, "output", action, mode, emails))
				h.takes(lookTime)
				h.a.Script(stream)
				resp, body := h.call(streamed)
				assert.Equal(t, 400, resp.StatusCode)
				refusedLate(t, body)
			})
		}
	}
}

// A long text is given more time to be looked at whole: as much again for each megabyte begun, up to the 8 that
// are kept.
func TestLooking_TimeOfAText(t *testing.T) {
	for size, want := range map[int]time.Duration{0: 1, 1: 1, 1 << 20: 1, 1<<20 + 1: 2, 8 << 20: 8, 100 << 20: 8} {
		assert.Equal(t, want*lookTime, forText(lookTime, size), size)
	}
}

// slowly is a guard of twenty patterns, each of which reads a row of x to its end again and again.
func slowly(stage string) domain.Guard {
	var patterns []string
	for i := range 20 {
		patterns = append(patterns, fmt.Sprintf("x+[y%c]|x", 'A'+i))
	}
	config, _ := json.Marshal(map[string]any{"detector": "regex", "patterns": patterns})
	return guarded("grd_1", 10, stage, "refuse", "hold", string(config))
}

var rowOfX = strings.Repeat("x", 900_000)

// telling says when a setting is read.
type telling struct {
	Settings
	name string
	read chan struct{}
}

func (s telling) Bool(name string) bool {
	if name == s.name {
		s.read <- struct{}{}
	}
	return s.Settings.Bool(name)
}

// arrives is the driver fake, which says when the gateway has read an answer and is about to look at it.
type arrives struct {
	driver.Driver
	read chan struct{}
}

func (d arrives) Read(req driver.Request, resp *http.Response) (driver.Answer, error) {
	a, err := d.Driver.Read(req, resp)
	return arrived{a, d.read}, err
}

type arrived struct {
	driver.Answer
	read chan struct{}
}

func (a arrived) Next() ([]byte, string, bool, error) {
	defer func() { a.read <- struct{}{} }()
	return a.Answer.Next()
}

// The guard would refuse in the end. It is never heard, since the caller left while it looked.
func TestInput_CallerLeavesWhileGuardsLook(t *testing.T) {
	h := with(t, options{}, slowly("input"))
	h.g.lookTime = time.Hour
	read := make(chan struct{}, 1)
	h.g.Settings = telling{h.g.Settings, "huginn.names.model_slugs", read} // read by the step before the guards
	ctx, leave := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, h.srv.URL+path,
			strings.NewReader(`{"model":"house","messages":[{"role":"user","content":"`+rowOfX+`"}]}`))
		req.Header.Set("Authorization", "Bearer "+h.key)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			_ = resp.Body.Close()
		}
	}()
	<-read
	leave()
	<-done
	h.g.calls.Wait()
	assert.Empty(t, h.records(), "a refusal would be told")
	assert.Empty(t, h.a.Asked())
	h.once(0)
}

// longAnswer is a call whose answer keeps the guard busy for long. look tells when the answer has come.
func longAnswer(t *testing.T) (h *harness, look <-chan struct{}) {
	t.Helper()
	h = with(t, options{}, slowly("output"))
	h.g.lookTime = time.Hour
	h.a.Script(fake.Answer{Body: `{"model":"up-alpha","choices":[{"message":{"content":"` + rowOfX + `"}}],"usage":{"prompt_tokens":2,"completion_tokens":3}}`})
	read := make(chan struct{}, 1)
	h.g.Drivers = driver.NewRegistry(arrives{fake.NewDriver(), read})
	return h, read
}

func TestOutput_CallerLeavesWhileGuardsLook(t *testing.T) {
	h, look := longAnswer(t)
	ctx, leave := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, h.srv.URL+path, strings.NewReader(chat))
		req.Header.Set("Authorization", "Bearer "+h.key)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			_ = resp.Body.Close()
		}
	}()
	<-look
	leave()
	<-done
	row := h.once(1)[0]
	assert.Equal(t, "caller_gone", row["error_code"])
	assert.EqualValues(t, 3, row["output_token"], "what was produced is settled")
}

// The time of the whole call ends a look too.
func TestOutput_CallOverWhileGuardsLook(t *testing.T) {
	h, look := longAnswer(t)
	over, after := make(chan time.Time, 1), h.g.after
	h.g.after = func(d time.Duration) (<-chan time.Time, func()) {
		if d == 10*time.Minute {
			return over, func() {}
		}
		return after(d)
	}
	go func() {
		<-look
		over <- time.Time{}
	}()
	resp, body := h.call(chat)
	assert.Equal(t, 504, resp.StatusCode)
	assert.Contains(t, body, "upstream_timeout")
	assert.NotContains(t, body, "xxx")
	assert.Equal(t, "upstream_timeout", h.once(1)[0]["error_code"])
}

// A flag looks at a long answer only now and then. What came since the last look is looked at when the caller leaves.
func TestOutput_Flag_CallerLeavesBetweenTwoLooks(t *testing.T) {
	h := with(t, options{}, guarded("grd_1", 10, "output", "flag", "chunk", emails))
	plain := strings.Repeat("plain ", 20)
	var texts []string
	for range 74 {
		texts = append(texts, plain)
	}
	h.a.Script(fake.Answer{Events: events(append(texts, "to "+marker+" ", plain+"last")...), Stall: true})
	ctx, leave := context.WithCancel(t.Context())
	defer leave()
	resp := h.request(ctx, h.key, path, streamed)
	lines := bufio.NewReader(resp.Body)
	for {
		line, err := lines.ReadString('\n')
		require.NoError(t, err)
		if strings.Contains(line, "last") {
			break
		}
	}
	leave()
	_ = resp.Body.Close()
	assert.Equal(t, "caller_gone", h.once(1)[0]["error_code"])
	_, traces := h.traced()
	require.Len(t, traces, 1)
	assert.Equal(t, []any{map[string]any{"guard": "grd_1", "action": "flag", "detector": "email", "stage": "output"}}, traces[0].Guards)
}
