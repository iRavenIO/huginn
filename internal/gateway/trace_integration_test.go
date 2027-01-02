//go:build integration

package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver/fake"
)

// capture publishes Saga's settings in a cache of the test's own, never in the stack's.
func (h *harness) capture(values map[string]any) {
	h.t.Helper()
	entry := map[string]any{}
	for name, v := range values {
		entry[name] = map[string]any{"value": v, "version": 1}
	}
	b, err := json.Marshal(map[string]any{"v": 1, "values": entry})
	require.NoError(h.t, err)
	c := testkit.Cache(testkit.Clock(time.Now()))
	require.NoError(h.t, c.Set(h.t.Context(), cache.Key("odin", "settings", "saga"), string(b), 0))
	h.g.SagaEntry = c
	h.g.refresh(h.t.Context())
}

func content(t *testing.T) *harness {
	h := newHarness(t, options{})
	h.capture(map[string]any{"saga.capture": "content"})
	return h
}

// traces waits for what is under way and gives what was published.
func (h *harness) traces() []traceRecord {
	h.t.Helper()
	h.g.calls.Wait()
	h.g.tracesUnderWay.Wait()
	var out []traceRecord
	for _, s := range h.queue.Sent(TraceSubject) {
		var rec traceRecord
		require.NoError(h.t, json.Unmarshal(s.Message.Data, &rec))
		out = append(out, rec)
	}
	return out
}

// gate holds every trace until the test lets it go, or until the gateway gives it up.
type gate struct {
	Publisher
	came, open chan struct{}
	ended      chan error // why a held trace was given up
}

func (h *harness) gate() *gate {
	g := &gate{h.g.Queue, make(chan struct{}, 100), make(chan struct{}), make(chan error, 100)}
	h.g.Queue = g
	return g
}

func (g *gate) Publish(ctx context.Context, subject string, actor queue.Actor, data any) error {
	if subject == TraceSubject {
		g.came <- struct{}{}
		select {
		case <-g.open:
		case <-ctx.Done():
			g.ended <- ctx.Err()
			return ctx.Err()
		}
	}
	return g.Publisher.Publish(ctx, subject, actor, data)
}

func TestTrace_RecordOfACall(t *testing.T) {
	h := content(t)
	resp, body := h.call(chat, "odin-trace-id", "tr-1", "odin-parent-id", "par-1", "odin-session-id", "ses 1",
		"odin-tag-team", "blue", "odin-prompt", "greet@3")
	require.Equal(t, 200, resp.StatusCode, body)
	got := h.traces()
	require.Len(t, got, 1)
	r := got[0]
	assert.Equal(t, resp.Header.Get("Odin-Call-Id"), r.Span)
	assert.Equal(t, []any{"tr-1", "par-1", "", "call", "huginn", "house", "house", "the-model", "prv_a", "rte_a", "ok", "greet"},
		[]any{r.Trace, r.Parent, r.Session, r.Kind, r.Source, r.Name, r.ModelName, r.Model, r.Provider, r.Route, r.Status, r.PromptName})
	assert.Equal(t, h.issuer.Tenant, r.Tenant)
	assert.EqualValues(t, 3, r.PromptVersion)
	assert.EqualValues(t, 3, r.Credits)
	assert.EqualValues(t, 1, r.Usage.InputToken)
	assert.Equal(t, map[string]string{"team": "blue"}, r.Tags)
	require.Len(t, r.Tries, 1)
	assert.Equal(t, 200, r.Tries[0].Status)
	assert.Equal(t, chat, r.Input)
	assert.Equal(t, body, r.Output)
	assert.Empty(t, r.Cut)
	assert.Zero(t, h.g.held, "everything held is given back")
	assert.Zero(t, h.g.traces)
}

// An installation without Saga: no message for it, of a call that was served or refused, and nothing held.
func TestTrace_WithoutSaga_NothingIsSent(t *testing.T) {
	h := content(t)
	var off atomic.Bool
	h.g.SagaOn = func(context.Context) (bool, error) { return !off.Load(), nil }
	h.g.refresh(t.Context())
	resp, body := h.call(chat)
	require.Equal(t, 200, resp.StatusCode, body)
	require.Len(t, h.traces(), 1, "with Saga there is one")

	// Switched off while a call runs: its content is given up too.
	release := make(chan struct{})
	a := saying("late")
	a.Wait = release
	h.a.Script(a)
	asked, done := len(h.a.Asked()), make(chan struct{})
	go func() { defer close(done); h.call(chat) }()
	require.Eventually(t, func() bool { return len(h.a.Asked()) > asked }, time.Minute, time.Millisecond)
	off.Store(true)
	h.g.refresh(t.Context())
	close(release)
	<-done
	for range 20 {
		resp, body = h.call(chat)
		require.Equal(t, 200, resp.StatusCode, body)
	}
	h.publish(func(r *domain.Rows) { r.Ceilings[0].Limit = 1 })
	resp, body = h.call(chat)
	require.Equal(t, 429, resp.StatusCode, body)
	h.g.tellGathered(h.g.Clock.Now().Add(time.Hour), true)
	require.Len(t, h.traces(), 1, "no message more")
	assert.Zero(t, h.g.held)
	assert.Zero(t, h.g.Dropped(), "a trace that nobody wants is not a lost one")
	assert.NotEmpty(t, h.records(), "the usage is recorded as before")
}

func TestTrace_StreamIsJoinedAsSent(t *testing.T) {
	h := content(t)
	h.a.Script(fake.Answer{Events: append(events("he", "llo"), "[DONE]")})
	_, body := h.call(streamed)
	got := h.traces()
	require.Len(t, got, 1)
	assert.True(t, got[0].Stream)
	assert.Equal(t, body, got[0].Output)
}

func TestTrace_FactsHoldAndSendNoContent(t *testing.T) {
	h := newHarness(t, options{})
	h.capture(map[string]any{"saga.capture": "content", "saga.capture.names": []string{"house=facts"}})
	q := h.gate()
	h.call(chat)
	<-q.came
	h.g.mu.Lock()
	held := h.g.held
	h.g.mu.Unlock()
	assert.Zero(t, held)
	close(q.open)
	got := h.traces()
	require.Len(t, got, 1)
	assert.Empty(t, got[0].Input+got[0].Output)
	assert.Empty(t, got[0].Media)
}

func TestTraceOff_SendsNothing(t *testing.T) {
	h := content(t)
	h.call(chat, "odin-trace", "off")
	assert.Empty(t, h.traces())
	h.capture(map[string]any{"saga.capture": "content", "saga.capture.names": []string{"house=off"}})
	h.call(chat)
	h.call(chat, "odin-trace", "content")
	assert.Empty(t, h.traces())
	assert.Zero(t, h.g.held)
	assert.Zero(t, h.g.Dropped())
}

func TestTrace_HeaderOnlyLowers(t *testing.T) {
	h := newHarness(t, options{})
	h.capture(map[string]any{"saga.capture": "facts"})
	h.call(chat, "odin-trace", "content")
	got := h.traces()
	require.Len(t, got, 1)
	assert.Empty(t, got[0].Input+got[0].Output)
}

func TestAnswer_ByteForByte_CaptureOnAndOff(t *testing.T) {
	var lifted, records int
	picture := `{"model":"up-alpha","choices":[{"message":{"content":"data:image/png;base64,` + b64("made up") + `"}}]}`
	for name, c := range map[string]struct {
		body   string
		answer fake.Answer
	}{
		"plain":   {chat, fake.Answer{Body: picture}},
		"stream":  {streamed, fake.Answer{Events: append(events("a", "b"), "[DONE]")}},
		"refused": {chat, fake.Answer{Status: 400, Body: `{"error":{"message":"no","type":"x"}}`}},
		"failed":  {chat, fake.Answer{Status: 401, Body: `{}`}},
	} {
		// A harness for each case, so that no answer scripted for one is left for another.
		h := content(t)
		h.g.Media = &files{}
		var bodies []string
		var codes []int
		for _, header := range []string{"content", "off"} {
			h.a.Script(c.answer)
			h.b.Script(c.answer)
			resp, body := h.call(c.body, "odin-trace", header)
			bodies, codes = append(bodies, body), append(codes, resp.StatusCode)
		}
		assert.Equal(t, bodies[0], bodies[1], name)
		assert.Equal(t, codes[0], codes[1], name)
		for _, r := range h.traces() {
			records++
			lifted += len(r.Media)
			assert.NotContains(t, r.Output, b64("made up"), name)
		}
	}
	assert.Equal(t, 4, records)
	assert.Equal(t, 1, lifted)
}

func TestTrace_NeverHoldsCredentialOrAddress(t *testing.T) {
	for _, at := range []string{"facts", "content"} {
		h := newHarness(t, options{})
		h.capture(map[string]any{"saga.capture": at})
		// The provider echoes its own secret and address in a refusal, and the caller repeats its key.
		echo := fake.Answer{Status: 400, Body: `{"error":{"message":"key secret-alpha at ` + h.a.URL + `/v1","type":"x"}}`}
		h.a.Script(echo)
		mine := "https://files.example/x?sig=made-up"
		h.call(`{"model":"house","messages":[{"role":"user","content":"my key `+h.key+` and `+mine+`"}]}`,
			"odin-tag-key", "secret-alpha", "odin-tag-link", mine, "odin-session-id", "s1", "Cookie", "c=made-up-cookie")
		got := h.traces()
		require.Len(t, got, 1, at)
		raw := string(h.queue.Sent(TraceSubject)[0].Message.Data)
		for _, never := range []string{h.key, "secret-alpha", "secret-beta", h.a.URL, h.b.URL, "made-up-cookie", "Bearer", "Authorization"} {
			assert.NotContains(t, raw, never, at)
		}
		assert.NotContains(t, got[0].Tags, "key")
		if at == "facts" {
			assert.NotContains(t, raw, "files.example")
		} else {
			assert.Contains(t, got[0].Input, mine, "an address in the caller's own text is content")
		}
	}
}

func TestTraceIsOffThePath(t *testing.T) {
	h := content(t)
	q := h.gate()
	// The answer is whole while the trace cannot be sent.
	resp, body := h.call(chat)
	require.Equal(t, 200, resp.StatusCode, body)
	<-q.came
	assert.Empty(t, h.queue.Sent(TraceSubject))
	close(q.open)
	assert.Len(t, h.traces(), 1)
}

func TestTrace_AnswerPastItsBoundIsCutAndNamed(t *testing.T) {
	h := content(t)
	h.g.maxOutput = 20
	_, body := h.call(chat)
	got := h.traces()
	require.Len(t, got, 1)
	assert.Equal(t, body[:20], got[0].Output)
	assert.Equal(t, []string{"output"}, got[0].Cut)
}

func TestTrace_PanicIsCaught(t *testing.T) {
	h := content(t)
	h.g.Media = &files{panic: true}
	resp, _ := h.call(`{"model":"house","messages":[{"role":"user","content":"data:image/png;base64,` + b64("x") + `"}]}`)
	assert.Equal(t, 200, resp.StatusCode)
	assert.Empty(t, h.traces())
	assert.EqualValues(t, 1, h.g.Dropped())
	assert.Zero(t, h.g.traces)
	assert.Zero(t, h.g.held)
}

func TestTrace_StopFinishesOrDrops(t *testing.T) {
	// Finishes: Stop waits for the trace.
	h := content(t)
	q := h.gate()
	h.call(chat)
	<-q.came
	done := make(chan struct{})
	go func() { h.g.Stop(context.Background(), time.Hour); close(done) }()
	for closed := false; !closed; {
		h.g.mu.Lock()
		closed = h.g.noTraces
		h.g.mu.Unlock()
		select {
		case <-done:
			t.Fatal("Stop did not wait for the trace")
		default:
		}
	}
	close(q.open)
	<-done
	assert.Len(t, h.queue.Sent(TraceSubject), 1)

	// Drops: when the time to stop is over, the trace is ended and counted.
	h = content(t)
	q = h.gate()
	h.call(chat)
	<-q.came
	h.g.Stop(context.Background(), 0)
	assert.ErrorIs(t, <-q.ended, context.Canceled, "Stop ended it, not its own time limit")
	h.g.tracesUnderWay.Wait()
	assert.EqualValues(t, 1, h.g.Dropped())
	assert.Empty(t, h.queue.Sent(TraceSubject))
}

// relay stands between a client and the stack's queue, so that a test can stop its own way there and leave the
// shared queue alone.
func relay(t *testing.T, to string) (address string, stop func()) {
	t.Helper()
	u, err := url.Parse(to)
	require.NoError(t, err)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var mu sync.Mutex
	var open []net.Conn
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", u.Host)
			if err != nil {
				_ = in.Close()
				continue
			}
			mu.Lock()
			open = append(open, in, out)
			mu.Unlock()
			go func() { _, _ = io.Copy(in, out) }()
			go func() { _, _ = io.Copy(out, in) }()
		}
	}()
	stop = sync.OnceFunc(func() {
		_ = l.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range open {
			_ = c.Close()
		}
	})
	t.Cleanup(stop)
	out := *u
	out.Host = l.Addr().String()
	return out.String(), stop
}

func TestQueueStopped_NoCallFails_Counted(t *testing.T) {
	h := content(t)
	stack := testkit.Stack(t)
	address, stop := relay(t, stack.Var("ODIN_QUEUE_URL"))
	conn, err := queue.Open(address, h.issuer.Tenant)
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	require.NoError(t, conn.Ping(t.Context()))
	stop()
	h.g.Queue = conn
	for range 3 {
		resp, body := h.call(chat)
		require.Equal(t, 200, resp.StatusCode, body)
	}
	h.g.calls.Wait()
	h.g.tracesUnderWay.Wait()
	assert.EqualValues(t, 3, h.g.Dropped())
}

func TestLift_SameFileStoredOnce(t *testing.T) {
	h := content(t)
	stack := testkit.Stack(t)
	store := stack.Blob("saga")
	h.g.Media = BlobMedia{Open: func(context.Context) (*blob.Store, error) { return store, nil }}
	t.Cleanup(func() {
		list, err := store.List(context.Background(), "media/", "")
		assert.NoError(t, err)
		for _, o := range list {
			assert.NoError(t, store.Delete(context.Background(), o.Key))
		}
	})
	body := `{"model":"house","messages":[{"role":"user","content":"data:image/png;base64,` + b64("one file") +
		`"},{"role":"user","content":"data:image/png;base64,` + b64("one file") + `"}]}`
	h.call(body)
	first := h.traces()
	require.Len(t, first, 1)
	require.Len(t, first[0].Media, 1)
	assert.Equal(t, 2, strings.Count(first[0].Input, first[0].Media[0]))
	list, err := store.List(t.Context(), "media/", "")
	require.NoError(t, err)
	require.Len(t, list, 1)
	h.call(body)
	assert.Len(t, h.traces(), 2)
	again, err := store.List(t.Context(), "media/", "")
	require.NoError(t, err)
	assert.Equal(t, list, again, "the file was not written again")
}

func TestTrace_LevelLoweredDuringTheCallCounts(t *testing.T) {
	h := content(t)
	wait := make(chan struct{})
	h.a.Script(fake.Answer{Body: `{"model":"up-alpha","choices":[]}`, Wait: wait})
	done := make(chan struct{})
	go func() { defer close(done); h.call(chat) }()
	for len(h.a.Asked()) == 0 {
		runtime.Gosched()
	}
	h.capture(map[string]any{"saga.capture": "facts"})
	close(wait)
	<-done
	got := h.traces()
	require.Len(t, got, 1)
	assert.Empty(t, got[0].Input+got[0].Output)
}

// A program that is not Odin's own says where its call belongs in the standard header. The call of it and a refused one stand under that
// span, and a broken header costs the call nothing.
func TestTrace_StandardHeader(t *testing.T) {
	const trace, span = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"
	const good = "00-" + trace + "-" + span + "-00"
	h := content(t)
	for _, c := range []struct {
		headers       []string
		trace, parent string
	}{
		{[]string{"traceparent", good}, trace, span},
		{[]string{"traceparent", good, "Odin-Trace-Id", "mine", "Odin-Parent-Id", "above"}, "mine", "above"},
		{[]string{"traceparent", good, "Odin-Trace-Id", "mine"}, "mine", ""},
		{[]string{"traceparent", "00-" + trace}, "", ""},
	} {
		before := len(h.traces())
		resp, body := h.call(chat, c.headers...)
		require.Equal(t, 200, resp.StatusCode, body)
		all := h.traces()
		require.Len(t, all, before+1)
		got := all[before]
		if c.trace == "" {
			c.trace = got.Span
		}
		assert.Equal(t, []string{c.trace, c.parent}, []string{got.Trace, got.Parent}, c.headers)
	}
}
