//go:build integration

package gateway

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"

	"github.com/iRavenIO/huginn/internal/driver/fake"
)

func TestTrace_TagWithAddressIsDropped(t *testing.T) {
	for _, at := range []string{"facts", "content"} {
		h := newHarness(t, options{})
		h.capture(map[string]any{"saga.capture": at})
		h.call(chat, "odin-tag-customer", "jane@corp.example", "odin-tag-to", "for Jane <jane@corp.example>",
			"odin-tag-hidden", "jane@\u200bcorp.example", "odin-tag-wide", "jane\uff20corp.example", "odin-tag-package", "pkg@1.2.3",
			"odin-session-id", "jane@corp.example", "odin-trace-id", "jane@corp.example", "odin-prompt", "jane@corp.example")
		got := h.traces()
		require.Len(t, got, 1)
		assert.Equal(t, map[string]string{"package": "pkg@1.2.3"}, got[0].Tags, at)
		assert.NotContains(t, string(h.queue.Sent(TraceSubject)[0].Message.Data), "jane", at)
		assert.NotContains(t, string(mustJSON(t, h.records())), "jane", "the record of usage holds no header")
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return b
}

func TestTrace_NoRoom_FactsAreSent(t *testing.T) {
	facts := func(h *harness, r traceRecord) {
		assert.Empty(t, r.Input+r.Output)
		assert.Empty(t, r.Media)
		assert.Equal(t, []string{"media:memory"}, r.Cut)
		assert.EqualValues(t, 3, r.Credits)
		assert.Zero(t, h.g.Dropped())
		assert.Zero(t, h.g.held)
	}
	// No room for the answer, and none for the request.
	for _, room := range []int64{10, 1000} {
		h := content(t)
		h.g.maxHeld = room
		h.call(chat)
		got := h.traces()
		require.Len(t, got, 1)
		facts(h, got[0])
	}
	// No place for content.
	h := content(t)
	h.g.maxTraces = 0
	h.call(chat)
	got := h.traces()
	require.Len(t, got, 1)
	facts(h, got[0])
	// Past the bound on facts too, it is dropped.
	h.g.maxFacts = 0
	h.call(chat)
	assert.Len(t, h.traces(), 1)
	assert.EqualValues(t, 1, h.g.Dropped())
}

func TestTrace_OneCallerLeavesPlacesForOthers(t *testing.T) {
	h := content(t)
	h.g.maxTraces = 4 // one for each caller
	q := h.gate()
	other := h.apiKey(t, nil, "huginn.call")
	for _, key := range []string{h.key, h.key, other} {
		read(t, h.request(t.Context(), key, path, chat))
		<-q.came
	}
	close(q.open)
	got := h.traces()
	require.Len(t, got, 3)
	var whole, without int
	for _, r := range got {
		if r.Input == "" {
			without++
		} else {
			whole++
		}
	}
	assert.Equal(t, []int{2, 1}, []int{whole, without})
	assert.Empty(t, h.g.shares, "all is given back")
}

func TestLift_BareBase64_ThroughACall(t *testing.T) {
	h := content(t)
	h.g.Media = &files{}
	picture := b64(strings.Repeat("p", 300<<10))
	asked := `{"model":"house","messages":[{"role":"user","content":[{"type":"input_audio","input_audio":{"data":"` + picture +
		`","format":"wav"}},{"type":"text","text":"the question after it"}]}]}`
	answer := `{"model":"up-alpha","data":[{"b64_json":"` + picture + `"}]}`
	h.a.Script(fake.Answer{Body: answer})
	_, body := h.call(asked)
	assert.Contains(t, body, picture, "the caller gets the bytes as they are")
	assert.Contains(t, string(h.a.Asked()[0].Body), picture, "so does the provider")
	got := h.traces()
	require.Len(t, got, 1)
	assert.Contains(t, got[0].Input, "the question after it")
	assert.NotContains(t, got[0].Input+got[0].Output, picture[:64])
	assert.Empty(t, got[0].Cut)
}

func zip(t *testing.T, text string) []byte {
	t.Helper()
	var b bytes.Buffer
	w := gzip.NewWriter(&b)
	_, _ = w.Write([]byte(text))
	require.NoError(t, w.Close())
	return b.Bytes()
}

// compresses makes both providers answer so, whatever they were asked for.
func (h *harness) compresses(status int, kind, encoding string, answer []byte, accept *atomic.Value) {
	for _, s := range []*fake.Server{h.a, h.b} {
		s.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			accept.Store(r.Header.Get("Accept-Encoding"))
			w.Header().Set("Content-Type", kind)
			w.Header().Set("Content-Encoding", encoding)
			w.WriteHeader(status)
			_, _ = w.Write(answer)
		})
	}
}

// raw calls as a client that opens nothing itself.
func (h *harness) unopened(body string) (*http.Response, []byte) {
	h.t.Helper()
	resp := h.request(h.t.Context(), h.key, path, body, "Accept-Encoding", "gzip")
	b, err := io.ReadAll(resp.Body)
	require.NoError(h.t, err)
	require.NoError(h.t, resp.Body.Close())
	return resp, b
}

func TestCompressedAnswer_NamedToCaller_SettledByEstimate_NoContent(t *testing.T) {
	said := `{"choices":[{"message":{"content":"my address is jane@corp.example"}}]}`
	for _, c := range []struct{ name, body, kind, text string }{
		{"plain", chat, "application/json", said},
		{"stream", streamed, "text/event-stream", "data: " + said + "\n\ndata: [DONE]\n\n"},
	} {
		h := content(t)
		var accept atomic.Value
		zipped := zip(t, c.text)
		h.compresses(200, c.kind, "gzip", zipped, &accept)
		resp, body := h.unopened(c.body)
		assert.Equal(t, "identity", accept.Load(), c.name)
		assert.Equal(t, "gzip", resp.Header.Get("Content-Encoding"), c.name)
		assert.Equal(t, zipped, body, "%s: the caller gets what the provider sent", c.name)
		got := h.traces()
		require.Len(t, got, 1, c.name)
		assert.Empty(t, got[0].Output, c.name)
		assert.Equal(t, []string{"unreadable:output"}, got[0].Cut, c.name)
		assert.Equal(t, c.body, got[0].Input, c.name)
		row := h.once(1)[0]
		assert.EqualValues(t, 1, row["estimated"], c.name)
		assert.EqualValues(t, 100, row["output_token"], "%s: the estimate of the request", c.name)
		assert.GreaterOrEqual(t, row["credits"], float64(200), c.name)
	}
}

func TestCompressedRefusal_IsReadableAndHoldsNoKey(t *testing.T) {
	refusal := `{"error":{"message":"bad field, key secret-alpha","type":"x"}}`
	for encoding, sent := range map[string][]byte{"gzip": zip(t, refusal), "br": []byte("not read secret-alpha")} {
		h := content(t)
		var accept atomic.Value
		h.compresses(400, "application/json", encoding, sent, &accept)
		resp, body := h.unopened(chat)
		assert.Equal(t, 400, resp.StatusCode, encoding)
		assert.Empty(t, resp.Header.Get("Content-Encoding"), encoding)
		assert.NotContains(t, string(body), "secret-alpha", encoding)
		assert.True(t, json.Valid(body), "%s: %q", encoding, body)
		if encoding == "gzip" {
			assert.Contains(t, string(body), "bad field, key [removed]")
		}
		assert.EqualValues(t, 0, h.once(1)[0]["credits"], "a refusal uses nothing")
	}
}

// own publishes the traces to a stream of the test's own, and the records of usage to another.
type own struct {
	js            jetstream.JetStream
	trace, events string
	tenant        string
}

func (o own) Publish(ctx context.Context, subject string, actor queue.Actor, data any) error {
	to := o.events
	if subject == TraceSubject {
		to = o.trace
	}
	m, err := queue.Envelope(o.tenant, subject, actor, data, time.Now())
	if err != nil {
		return err
	}
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	_, err = o.js.Publish(ctx, to, b)
	return err
}

func TestTrace_FullStreamDropsTheTraceOnly(t *testing.T) {
	h := content(t)
	stack := testkit.Stack(t)
	nc, err := nats.Connect(stack.Var("ODIN_QUEUE_URL"))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	name := ids.New("tst")
	ctx := context.Background()
	for _, s := range []struct {
		kind string
		most int64
	}{{"trace", 100}, {"events", -1}} {
		stream := "HTEST_" + name + "_" + s.kind
		_, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: stream, Subjects: []string{"htest." + name + "." + s.kind},
			Storage: jetstream.MemoryStorage, MaxBytes: s.most, Discard: jetstream.DiscardNew, Retention: jetstream.WorkQueuePolicy})
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, js.DeleteStream(ctx, stream)) })
	}
	h.g.Queue = own{js, "htest." + name + ".trace", "htest." + name + ".events", h.issuer.Tenant}
	resp, body := h.call(chat)
	require.Equal(t, 200, resp.StatusCode, body)
	h.g.calls.Wait()
	h.g.tracesUnderWay.Wait()
	assert.EqualValues(t, 1, h.g.Dropped())
	assert.Zero(t, h.g.Waiting(), "the record of usage was taken")
	events, err := js.Stream(ctx, "HTEST_"+name+"_events")
	require.NoError(t, err)
	info, err := events.Info(ctx)
	require.NoError(t, err)
	assert.EqualValues(t, 1, info.State.Msgs)
}

// ticking is a clock that moves at each reading.
type ticking struct{ n atomic.Int64 }

func (c *ticking) Now() time.Time {
	return time.Now().Add(time.Duration(c.n.Add(1)) * time.Second)
}

func TestTrace_DurationIsThatOfTheUsage(t *testing.T) {
	h := content(t)
	h.g.Clock = &ticking{}
	h.call(chat)
	got := h.traces()
	require.Len(t, got, 1)
	assert.EqualValues(t, h.records()[0]["duration_ms"], got[0].Ms)
}

// A file is named by its hash, so another record may name it: the gateway removes none.
func TestTrace_NotPublished_FilesStay(t *testing.T) {
	h := content(t)
	store := &files{}
	h.g.Media = store
	h.queue.SetDown(true)
	h.call(`{"model":"house","messages":[{"role":"user","content":"data:image/png;base64,` + b64("x") + `"}]}`)
	h.g.calls.Wait()
	h.g.tracesUnderWay.Wait()
	assert.Len(t, store.kept, 1)
	assert.EqualValues(t, 1, h.g.Dropped())
}
