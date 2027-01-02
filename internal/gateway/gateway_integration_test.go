//go:build integration

package gateway

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"

	"github.com/iRavenIO/huginn/internal/apitest"
	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/driver/anthropic"
	"github.com/iRavenIO/huginn/internal/driver/fake"
	"github.com/iRavenIO/huginn/internal/driver/gemini"
	"github.com/iRavenIO/huginn/internal/driver/minimax"
	"github.com/iRavenIO/huginn/internal/driver/openai"
	"github.com/iRavenIO/huginn/internal/health"
	"github.com/iRavenIO/huginn/internal/meterkeys"
	"github.com/iRavenIO/huginn/internal/xlate"
)

// prefixed keeps a test's counters apart from everything else in the stack's cache.
type prefixed struct {
	cache.Client
	p string
}

func (c prefixed) Run(ctx context.Context, s *cache.Script, keys []string, args ...any) (any, error) {
	k := make([]string, len(keys))
	for i := range keys {
		k[i] = c.p + keys[i]
	}
	return c.Client.Run(ctx, s, k, args...)
}

type plainSealer struct{ catalog.Sealer }

func (plainSealer) Open(_ context.Context, _, sealed, _ string) ([]byte, error) {
	return []byte(sealed), nil
}

type settings struct{ maxBody int64 }

func (s settings) Bool(string) bool   { return true }
func (s settings) Text(string) string { return "UTC" }
func (s settings) Int(name string) int64 {
	switch name {
	case "huginn.call.max_body_mb":
		return s.maxBody
	case "huginn.call.timeout_first_byte_seconds":
		return 60
	case "huginn.call.timeout_seconds":
		return 600
	}
	return 100 // default_output_tokens
}

// boom is the driver fake whose answers panic when read.
type boom struct{ driver.Driver }

func (boom) Name() string { return "boom" }
func (b boom) Read(req driver.Request, resp *http.Response) (driver.Answer, error) {
	a, err := b.Driver.Read(req, resp)
	return panicking{a}, err
}

type panicking struct{ driver.Answer }

func (panicking) Next() ([]byte, string, bool, error) { panic("test") }

type harness struct {
	t       *testing.T
	g       *Gateway
	srv     *httptest.Server
	issuer  *testkit.Issuer
	queue   *testkit.FakeQueue
	cache   prefixed
	meter   *meterkeys.Meter
	a, b    *fake.Server
	waits   []time.Duration
	mu      sync.Mutex
	expired atomic.Bool // the first-byte limit has passed
	whole   atomic.Bool // the limit of a whole try has passed
	renewal chan time.Time
	key     string
	web     cache.Client
	// publish changes the catalogue the gateway reads.
	publish func(edit func(*domain.Rows))
	// heimdall lists the keys that apiKey made.
	heimdall heimdall
}

type options struct {
	policy    string // of the model
	doors     []string
	limit     int64 // of the installation
	retries   int64
	driver    string // of the first provider
	noPrice   bool
	visibleTo string
	budgetA   int64
	ceilings  []domain.Ceiling // besides the installation's
	edit      func(*domain.Rows)
	// clock is the meter's; nil is the machine's.
	clock clock.Clock
	// web keeps the limits and the list of origins of a test that needs its own.
	web cache.Client
}

const zero = "grp_01hzzzzzzzzzzzzzzzzzzzzzzz"

func newHarness(t *testing.T, o options) *harness {
	t.Helper()
	stack := testkit.Stack(t)
	c := stack.Cache()
	h := &harness{t: t, a: fake.NewServer(), b: fake.NewServer(), renewal: make(chan time.Time),
		cache: prefixed{c, "gwtest-" + ids.New("tst") + ":"}}
	t.Cleanup(h.a.Close)
	t.Cleanup(h.b.Close)
	// Every key under the test's own word is removed.
	own := h.cache.p
	t.Cleanup(func() {
		_, err := c.Run(context.Background(), cache.NewScript("for _, k in ipairs(redis.call('KEYS', ARGV[1])) do redis.call('DEL', k) end return 0"),
			nil, own+"*")
		assert.NoError(t, err)
	})
	if o.limit == 0 {
		o.limit = 1 << 40
	}
	if o.driver == "" {
		o.driver = "fake"
	}
	if o.visibleTo == "" {
		o.visibleTo = `"all"`
	}

	drivers := driver.NewRegistry(xlate.NewMessages(fake.NewDriver()), boom{xlate.NewMessages(fake.NewDriver())},
		xlate.NewMessages(openai.New()), anthropic.New(), gemini.New(), xlate.NewMessages(minimax.New()))
	doors := o.doors
	if doors == nil {
		doors = []string{"openai_chat", "openai_responses", "embeddings", "native", "anthropic_messages"}
	}
	rows := domain.Rows{Version: 1,
		Providers: []domain.Provider{
			{ID: "prv_a", Driver: o.driver, Name: "alpha", BaseURL: h.a.URL, SecretSealed: "secret-alpha", Enabled: true},
			{ID: "prv_b", Driver: "fake", Name: "beta", BaseURL: h.b.URL, SecretSealed: "secret-beta", Enabled: true},
		},
		Models: []domain.Model{{ID: "mdl_a", Slug: "the-model", Doors: doors, ContextTokens: 1000000, OutputTokens: 1000,
			Policy: cmp.Or(o.policy, "priority"), Retries: o.retries, Enabled: true}},
		Routes: []domain.Route{
			{ID: "rte_a", ModelID: "mdl_a", ProviderID: "prv_a", UpstreamModel: "up-alpha", Priority: 1, Weight: 1, Enabled: true},
			{ID: "rte_b", ModelID: "mdl_a", ProviderID: "prv_b", UpstreamModel: "up-beta", Priority: 2, Weight: 1, Enabled: true},
		},
		Names: []domain.Name{{ID: "nam_a", Name: "house", Policy: "priority", VisibleTo: json.RawMessage(o.visibleTo),
			CacheScope: "user", CacheTTL: 60, Enabled: true, Models: []domain.NameModel{{Model: "mdl_a", Priority: 1, Weight: 1}}}},
		Ceilings: []domain.Ceiling{{ID: "cel_a", SubjectKind: "installation", Window: "month", Limit: o.limit, WarnPercent: 80, Enabled: true}},
	}
	rows.Ceilings = append(rows.Ceilings, o.ceilings...)
	if o.budgetA > 0 {
		window := "month"
		rows.Providers[0].BudgetCredit, rows.Providers[0].BudgetWindow = &o.budgetA, &window
	}
	for _, p := range [][2]string{{"prv_a", "up-alpha"}, {"prv_b", "up-beta"}} {
		for unit, credits := range map[string]int64{"input_token": 1, "output_token": 2} {
			if o.noPrice && unit == "output_token" {
				continue
			}
			rows.Prices = append(rows.Prices, domain.Price{ID: ids.New("prc"), ProviderID: p[0], UpstreamModel: p[1], Unit: unit, Credits: credits, Per: 1})
		}
	}
	if o.edit != nil {
		o.edit(&rows)
	}
	doc, err := domain.Build(rows, time.Now()).Encode()
	require.NoError(t, err)
	published := testkit.Cache(testkit.Clock(time.Now()))
	require.NoError(t, published.Set(t.Context(), catalog.Key, string(doc), 0))
	follower := &catalog.Follower{Cache: published, Sealer: plainSealer{}, Drivers: drivers}
	require.NoError(t, follower.Load(t.Context()))
	h.publish = func(edit func(*domain.Rows)) {
		rows.Version++
		edit(&rows)
		doc, err := domain.Build(rows, time.Now()).Encode()
		require.NoError(t, err)
		require.NoError(t, published.Set(t.Context(), catalog.Key, string(doc), 0))
		require.NoError(t, follower.Load(t.Context()))
	}

	h.meter, err = meterkeys.New(h.cache, cmp.Or(o.clock, clock.Clock(clock.System{})))
	require.NoError(t, err)
	require.NoError(t, c.Set(t.Context(), h.cache.p+h.meter.ReadyKey(), "1", time.Hour))
	h.issuer = testkit.NewIssuer(t, c, clock.System{})
	h.queue = testkit.Queue(h.issuer.Tenant, testkit.Clock(time.Now()))
	h.g = New(Config{Users: h.issuer.Verifier().Published, Catalogue: follower.Current, Drivers: drivers, Meter: h.meter, Queue: h.queue, Settings: settings{maxBody: 1},
		Clock: cmp.Or(o.clock, clock.Clock(clock.System{})), Tenant: h.issuer.Tenant, ID: ids.New("gwi"), Health: health.New(h.cache, "huginn"), Cache: answers{h.cache}})
	// A seam of the test only: the fake providers stand on loopback, which the program never dials.
	h.g.dial = func(bool, bool) dialFunc { return (&net.Dialer{}).DialContext }
	h.g.after = func(d time.Duration) (<-chan time.Time, func()) {
		done := make(chan time.Time, 1)
		switch {
		case d < time.Second: // a wait before a retry
			h.mu.Lock()
			h.waits = append(h.waits, d)
			h.mu.Unlock()
			done <- time.Time{}
		case d == time.Minute && h.expired.Load(), d == 10*time.Minute && h.whole.Load():
			done <- time.Time{}
		case d == meterkeys.RenewEvery:
			return h.renewal, func() {}
		}
		return done, func() {}
	}
	// The list of origins is one entry for the whole installation, so no test writes it to the stack.
	h.web = o.web
	if h.web == nil {
		h.web = c
	}
	h.srv = httptest.NewServer(serve(t, h.g, h.issuer, h.web))
	t.Cleanup(h.srv.Close)
	h.key = h.apiKey(t, nil, "huginn.call")
	return h
}

// serve is the router of the program over a gateway.
func serve(t *testing.T, g *Gateway, issuer *testkit.Issuer, web cache.Client) http.Handler {
	t.Helper()
	rt := authz.NewRouter(authz.Deps{
		Limits:       httpx.Limits{Product: "huginn", Cache: web, Clock: clock.System{}},
		BaseURL:      issuer.Base,
		InstallState: func(context.Context) (string, error) { return "installed", nil },
		Verifier:     issuer.Verifier(),
	})
	g.Register(rt)
	return APIKey(rt.Public())
}

const chat = `{"model":"house","messages":[{"role":"user","content":"hello"}]}`
const streamed = `{"model":"house","stream":true,"messages":[{"role":"user","content":"hello"}]}`
const path = "/huginn/v1/chat/completions"

func (h *harness) request(ctx context.Context, key, url, body string, header ...string) *http.Response {
	h.t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.srv.URL+url, strings.NewReader(body))
	require.NoError(h.t, err)
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(h.t, err)
	return resp
}

func (h *harness) call(body string, header ...string) (*http.Response, string) {
	h.t.Helper()
	resp := h.request(h.t.Context(), h.key, path, body, header...)
	return resp, read(h.t, resp)
}

func read(t *testing.T, resp *http.Response) string {
	b, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.NoError(t, err)
	apitest.Answer(t, resp.Request.Method, resp.Request.URL.Path, resp.StatusCode, b)
	return string(b)
}

// apiKey makes a key and removes its record after the test.
func (h *harness) apiKey(t *testing.T, fields map[string]any, scopes ...string) string {
	t.Helper()
	raw := h.issuer.KeyWith(t, fields, scopes...)
	h.heimdall.add(keyID(raw), fields, scopes)
	t.Cleanup(func() { assert.NoError(t, h.cache.Client.Del(context.Background(), testkit.KeyEntry(raw))) })
	return raw
}

// counted reads the installation's cell.
func (h *harness) counted() meterkeys.Amounts {
	h.t.Helper()
	cells, err := meterkeys.Cells(meterkeys.Catalogue{Zone: time.UTC, Providers: map[string]*meterkeys.Budget{"prv_a": nil},
		Ceilings: []meterkeys.Ceiling{{SubjectKind: "installation", Window: "month", Limit: 1 << 40}}},
		meterkeys.Caller{Key: "key_x"}, "prv_a", time.Now())
	require.NoError(h.t, err)
	a, err := h.meter.State(context.Background(), cells)
	require.NoError(h.t, err)
	return a[0]
}

// records returns the data of every record of a call.
func (h *harness) records() []map[string]any {
	var out []map[string]any
	for _, s := range h.queue.Sent(Settled) {
		b, err := json.Marshal(s.Message.Data)
		require.NoError(h.t, err)
		var m map[string]any
		require.NoError(h.t, json.Unmarshal(b, &m))
		out = append(out, m)
	}
	return out
}

// counting are the records but those of calls refused with nothing held (refused_integration_test.go).
func (h *harness) counting() (out []map[string]any) {
	for _, r := range h.records() {
		if r["stands_for"] == nil || r["stands_for"] == 0.0 {
			out = append(out, r)
		}
	}
	return out
}

// once requires that the calls so far have ended, that nothing stays held and that there are n records of
// calls that held an amount, whose credits are all that was counted.
func (h *harness) once(n int) []map[string]any {
	h.t.Helper()
	h.g.calls.Wait()
	rows := h.counting()
	require.Len(h.t, rows, n)
	var sum int64
	for _, r := range rows {
		sum += int64(r["credits"].(float64))
	}
	assert.Equal(h.t, meterkeys.Amounts{Settled: sum}, h.counted())
	return rows
}

func events(texts ...string) []string {
	var out []string
	for _, s := range texts {
		out = append(out, `{"model":"up-alpha","choices":[{"index":0,"delta":{"content":"`+s+`"}}]}`)
	}
	return out
}

func TestCall_EndToEnd_openai_chat(t *testing.T) {
	h := newHarness(t, options{})
	resp, body := h.call(chat)
	require.Equal(t, 200, resp.StatusCode, body)
	assert.Contains(t, body, `"model":"house"`)
	asked := h.a.Asked()
	require.Len(t, asked, 1)
	assert.Contains(t, string(asked[0].Body), `"model":"up-alpha"`)
	rows := h.once(1)
	assert.EqualValues(t, 3, rows[0]["credits"]) // 1 input at 1, 1 output at 2
	assert.EqualValues(t, "ok", rows[0]["status"])
	assert.EqualValues(t, 0, rows[0]["estimated"])
}

// The Messages door is served by a provider that speaks a chat, and charged by what that one counted.
func TestCall_EndToEnd_anthropic_messages(t *testing.T) {
	const asked = `{"model":"house","max_tokens":20,"messages":[{"role":"user","content":"hi"}]}`
	h := newHarness(t, options{})
	h.a.Script(fake.Answer{Body: `{"model":"up-alpha","choices":[{"message":{"content":"yo"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":7}}`})
	resp := h.request(t.Context(), h.key, "/huginn/v1/messages", asked)
	body := read(t, resp)
	require.Equal(t, 200, resp.StatusCode, body)
	assert.Contains(t, body, `"model":"house"`)
	assert.Contains(t, body, `"stop_reason":"end_turn"`)
	assert.NotContains(t, body, "up-alpha")
	assert.EqualValues(t, 19, h.once(1)[0]["credits"])

	h.a.Script(fake.Answer{Events: []string{
		`{"model":"up-alpha","choices":[{"index":0,"delta":{"content":"yo"},"finish_reason":"stop"}]}`,
		`{"model":"up-alpha","choices":[],"usage":{"prompt_tokens":2,"completion_tokens":3}}`, "[DONE]"}})
	resp = h.request(t.Context(), h.key, "/huginn/v1/messages", `{"stream":true,`+asked[1:])
	body = read(t, resp)
	require.Equal(t, 200, resp.StatusCode, body)
	assert.Contains(t, body, `"model":"house"`)
	assert.Contains(t, body, "message_stop")
	assert.NotContains(t, body, "up-alpha")
	assert.EqualValues(t, 8, h.once(2)[1]["credits"])
}

// An error of the Messages door has that format's shape, the details included.
func TestCall_Messages_ErrorShape(t *testing.T) {
	h := newHarness(t, options{})
	resp := h.request(t.Context(), h.key, "/huginn/v1/messages", `{"model":"nothing","max_tokens":5,"messages":[]}`)
	body := read(t, resp)
	require.Equal(t, 404, resp.StatusCode, body)
	assert.Contains(t, body, `"type":"error"`)
	assert.Contains(t, body, `"code":"name_not_found"`)
}

func TestCall_EndToEnd_openai_responses(t *testing.T) {
	h := newHarness(t, options{})
	h.a.Script(fake.Answer{Body: `{"model":"up-alpha","output":[],"usage":{"input_tokens":5,"output_tokens":7}}`})
	resp := h.request(t.Context(), h.key, "/huginn/v1/responses", `{"model":"house","input":"hi"}`)
	body := read(t, resp)
	require.Equal(t, 200, resp.StatusCode, body)
	assert.NotContains(t, body, "up-alpha")
	assert.EqualValues(t, 19, h.once(1)[0]["credits"])
}

func TestCall_EndToEnd_embeddings(t *testing.T) {
	h := newHarness(t, options{})
	h.a.Script(fake.Answer{Body: `{"model":"up-alpha","data":[],"usage":{"prompt_tokens":4}}`})
	resp := h.request(t.Context(), h.key, "/huginn/v1/embeddings", `{"model":"house","input":"hi"}`)
	require.Equal(t, 200, resp.StatusCode, read(t, resp))
	assert.EqualValues(t, 4, h.once(1)[0]["credits"])
}

func TestCall_EndToEnd_native(t *testing.T) {
	h := newHarness(t, options{})
	resp := h.request(t.Context(), h.key, "/huginn/p/fake/completions", `{"model":"house","prompt":"hi"}`)
	require.Equal(t, 200, resp.StatusCode, read(t, resp))
	assert.Equal(t, "/completions", h.a.Asked()[0].Path)
	h.once(1)
	// A path whose cost the provider would bill later is not passed on.
	for _, p := range []string{"batches", "fine_tuning/jobs", "responses"} {
		resp = h.request(t.Context(), h.key, "/huginn/p/fake/"+p, `{"model":"house"}`)
		assert.Equal(t, 400, resp.StatusCode, read(t, resp))
	}
	resp = h.request(t.Context(), h.key, "/huginn/p/fake/completions", `{"model":"house","stream":true}`)
	assert.Equal(t, 400, resp.StatusCode, read(t, resp))
	assert.Len(t, h.a.Asked(), 1)
}

// natives are the native paths of the drivers beside openai, each with an answer that reports 5 tokens of
// input and 7 of output.
var natives = []struct{ driver, path, upstream, body, answer string }{
	{"anthropic", "v1/messages", "/v1/messages", `{"model":"house","max_tokens":20,"messages":[{"role":"user","content":"hi"}]}`,
		`{"type":"message","model":"up-alpha","content":[{"type":"text","text":"yo"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":7}}`},
	{"gemini", "generateContent", "/v1beta/models/up-alpha:generateContent", `{"model":"house","contents":[{"parts":[{"text":"hi"}]}],"generationConfig":{"maxOutputTokens":20}}`,
		`{"modelVersion":"up-alpha","candidates":[{"content":{"parts":[{"text":"yo"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":5,"candidatesTokenCount":7}}`},
	{"minimax", "chat/completions", "/chat/completions", `{"model":"house","max_tokens":20,"messages":[{"role":"user","content":"hi"}]}`,
		`{"model":"up-alpha","choices":[{"message":{"content":"yo"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":7}}`},
}

func TestCall_Native_HeldAndSettled(t *testing.T) {
	for _, n := range natives {
		t.Run(n.driver, func(t *testing.T) {
			h := newHarness(t, options{driver: n.driver, doors: []string{"native"}})
			answer := make(chan struct{})
			h.a.Script(fake.Answer{Wait: answer, Body: n.answer})
			done := make(chan *http.Response)
			go func() { done <- h.request(t.Context(), h.key, "/huginn/p/"+n.driver+"/"+n.path, n.body) }()
			for len(h.a.Asked()) == 0 && t.Context().Err() == nil {
				runtime.Gosched()
			}
			assert.Positive(t, h.counted().Held, "held before the provider answers")
			close(answer)
			resp := <-done
			body := read(t, resp)
			require.Equal(t, 200, resp.StatusCode, body)
			assert.NotContains(t, body, "up-alpha")
			assert.Equal(t, n.upstream, h.a.Asked()[0].Path)
			row := h.once(1)[0]
			assert.EqualValues(t, 19, row["credits"])
			assert.EqualValues(t, 0, row["estimated"])
			assert.Zero(t, h.counted().Held)
		})
	}
}

func TestCall_Native_Ceiling(t *testing.T) {
	for _, n := range natives {
		h := newHarness(t, options{driver: n.driver, doors: []string{"native"}, limit: 1})
		resp := h.request(t.Context(), h.key, "/huginn/p/"+n.driver+"/"+n.path, n.body)
		body := read(t, resp)
		assert.Equal(t, 429, resp.StatusCode, body)
		assert.Contains(t, body, "ceiling_reached")
		assert.Empty(t, h.a.Asked(), n.driver)
	}
}

func TestCall_Native_OtherPathsRefused(t *testing.T) {
	for _, n := range natives {
		h := newHarness(t, options{driver: n.driver, doors: []string{"native"}})
		for _, p := range []string{"v1/messages", "v1/messages/batches", "generateContent", "streamGenerateContent",
			"chat/completions", "completions", "moderations", "v1/files"} {
			if p == n.path {
				continue
			}
			resp := h.request(t.Context(), h.key, "/huginn/p/"+n.driver+"/"+p, n.body)
			assert.Equal(t, 400, resp.StatusCode, "%s %s %s", n.driver, p, read(t, resp))
		}
		resp := h.request(t.Context(), h.key, "/huginn/p/"+n.driver+"/"+n.path, `{"stream":true,`+n.body[1:])
		assert.Equal(t, 400, resp.StatusCode, read(t, resp))
		assert.Empty(t, h.a.Asked(), n.driver)
	}
}

// Neither the provider's key nor its address comes back, whatever the provider says.
func TestCall_Native_NothingOfTheProvider(t *testing.T) {
	for _, n := range natives {
		for status, want := range map[int]int{400: 400, 401: 502, 500: 502} {
			h := newHarness(t, options{driver: n.driver, doors: []string{"native"}})
			said := fake.Answer{Status: status, Body: `{"error":{"message":"key secret-alpha at ` + h.a.URL + `/x"}}`}
			h.a.Script(said, said, said, said)
			resp := h.request(t.Context(), h.key, "/huginn/p/"+n.driver+"/"+n.path, n.body)
			body := read(t, resp)
			assert.Equal(t, want, resp.StatusCode, body)
			assert.NotContains(t, body, "secret-alpha", n.driver)
			assert.NotContains(t, body, strings.TrimPrefix(h.a.URL, "http://"), n.driver)
			h.once(1)
		}
	}
}

func TestCall_Stream_FlushesEachEvent(t *testing.T) {
	h := newHarness(t, options{})
	h.a.Script(fake.Answer{Events: events("one", "two"), Stall: true})
	ctx, leave := context.WithCancel(t.Context())
	defer leave()
	resp := h.request(ctx, h.key, path, streamed)
	defer func() { _ = resp.Body.Close() }()
	// The provider's stream is still open: both events arrive all the same.
	lines := bufio.NewReader(resp.Body)
	for _, want := range []string{"one", "two"} {
		for {
			line, err := lines.ReadString('\n')
			require.NoError(t, err)
			if strings.Contains(line, want) {
				assert.Contains(t, line, `"model":"house"`)
				break
			}
		}
	}
	assert.Positive(t, h.counted().Held)
	leave()
	h.once(1)
}

func TestCall_CallerGone_SettlesWhatWasProduced(t *testing.T) {
	h := newHarness(t, options{})
	h.a.Script(fake.Answer{Events: events("abcdefghijkl"), Stall: true})
	ctx, leave := context.WithCancel(t.Context())
	resp := h.request(ctx, h.key, path, streamed)
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	require.NoError(t, err)
	require.Contains(t, line, "abcdef")
	leave()
	_ = resp.Body.Close()
	row := h.once(1)[0]
	assert.EqualValues(t, 4, row["output_token"])
	assert.EqualValues(t, 1, row["estimated"])
	assert.Equal(t, "caller_gone", row["error_code"])
	assert.Positive(t, row["input_token"])
}

func TestCall_CacheStopped_503(t *testing.T) {
	h := newHarness(t, options{})
	through := newProxy(t)
	stopped, err := meterkeys.New(prefixed{through.client, h.cache.p}, clock.System{})
	require.NoError(t, err)
	h.g.Meter = stopped
	through.stop()
	resp, body := h.call(chat)
	assert.Equal(t, 503, resp.StatusCode)
	assert.Contains(t, body, `"code":"meter_unavailable"`)
	assert.Empty(t, h.a.Asked())
	assert.Empty(t, h.records())
}

func TestCall_NoHoldNoCall(t *testing.T) {
	t.Run("counters not ready", func(t *testing.T) {
		h := newHarness(t, options{})
		require.NoError(t, h.cache.Del(t.Context(), h.cache.p+h.meter.ReadyKey()))
		resp, body := h.call(chat)
		assert.Equal(t, 503, resp.StatusCode)
		assert.Contains(t, body, "meter_unavailable")
		assert.Empty(t, h.a.Asked())
	})
	t.Run("price missing", func(t *testing.T) {
		h := newHarness(t, options{noPrice: true})
		resp, body := h.call(chat)
		assert.Equal(t, 503, resp.StatusCode)
		assert.Contains(t, body, "price_missing")
		assert.Empty(t, h.a.Asked())
	})
	t.Run("ceiling", func(t *testing.T) {
		h := newHarness(t, options{limit: 10})
		resp, body := h.call(chat)
		assert.Equal(t, 429, resp.StatusCode)
		assert.Contains(t, body, "ceiling_reached")
		assert.Contains(t, body, `"subject_kind":"installation"`)
		assert.Contains(t, body, "resets_at")
		assert.Empty(t, h.a.Asked())
	})
	t.Run("budget of one provider", func(t *testing.T) {
		h := newHarness(t, options{budgetA: 1})
		resp, body := h.call(chat)
		require.Equal(t, 200, resp.StatusCode, body)
		assert.Empty(t, h.a.Asked())
		assert.Len(t, h.b.Asked(), 1)
		h.once(1)
	})
}

func TestCall_RetryThenNextCandidate(t *testing.T) {
	h := newHarness(t, options{retries: 2})
	h.a.Script(fake.Answer{Status: 500}, fake.Answer{Status: 429}, fake.Answer{Status: 500})
	resp, body := h.call(chat)
	require.Equal(t, 200, resp.StatusCode, body)
	assert.Len(t, h.a.Asked(), 3)
	assert.Len(t, h.b.Asked(), 1)
	require.Len(t, h.waits, 2)
	assert.True(t, h.waits[0] >= 200*time.Millisecond && h.waits[0] <= 240*time.Millisecond)
	assert.True(t, h.waits[1] >= 400*time.Millisecond && h.waits[1] <= 480*time.Millisecond)
	assert.Equal(t, "beta", resp.Header.Get("Odin-Served-Provider"))
	row := h.once(1)[0]
	assert.EqualValues(t, 4, row["tries"])
	assert.Equal(t, "prv_b", row["provider"])
}

func TestCall_NoRetryAfterFirstByte(t *testing.T) {
	h := newHarness(t, options{retries: 2})
	h.a.Script(fake.Answer{Events: events("part"), Cut: true})
	resp, body := h.call(streamed)
	assert.Equal(t, 200, resp.StatusCode)
	assert.Contains(t, body, "part")
	assert.Contains(t, body, `"code":"upstream_error"`)
	assert.Len(t, h.a.Asked(), 1)
	assert.Empty(t, h.b.Asked())
	assert.EqualValues(t, 1, h.once(1)[0]["estimated"])
}

func TestCall_ProviderRefusal_ReturnedAsIs(t *testing.T) {
	h := newHarness(t, options{retries: 2})
	h.a.Script(fake.Answer{Status: 400, Body: `{"error":{"message":"bad temperature secret-alpha"}}`})
	resp, body := h.call(chat)
	assert.Equal(t, 400, resp.StatusCode)
	assert.Equal(t, `{"error":{"message":"bad temperature [removed]"}}`, body)
	assert.Len(t, h.a.Asked(), 1)
	assert.Empty(t, h.b.Asked())
	assert.EqualValues(t, 0, h.once(1)[0]["credits"])
}

func TestCall_AllFailed_502_504(t *testing.T) {
	h := newHarness(t, options{})
	h.a.Script(fake.Answer{Status: 401, Body: `{"error":"secret-alpha"}`})
	h.b.Script(fake.Answer{Status: 307})
	resp, body := h.call(chat)
	assert.Equal(t, 502, resp.StatusCode)
	assert.Contains(t, body, `"code":"upstream_error"`)
	assert.Contains(t, body, `"tries"`)
	assert.NotContains(t, body, "secret-")
	assert.Equal(t, []string{"after", "1", "2", "1"}, told(resp))
	assert.Equal(t, "after", h.once(1)[0]["retry"])

	h.whole.Store(true)
	never := make(chan struct{})
	h.a.Script(fake.Answer{Wait: never})
	h.b.Script(fake.Answer{Wait: never})
	resp, body = h.call(chat)
	assert.Equal(t, 504, resp.StatusCode)
	assert.Contains(t, body, `"code":"upstream_timeout"`)
	h.once(2)
}

// told is what an answer says of sending the call again.
func told(resp *http.Response) []string {
	h := resp.Header
	return []string{h.Get("Odin-Retry"), h.Get("Retry-After"), h.Get("Odin-Tried"), h.Get("Odin-Tried-Others")}
}

func TestCall_TopUp_RefusedEndsStream(t *testing.T) {
	// The estimate is the input and 10 output tokens; the ceiling leaves no room for a second step.
	h := newHarness(t, options{limit: 60})
	long := strings.Repeat("x", 60)
	h.a.Script(fake.Answer{Events: events(long, "never"), Stall: true})
	resp, body := h.call(`{"model":"house","stream":true,"max_tokens":10,"messages":[{"role":"user","content":"hi"}]}`)
	assert.Equal(t, 200, resp.StatusCode)
	assert.Contains(t, body, `"code":"ceiling_reached"`)
	assert.Contains(t, body, `"tried":1`)
	assert.NotContains(t, body, "never")
	row := h.once(1)[0]
	assert.EqualValues(t, 20, row["output_token"]) // what was produced is paid for, past the ceiling
}

func TestCall_HoldLost_Ends(t *testing.T) {
	h := newHarness(t, options{})
	h.a.Script(fake.Answer{Events: events("part"), Stall: true})
	resp := h.request(t.Context(), h.key, path, streamed)
	lines := bufio.NewReader(resp.Body)
	_, err := lines.ReadString('\n')
	require.NoError(t, err)
	held, err := h.cache.SMembers(t.Context(), h.cache.p+"huginn:{m}:gw:"+h.g.ID)
	require.NoError(t, err)
	require.Len(t, held, 1)
	_, err = h.meter.ReleaseLost(t.Context(), held[0])
	require.NoError(t, err)
	h.renewal <- time.Time{}
	rest, err := io.ReadAll(lines)
	require.NoError(t, err)
	assert.Contains(t, string(rest), "meter_unavailable")
	h.once(1)
}

func TestCall_SettlesExactlyOnce(t *testing.T) {
	t.Run("success, refusal and error are covered by their tests; a panic", func(t *testing.T) {
		h := newHarness(t, options{driver: "boom"})
		resp, _ := h.call(chat)
		assert.Equal(t, 500, resp.StatusCode)
		assert.Equal(t, "internal_error", h.once(1)[0]["error_code"])
	})
	t.Run("the service stops", func(t *testing.T) {
		h := newHarness(t, options{})
		h.a.Script(fake.Answer{Events: events("part"), Stall: true})
		resp := h.request(t.Context(), h.key, path, streamed)
		lines := bufio.NewReader(resp.Body)
		_, err := lines.ReadString('\n')
		require.NoError(t, err)
		now, cancel := context.WithCancel(t.Context())
		cancel()
		h.g.Stop(now, time.Minute)
		rest, err := io.ReadAll(lines)
		require.NoError(t, err)
		assert.Contains(t, string(rest), "model_unavailable")
		h.once(1)
		resp, _ = h.call(chat)
		assert.Equal(t, 503, resp.StatusCode)
	})
	t.Run("the caller leaves before an answer", func(t *testing.T) {
		h := newHarness(t, options{})
		never := make(chan struct{})
		h.a.Script(fake.Answer{Wait: never})
		ctx, leave := context.WithCancel(t.Context())
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.srv.URL+path, strings.NewReader(chat))
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer "+h.key)
		done := make(chan struct{})
		// The provider's side shows when the request has arrived there.
		var arrived sync.WaitGroup
		arrived.Go(func() {
			for len(h.a.Asked()) == 0 && ctx.Err() == nil {
				time.Sleep(0)
			}
			leave()
		})
		go func() {
			defer close(done)
			if resp, err := http.DefaultClient.Do(req); err == nil {
				_ = resp.Body.Close()
			}
		}()
		<-done
		arrived.Wait()
		h.srv.Close() // waits for the handler
		row := h.once(1)[0]
		assert.Positive(t, row["credits"])
		assert.Empty(t, h.b.Asked())
	})
}

func TestQueueDown_BuffersThenRefuses(t *testing.T) {
	h := newHarness(t, options{})
	h.g.limit = 2
	h.queue.SetDown(true)
	for range 2 {
		resp, body := h.call(chat)
		require.Equal(t, 200, resp.StatusCode, body)
	}
	resp, body := h.call(chat)
	assert.Equal(t, 503, resp.StatusCode)
	assert.Contains(t, body, "queue_unavailable")
	assert.Len(t, h.a.Asked(), 2)
	assert.Equal(t, 2, h.g.Waiting())
	h.g.flush()
	assert.Equal(t, 2, h.g.Waiting())
	h.queue.SetDown(false)
	h.g.flush()
	assert.Zero(t, h.g.Waiting())
	h.once(2)
}

func TestSettlementFailed_IsTriedAgain(t *testing.T) {
	h := newHarness(t, options{})
	h.a.Script(fake.Answer{Events: events("part"), Stall: true})
	broken := &switching{Client: h.cache}
	var err error
	h.g.Meter, err = meterkeys.New(broken, clock.System{})
	require.NoError(t, err)
	ctx, leave := context.WithCancel(t.Context())
	resp := h.request(ctx, h.key, path, streamed)
	_, err = bufio.NewReader(resp.Body).ReadString('\n')
	require.NoError(t, err)
	broken.down.Store(true)
	leave()
	h.g.calls.Wait()
	assert.Equal(t, 1, h.g.Waiting())
	assert.Positive(t, h.counted().Held)
	broken.down.Store(false)
	h.g.flush()
	assert.Zero(t, h.g.Waiting())
	h.once(1)
}

// switching fails every script while down is set.
type switching struct {
	cache.Client
	down atomic.Bool
}

func (s *switching) Run(ctx context.Context, script *cache.Script, keys []string, args ...any) (any, error) {
	if s.down.Load() {
		return nil, errors.New("down")
	}
	return s.Client.Run(ctx, script, keys, args...)
}

func TestName_NotVisible_404SameAsMissing(t *testing.T) {
	h := newHarness(t, options{visibleTo: `["` + zero + `"]`})
	user := h.issuer.Token(t, map[string]any{"role": "reader"})
	h.key = user
	hidden, hiddenBody := h.call(chat)
	missing, missingBody := h.call(strings.Replace(chat, "house", "nothing", 1))
	assert.Equal(t, 404, hidden.StatusCode)
	assert.Equal(t, 404, missing.StatusCode)
	assert.Equal(t, missingBody, hiddenBody)
	for _, name := range []string{"Odin-Call-Id", "Odin-Request-Id", "Date"} {
		hidden.Header.Del(name)
		missing.Header.Del(name)
	}
	assert.Equal(t, missing.Header, hidden.Header)

	list := func(key string) string {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, h.srv.URL+"/huginn/v1/models", nil)
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		return read(t, resp)
	}
	assert.NotContains(t, list(user), "house")
	assert.Contains(t, list(h.issuer.Token(t, map[string]any{"role": "reader", "groups": []string{zero}})), "house")
}

func TestThreeCallers(t *testing.T) {
	h := newHarness(t, options{})
	user := h.user(t, nil)
	for _, c := range []struct {
		kind   string
		header []string
	}{
		{"user", []string{"Authorization", "Bearer " + h.issuer.Token(t, map[string]any{"sub": user, "role": "reader"})}},
		{"user_key", []string{"X-Api-Key", h.apiKey(t, map[string]any{"user": user}, "huginn.call")}},
		{"user_key", []string{"Authorization", "Bearer " + h.apiKey(t, nil, "huginn.call", "act_for_user"), "Odin-User", user}},
		{"key", []string{"Authorization", "Bearer " + h.key}},
	} {
		resp := h.request(t.Context(), "", path, chat, c.header...)
		require.Equal(t, 200, resp.StatusCode, read(t, resp))
		h.g.calls.Wait()
		rows := h.records()
		assert.Equal(t, c.kind, rows[len(rows)-1]["caller"])
	}
	for _, c := range []struct {
		status int
		header []string
	}{
		{401, nil},
		{403, []string{"Authorization", "Bearer " + h.apiKey(t, nil, "huginn.usage.read")}},
		{403, []string{"Authorization", "Bearer " + h.apiKey(t, map[string]any{"user": user}, "huginn.usage.read")}},
		{403, []string{"Authorization", "Bearer " + h.key, "Odin-User", user}},
		{403, []string{"Authorization", "Bearer " + h.key, "Odin-Provider", "beta"}},
	} {
		resp := h.request(t.Context(), "", path, chat, c.header...)
		assert.Equal(t, c.status, resp.StatusCode, read(t, resp))
	}
	assert.Len(t, h.a.Asked(), 4)
	assert.Empty(t, h.b.Asked())
	over := h.apiKey(t, nil, "huginn.call", "huginn.route.override")
	resp := h.request(t.Context(), over, path, chat, "Odin-Provider", "beta")
	require.Equal(t, 200, resp.StatusCode, read(t, resp))
	assert.Len(t, h.b.Asked(), 1)
}

func TestCall_NothingOfTheCallerReachesTheProvider(t *testing.T) {
	h := newHarness(t, options{})
	resp, body := h.call(chat, "Cookie", "c=1", "Odin-Trace-Id", "t1", "Odin-Parent-Id", "p1", "traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"tracestate", "a=b", "baggage", "a=b", "X-Forwarded-Secret", "s")
	require.Equal(t, 200, resp.StatusCode, body)
	got := h.a.Asked()[0].Header
	assert.Equal(t, "Bearer secret-alpha", got.Get("Authorization"))
	for _, name := range []string{"Cookie", "Odin-Trace-Id", "Odin-Parent-Id", "Traceparent", "Tracestate", "Baggage", "X-Forwarded-Secret", "X-Api-Key"} {
		assert.Empty(t, got.Get(name), name)
	}
	for _, v := range resp.Header {
		assert.NotContains(t, strings.Join(v, " "), "secret-")
	}
}

// Without the seam of the tests, loopback is never dialed, whatever the setting says.
func TestCall_PrivateAddressRefused(t *testing.T) {
	h := newHarness(t, options{})
	real := New(h.g.Config)
	for _, allow := range []bool{false, true} {
		h.g.dial = real.dial
		h.g.AllowPrivate = func() bool { return allow }
		resp, body := h.call(chat)
		assert.Equal(t, 502, resp.StatusCode, body)
		assert.NotContains(t, body, "127.0.0.1")
	}
	assert.Empty(t, h.a.Asked())
	assert.Empty(t, h.b.Asked())
}

func TestHeaders_Answer(t *testing.T) {
	h := newHarness(t, options{})
	resp, _ := h.call(chat)
	assert.True(t, strings.HasPrefix(resp.Header.Get("Odin-Call-Id"), "cal_"))
	assert.NotEmpty(t, resp.Header.Get("Odin-Request-Id"))
	assert.Equal(t, "the-model", resp.Header.Get("Odin-Served-Model"))
	assert.Equal(t, "alpha", resp.Header.Get("Odin-Served-Provider"))
	assert.Equal(t, "off", resp.Header.Get("Odin-Cache"))
	assert.Equal(t, "application/json", resp.Header.Get("Content-Type"))
	assert.Equal(t, []string{"", "", "1", ""}, told(resp))
}

func TestBodyTooLarge(t *testing.T) {
	h := newHarness(t, options{})
	big := `{"model":"house","messages":[{"role":"user","content":"` + strings.Repeat("a", 1<<20) + `"}]}`
	resp, body := h.call(big)
	assert.Equal(t, 413, resp.StatusCode)
	assert.Contains(t, body, "body_too_large")
	// The same without a length said in advance.
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, h.srv.URL+path, io.MultiReader(strings.NewReader(big)))
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+h.key)
	resp, err = http.DefaultClient.Do(req)
	require.NoError(t, err)
	assert.Equal(t, 413, resp.StatusCode, read(t, resp))
	assert.Empty(t, h.a.Asked())
}

// input is what the gateway estimates for the input of chat; it costs 1 a token.
func input(t *testing.T) int64 {
	e, err := fake.NewDriver().Estimate(driver.Request{Door: driver.DoorOpenAIChat, Body: []byte(chat)})
	require.NoError(t, err)
	return e.InputTokens
}

// abort makes a provider that receives the request and breaks the connection without an answer.
func abort(s *fake.Server, hits *atomic.Int64) {
	s.Config.Handler = http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		hits.Add(1)
		panic(http.ErrAbortHandler)
	})
}

func TestCall_UsageWithoutPrice_CostsWhatIsHeld(t *testing.T) {
	h := newHarness(t, options{noPrice: true})
	h.a.Script(fake.Answer{Body: `{"model":"up-alpha","data":[],"usage":{"prompt_tokens":4,"completion_tokens":5}}`})
	resp := h.request(t.Context(), h.key, "/huginn/v1/embeddings", `{"model":"house","input":"a longer text to embed"}`)
	require.Equal(t, 200, resp.StatusCode, read(t, resp))
	row := h.once(1)[0]
	assert.Less(t, row["credits"], float64(1000))
	assert.GreaterOrEqual(t, row["credits"], float64(4))
	assert.EqualValues(t, 1, row["estimated"])
}

func TestCall_UnansweredTries_AreCounted(t *testing.T) {
	t.Run("added to a later success", func(t *testing.T) {
		h := newHarness(t, options{retries: 1})
		var hits atomic.Int64
		abort(h.a, &hits)
		resp, body := h.call(chat)
		require.Equal(t, 200, resp.StatusCode, body)
		require.EqualValues(t, 2, hits.Load())
		row := h.once(1)[0]
		assert.EqualValues(t, 2*input(t)+3, row["credits"])
		assert.EqualValues(t, 2*input(t)+1, row["input_token"])
		assert.EqualValues(t, 1, row["estimated"])
	})
	t.Run("counted when all fail", func(t *testing.T) {
		h := newHarness(t, options{})
		var hits atomic.Int64
		abort(h.a, &hits)
		abort(h.b, &hits)
		resp, body := h.call(chat)
		require.Equal(t, 502, resp.StatusCode, body)
		assert.EqualValues(t, 2*input(t), h.once(1)[0]["credits"])
	})
	t.Run("a hold that cannot be raised ends the call", func(t *testing.T) {
		// Room for the first estimate (the input and 100 output tokens) and no more.
		h := newHarness(t, options{retries: 1, limit: input(t) + 200})
		var hits atomic.Int64
		abort(h.a, &hits)
		resp, body := h.call(chat)
		assert.Equal(t, 429, resp.StatusCode, body)
		assert.EqualValues(t, 1, hits.Load())
		assert.Empty(t, h.b.Asked())
		assert.EqualValues(t, input(t), h.once(1)[0]["credits"])
	})
}

func TestCall_FirstByteLimit_IsForStreamsOnly(t *testing.T) {
	h := newHarness(t, options{})
	h.expired.Store(true)
	release := make(chan struct{})
	h.a.Script(fake.Answer{Wait: release})
	h.b.Script(fake.Answer{Wait: release})
	done := make(chan struct{})
	go func() {
		defer close(release)
		for len(h.a.Asked()) == 0 {
			select {
			case <-done:
				return
			default:
				runtime.Gosched()
			}
		}
	}()
	resp, body := h.call(chat)
	close(done)
	assert.Equal(t, 200, resp.StatusCode, body)

	h.a.Script(fake.Answer{Wait: make(chan struct{})})
	h.b.Script(fake.Answer{Wait: make(chan struct{})})
	resp, body = h.call(streamed)
	assert.Equal(t, 504, resp.StatusCode, body)
}

func TestCall_BodiesInFlight_AreBounded(t *testing.T) {
	h := newHarness(t, options{})
	h.g.maxBytes = int64(len(streamed)) + 10
	h.a.Script(fake.Answer{Events: events("part"), Stall: true})
	ctx, leave := context.WithCancel(t.Context())
	first := h.request(ctx, h.key, path, streamed)
	_, err := bufio.NewReader(first.Body).ReadString('\n')
	require.NoError(t, err)
	resp, body := h.call(chat)
	assert.Equal(t, 429, resp.StatusCode, body)
	assert.Contains(t, body, "rate_limited")
	assert.Equal(t, "1", resp.Header.Get("Retry-After"))
	assert.Len(t, h.a.Asked(), 1)
	leave()
	h.g.calls.Wait()
	// Given back after a call that ran, and after one that was refused.
	resp, body = h.call(`{"model":"nothing"}`)
	assert.Equal(t, 404, resp.StatusCode, body)
	resp, body = h.call(chat)
	assert.Equal(t, 200, resp.StatusCode, body)
	h.g.calls.Wait()
	assert.Zero(t, h.g.bytes)

	// A body sent without its length takes what arrives, and no more.
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, h.srv.URL+path, io.MultiReader(strings.NewReader(chat)))
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+h.key)
	resp, err = http.DefaultClient.Do(req)
	require.NoError(t, err)
	assert.Equal(t, 200, resp.StatusCode, read(t, resp))
}

func TestStop_LetsRunningCallsEnd(t *testing.T) {
	h := newHarness(t, options{})
	release := make(chan struct{})
	h.a.Script(fake.Answer{Wait: release})
	status := make(chan int)
	go func() {
		resp, _ := h.call(chat)
		status <- resp.StatusCode
	}()
	for len(h.a.Asked()) == 0 {
		runtime.Gosched()
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		h.g.Stop(t.Context(), time.Minute)
	}()
	for closed := false; !closed; runtime.Gosched() {
		h.g.mu.Lock()
		closed = h.g.closed
		h.g.mu.Unlock()
	}
	resp, body := h.call(chat)
	assert.Equal(t, 503, resp.StatusCode, body)
	close(release)
	assert.Equal(t, 200, <-status)
	<-stopped
	assert.Equal(t, "ok", h.once(1)[0]["status"])
}
