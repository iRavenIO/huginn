//go:build integration

package gateway

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/ids"

	"github.com/iRavenIO/huginn/internal/alerts"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver/fake"
	"github.com/iRavenIO/huginn/internal/meterkeys"
)

// manual is a clock that a test moves.
type manual struct {
	mu sync.Mutex
	at time.Time
}

func (m *manual) Now() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.at
}

func (m *manual) add(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.at = m.at.Add(d)
}

// atSecond is a clock at this second of a minute near now.
func atSecond(s int) *manual {
	return &manual{at: time.Now().Truncate(time.Minute).Add(time.Duration(s) * time.Second)}
}

func limited(rows ...domain.Limit) func(*domain.Rows) {
	return func(r *domain.Rows) {
		for i := range rows {
			rows[i].ID = ids.New("lim")
		}
		r.Limits = rows
	}
}

func answer(output int) fake.Answer {
	return fake.Answer{Body: `{"model":"up","choices":[{"message":{"content":"yo"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":` +
		strconv.Itoa(output) + `}}`}
}

// refusedAs requires the answer of a limit, with its Retry-After.
func refusedAs(t *testing.T, resp *http.Response, body string, status int, code string, details map[string]any, after string) {
	t.Helper()
	require.Equal(t, status, resp.StatusCode, body)
	var e struct {
		Error struct {
			Code    string         `json:"code"`
			Details map[string]any `json:"details"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal([]byte(body), &e))
	assert.Equal(t, code, e.Error.Code, body)
	for k, v := range details {
		assert.Equal(t, v, e.Error.Details[k], body)
	}
	assert.Equal(t, after, resp.Header.Get("Retry-After"), body)
}

func TestRate_Rpm(t *testing.T) {
	two := int64(2)
	h := newHarness(t, options{clock: atSecond(40), edit: limited(domain.Limit{SubjectKind: "key_default", RPM: &two})})
	for range 2 {
		h.a.Script(answer(1))
		assert.Equal(t, 200, h.status(t))
	}
	resp, body := h.call(chat)
	refusedAs(t, resp, body, 429, "rate_limited", map[string]any{"subject_kind": "key", "limit": "rpm"}, "20")
	assert.Len(t, h.a.Asked(), 2)
	h.once(2)
}

// The estimate is counted when a call is let in, and its output when it ends.
func TestRate_Tpm(t *testing.T) {
	tpm := int64(100)
	h := newHarness(t, options{clock: atSecond(10), edit: limited(domain.Limit{SubjectKind: "installation", TPM: &tpm})})
	h.a.Script(answer(100))
	assert.Equal(t, 200, h.status(t))
	resp, body := h.call(chat)
	refusedAs(t, resp, body, 429, "rate_limited", map[string]any{"subject_kind": "installation", "limit": "tpm"}, "50")
	h.once(1)
}

// held starts a call that the provider does not answer until release.
func (h *harness) held(t *testing.T) (release func()) {
	t.Helper()
	wait, done := make(chan struct{}), make(chan int, 1)
	a := answer(1)
	a.Wait = wait
	asked := len(h.a.Asked())
	h.a.Script(a)
	go func() {
		resp := h.request(context.Background(), h.key, path, chat)
		_ = resp.Body.Close()
		done <- resp.StatusCode
	}()
	require.Eventually(t, func() bool { return len(h.a.Asked()) == asked+1 }, time.Minute, time.Millisecond)
	// A test that fails halfway must not leave the provider waiting, or its server could never close.
	free := sync.OnceFunc(func() { close(wait) })
	t.Cleanup(free)
	return func() {
		free()
		assert.Equal(t, 200, <-done)
	}
}

func TestRate_Concurrent(t *testing.T) {
	one := int64(1)
	h := newHarness(t, options{edit: limited(domain.Limit{SubjectKind: "key_default", Concurrent: &one})})
	release := h.held(t)
	resp, body := h.call(chat)
	refusedAs(t, resp, body, 429, "rate_limited", map[string]any{"subject_kind": "key", "limit": "concurrent"}, "1")
	release()
	// A call that fails gives its place back too.
	h.a.Script(fake.Answer{Status: 400, Body: `{"error":{"message":"no"}}`})
	assert.Equal(t, 400, h.status(t))
	resp, body = h.call(`{"model":"none","messages":[]}`)
	require.Equal(t, 404, resp.StatusCode, body)
	h.a.Script(answer(1))
	assert.Equal(t, 200, h.status(t))
}

// A call that runs longer than the lease is renewed by its gateway and goes on counting.
func TestRate_ConcurrentRenewedWhileRunning(t *testing.T) {
	one, clk := int64(1), atSecond(0)
	h := newHarness(t, options{clock: clk, edit: limited(domain.Limit{SubjectKind: "key_default", Concurrent: &one})})
	release := h.held(t)
	for range 3 {
		clk.add(meterkeys.OpenLease - time.Second)
		h.g.renewTickets(t.Context())
	}
	resp, body := h.call(chat)
	refusedAs(t, resp, body, 429, "rate_limited", map[string]any{"limit": "concurrent"}, "1")
	release()
}

func TestRate_RetryAfter(t *testing.T) {
	one, clk := int64(1), atSecond(59)
	h := newHarness(t, options{clock: clk, edit: limited(domain.Limit{SubjectKind: "key_default", RPM: &one})})
	h.a.Script(answer(1))
	assert.Equal(t, 200, h.status(t))
	resp, body := h.call(chat)
	refusedAs(t, resp, body, 429, "rate_limited", map[string]any{"limit": "rpm"}, "1")
	clk.add(time.Second)
	h.a.Script(answer(1))
	assert.Equal(t, 200, h.status(t), "a new minute")
	resp, body = h.call(chat)
	refusedAs(t, resp, body, 429, "rate_limited", nil, "60")
}

// providers sets the limits of the two providers, and a minute that stands still.
func providers(t *testing.T, o options, rpmA, tpmA, rpmB *int64) *harness {
	t.Helper()
	o.edit = func(r *domain.Rows) {
		r.Providers[0].RPM, r.Providers[0].TPM, r.Providers[1].RPM = rpmA, tpmA, rpmB
	}
	h := newHarness(t, o)
	at := atSecond(45).Now()
	h.meter.ProviderTime = func() time.Time { return at }
	return h
}

func TestProviderRate_NoRoomIsNoCandidate(t *testing.T) {
	one := int64(1)
	h := providers(t, options{}, &one, nil, &one)
	h.a.Script(answer(1))
	assert.Equal(t, 200, h.status(t))
	h.b.Script(answer(1))
	assert.Equal(t, 200, h.status(t))
	resp, body := h.call(chat)
	refusedAs(t, resp, body, 503, "model_unavailable", nil, "15")
	assert.Len(t, h.a.Asked(), 1)
	assert.Len(t, h.b.Asked(), 1)
	h.once(2)
}

func TestProviderRate_EachTryIsARequest(t *testing.T) {
	two := int64(2)
	h := providers(t, options{retries: 3}, &two, nil, nil)
	h.a.Script(down, down, down, down)
	h.b.Script(answer(1))
	assert.Equal(t, 200, h.status(t))
	assert.Len(t, h.a.Asked(), 2)
	assert.Len(t, h.b.Asked(), 1)
}

// With no other candidate, what the tries told is the answer; before any try it is that of no room.
func TestProviderRate_TriesUsedUp(t *testing.T) {
	one := int64(1)
	h := providers(t, options{retries: 3}, &one, nil, &one)
	h.a.Script(down)
	h.b.Script(down)
	resp, body := h.call(chat)
	require.Equal(t, 502, resp.StatusCode, body)
	assert.Len(t, h.a.Asked(), 1)
	assert.Len(t, h.b.Asked(), 1)
}

func TestProviderRate_TokensOfTheRealUse(t *testing.T) {
	tpm := int64(100)
	h := providers(t, options{}, nil, &tpm, nil)
	h.a.Script(answer(100))
	assert.Equal(t, 200, h.status(t))
	h.b.Script(answer(1))
	assert.Equal(t, 200, h.status(t))
	assert.Len(t, h.a.Asked(), 1)
	assert.Len(t, h.b.Asked(), 1)
}

// sent are the alerts of this kind with the data of each.
func (h *harness) sent(what string) (keys []string, data []map[string]any) {
	for _, m := range h.queue.Sent("odin.huginn.alert." + what) {
		var d struct {
			Key  string
			Data map[string]any
		}
		require.NoError(h.t, json.Unmarshal(m.Data, &d))
		keys, data = append(keys, d.Key), append(data, d.Data)
	}
	return keys, data
}

// second is another copy of the gateway over the same cache and queue.
func (h *harness) second(t *testing.T) *harness {
	t.Helper()
	config := h.g.Config
	config.ID = ids.New("gwi")
	other := &harness{t: h.t, issuer: h.issuer, queue: h.queue, cache: h.cache, meter: h.meter, a: h.a, b: h.b, key: h.key}
	other.g = New(config)
	other.g.dial = func(bool, bool) dialFunc { return (&net.Dialer{}).DialContext }
	other.srv = httptest.NewServer(serve(t, other.g, h.issuer, h.web))
	t.Cleanup(other.srv.Close)
	return other
}

const little = `{"model":"house","max_tokens":1,"messages":[{"role":"user","content":"hello"}]}`

// spend makes a call that costs 1 + 2*output credits.
func (h *harness) spend(t *testing.T, output int) {
	t.Helper()
	h.a.Script(answer(output))
	resp, body := h.call(little)
	require.Equal(t, 200, resp.StatusCode, body)
}

func TestWarn_OncePerWindow(t *testing.T) {
	h := newHarness(t, options{limit: 10000})
	h.spend(t, 100)
	keys, _ := h.sent("raised")
	assert.Empty(t, keys)
	h.spend(t, 4000)
	h.spend(t, 1)
	h.second(t).spend(t, 1)
	keys, data := h.sent("raised")
	require.Equal(t, []string{"huginn.ceiling.warn"}, keys)
	assert.Equal(t, map[string]any{"subject_kind": "installation", "window": "month", "amount_credits": 8202.0,
		"limit_credits": 10000.0}, data[0])
}

func TestReached_OncePerWindow(t *testing.T) {
	h := newHarness(t, options{ceilings: []domain.Ceiling{{ID: "cel_k", SubjectKind: "key_default", Window: "day",
		Limit: 100, Enabled: true}}})
	h.spend(t, 60)
	resp, body := h.call(little)
	require.Equal(t, 429, resp.StatusCode, body)
	keys, data := h.sent("raised")
	require.Len(t, keys, 1)
	key, _ := data[0]["subject_id"].(string)
	require.NotEmpty(t, key)
	assert.Equal(t, "huginn.ceiling.reached."+key, keys[0])
	assert.Equal(t, map[string]any{"subject_kind": "key", "subject_id": key, "window": "day", "amount_credits": 121.0,
		"limit_credits": 100.0}, data[0])
}

func TestReached_ProviderBudget(t *testing.T) {
	h := newHarness(t, options{budgetA: 100})
	h.spend(t, 60)
	keys, _ := h.sent("raised")
	assert.Equal(t, []string{"huginn.ceiling.reached.prv_a"}, keys)
}

// A route without a price is told with the id of its model, and cleared when it has one or is gone.
func TestAlerts_PriceMissing(t *testing.T) {
	h := newHarness(t, options{edit: func(r *domain.Rows) {
		r.Prices = slices.DeleteFunc(r.Prices, func(p domain.Price) bool { return p.ProviderID == "prv_b" })
	}})
	for range 2 {
		h.a.Script(answer(1))
		assert.Equal(t, 200, h.status(t))
	}
	keys, data := h.sent("raised")
	require.Equal(t, []string{"huginn.price.missing.mdl_a"}, keys)
	assert.Equal(t, map[string]any{"model": "mdl_a"}, data[0])

	index := h.g.Catalogue()
	h.g.reconcile(t.Context(), index)
	cleared, _ := h.sent("cleared")
	assert.Empty(t, cleared, "the price is still missing")

	next := *index
	next.Catalogue.Models = slices.Clone(index.Catalogue.Models)
	routes := slices.Clone(next.Catalogue.Models[0].Routes)
	routes[1].Prices = routes[0].Prices
	next.Catalogue.Models[0].Routes = routes
	h.g.reconcile(t.Context(), &next)
	h.g.reconcile(t.Context(), &next)
	cleared, _ = h.sent("cleared")
	assert.Equal(t, []string{"huginn.price.missing.mdl_a"}, cleared)

	// Raised again, and cleared when the model is switched off.
	h.a.Script(answer(1))
	assert.Equal(t, 200, h.status(t))
	off := *index
	off.Catalogue.Models = slices.Clone(index.Catalogue.Models)
	off.Catalogue.Models[0].Enabled = false
	h.g.reconcile(t.Context(), &off)
	keys, _ = h.sent("raised")
	cleared, _ = h.sent("cleared")
	assert.Len(t, keys, 2)
	assert.Len(t, cleared, 2)
}

// A call refused while the settled spending is near its ceiling is told as reached, once in a window for all
// copies. A refusal far below the mark tells nothing.
func TestReached_OnRefusal(t *testing.T) {
	large := `{"model":"house","max_tokens":1000,"messages":[{"role":"user","content":"hello"}]}`
	for name, c := range map[string]struct {
		warn   int64
		output int // the first call costs 1 + 2*output of 100
		told   bool
	}{
		"at its warn mark":          {90, 47, true},
		"at 80 percent without one": {0, 42, true},
		"under its warn mark":       {90, 42, false},
		"far below":                 {0, 10, false},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, options{ceilings: []domain.Ceiling{{ID: "cel_k", SubjectKind: "key_default", Window: "day",
				Limit: 100, WarnPercent: c.warn, Enabled: true}}})
			h.spend(t, c.output)
			for _, copy := range []*harness{h, h.second(t)} {
				resp, body := copy.call(large)
				require.Equal(t, 429, resp.StatusCode, body)
			}
			keys, data := h.sent("raised")
			var reached []map[string]any
			for i, k := range keys {
				if strings.HasPrefix(k, "huginn.ceiling.reached.") {
					reached = append(reached, data[i])
				}
			}
			if !c.told {
				assert.Empty(t, reached)
				return
			}
			require.Len(t, reached, 1)
			assert.Equal(t, float64(1+2*c.output), reached[0]["amount_credits"])
			assert.Equal(t, 100.0, reached[0]["limit_credits"])
		})
	}
}

// A name is a person's text, which may hold an address: an alert's message tells ids only, also where the name of
// its subject is published.
func TestAlerts_MessageHoldsNoName(t *testing.T) {
	h := newHarness(t, options{})
	require.NoError(t, h.cache.Set(t.Context(), cache.Key("heimdall", "names"), `{"v":1,"names":{"key_x":"jane@example.com laptop"}}`, 0))
	h.g.ceilingAlerts.Announce(t.Context(), alerts.CeilingReached, alerts.Subject("key", "key_x"), alerts.SubjectData("key", "key_x"))
	sent := h.queue.Sent("odin.huginn.alert.raised")
	require.Len(t, sent, 1)
	assert.Contains(t, string(sent[0].Data), "key_x")
	assert.NotContains(t, string(sent[0].Data), "jane@example.com")
}
