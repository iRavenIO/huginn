//go:build integration

package inspect

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"

	"github.com/iRavenIO/huginn/internal/alerts"
	"github.com/iRavenIO/huginn/internal/apitest"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/driver/openai"
	"github.com/iRavenIO/huginn/internal/gateway"
	"github.com/iRavenIO/huginn/internal/health"
	"github.com/iRavenIO/huginn/internal/meterkeys"
	"github.com/iRavenIO/huginn/internal/store"
)

const good = `{"id":"c","object":"chat.completion","model":"up","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"length"}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`

// The roles of the program that these tests use.
func init() {
	authz.RegisterRole("reader", read)
	authz.RegisterRole("owner", read, providers)
}

// broken is a queue that does not take anything while err is set.
type broken struct {
	*testkit.FakeQueue
	err error
}

func (b *broken) Publish(ctx context.Context, subject string, actor queue.Actor, data any) error {
	if b.err != nil {
		return b.err
	}
	return b.FakeQueue.Publish(ctx, subject, actor, data)
}

type table struct{ rows domain.Rows }

func (m *table) Load(context.Context) (domain.Rows, error) { return m.rows, nil }
func (m *table) Commit(context.Context, int64, store.Meta, []store.Change) (bool, error) {
	return false, errors.New("these routes write nothing")
}

type plainSealer struct{}

func (plainSealer) Seal(_ context.Context, _ string, p []byte, _ string) (string, error) {
	return string(p), nil
}
func (plainSealer) Open(_ context.Context, _, sealed, _ string) ([]byte, error) {
	return []byte(sealed), nil
}

// silent is a cache that does not answer a script.
type silent struct{ cache.Client }

func (silent) Run(context.Context, *cache.Script, []string, ...any) (any, error) {
	return nil, errors.New("no answer")
}

type still time.Time

func (s still) Now() time.Time { return time.Time(s) }

type harness struct {
	s      *Service
	rows   *table
	issuer *testkit.Issuer
	queue  *testkit.FakeQueue
	public http.Handler
	// asked are the bodies the provider got; answer is what it does.
	mu     sync.Mutex
	asked  []string
	answer http.HandlerFunc
	server *httptest.Server
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	env := testkit.Stack(t)
	c := env.Cache()
	name := "t" + strings.ToLower(ids.New("tst"))[4:]
	h := &harness{rows: &table{}}
	h.answer = func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, good)
	}
	h.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		h.mu.Lock()
		h.asked = append(h.asked, string(body))
		answer := h.answer
		h.mu.Unlock()
		answer(w, r)
	}))
	t.Cleanup(h.server.Close)

	base, err := meterkeys.New(c, clock.System{})
	require.NoError(t, err)
	keys, err := meterkeys.NewWithPrefix(base, name)
	require.NoError(t, err)
	require.NoError(t, c.Set(t.Context(), keys.ReadyKey(), "1", time.Hour))
	t.Cleanup(func() {
		_, err := c.Run(context.Background(), cache.NewScript("for _, k in ipairs(redis.call('KEYS', ARGV[1])) do redis.call('DEL', k) end return 0"),
			nil, name+"*")
		assert.NoError(t, err)
	})

	h.rows.rows = domain.Rows{
		Providers: []domain.Provider{{ID: ids.New(domain.PrefixProvider), Driver: "openai", Name: "one",
			BaseURL: h.server.URL, SecretSealed: "secret-alpha"}},
		Models: []domain.Model{{ID: "mdl_a", Slug: "the-model", Doors: []string{"openai_chat"}, Enabled: true}},
	}
	p := h.provider()
	h.rows.rows.Routes = []domain.Route{{ID: ids.New("rte"), ModelID: "mdl_a", ProviderID: p, UpstreamModel: "up", Enabled: true}}
	for unit, credits := range map[string]int64{"input_token": 1, "output_token": 2} {
		h.rows.rows.Prices = append(h.rows.rows.Prices, domain.Price{ID: ids.New("prc"), ProviderID: p, UpstreamModel: "up",
			Unit: unit, Credits: credits, Per: 1})
	}
	// A counter is kept only where a ceiling is.
	h.limited(1 << 30)
	h.issuer = testkit.NewIssuer(t, c, clock.System{})
	h.queue = testkit.Queue(h.issuer.Tenant, testkit.Clock(time.Now()))
	h.s = &Service{Store: h.rows, Drivers: driver.NewRegistry(openai.New()), Sealer: plainSealer{}, Queue: h.queue,
		Meter: keys, Health: health.New(c, name), Clock: clock.System{}, Tenant: h.issuer.Tenant,
		Zone: func() (*time.Location, error) { return time.UTC, nil }}
	// A seam of the test only: the provider stands on loopback, which the program never dials.
	h.s.dial = (&net.Dialer{}).DialContext
	rt := authz.NewRouter(authz.Deps{Limits: httpx.Limits{Product: name, Cache: c, Clock: still(time.Now())},
		BaseURL: h.issuer.Base, InstallState: func(context.Context) (string, error) { return "installed", nil },
		Verifier: h.issuer.Verifier()})
	h.s.Register(rt)
	h.public = rt.Public()
	return h
}

func (h *harness) provider() string { return h.rows.rows.Providers[0].ID }
func (h *harness) route() string    { return h.rows.rows.Routes[0].ID }

func (h *harness) member(t *testing.T, role string) string {
	return h.issuer.Token(t, map[string]any{"role": role, "sub": ids.New("usr")})
}

func (h *harness) do(t *testing.T, method, path, token, body string) (int, string) {
	t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	if method == http.MethodPost {
		r.Header.Set("Content-Type", "application/json")
	}
	w := httptest.NewRecorder()
	h.public.ServeHTTP(w, r)
	apitest.Answer(t, method, path, w.Code, w.Body.Bytes())
	return w.Code, w.Body.String()
}

func (h *harness) try(t *testing.T, body string) (int, string) {
	t.Helper()
	return h.do(t, "POST", "/huginn/v1/admin/providers/"+h.provider()+"/test", h.member(t, "owner"), body)
}

func (h *harness) result(t *testing.T) result {
	t.Helper()
	status, body := h.try(t, `{}`)
	require.Equal(t, 200, status, body)
	var out result
	require.NoError(t, json.Unmarshal([]byte(body), &out))
	return out
}

func (h *harness) records(t *testing.T) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, s := range h.queue.Sent(gateway.Settled) {
		var m map[string]any
		require.NoError(t, json.Unmarshal(s.Message.Data, &m))
		out = append(out, m)
	}
	return out
}

// counted is what the installation's counter holds for this month.
func (h *harness) counted(t *testing.T) meterkeys.Amounts {
	t.Helper()
	cells, err := meterkeys.Cells(meterkeys.Catalogue{Zone: time.UTC, Providers: map[string]*meterkeys.Budget{"prv_x": nil},
		Ceilings: []meterkeys.Ceiling{{SubjectKind: "installation", Window: "month", Limit: 1 << 40}}},
		meterkeys.Caller{Key: "key_x"}, "prv_x", time.Now())
	require.NoError(t, err)
	a, err := h.s.Meter.State(context.Background(), cells)
	require.NoError(t, err)
	return a[0]
}

func (h *harness) limited(limit int64) {
	h.rows.rows.Ceilings = []domain.Ceiling{{ID: ids.New(domain.PrefixCeiling), SubjectKind: "installation",
		Window: "month", Limit: limit, Enabled: true, WarnPercent: 80}}
}

func TestProviderTest_SwitchedOffProviderIsTestedAndPaidOnce(t *testing.T) {
	h := newHarness(t)
	require.False(t, h.rows.rows.Providers[0].Enabled)
	out := h.result(t)
	assert.True(t, out.OK)
	assert.Equal(t, "ok", out.Code)
	require.NotNil(t, out.Status)
	assert.Equal(t, 200, *out.Status)
	require.Len(t, h.asked, 1)
	assert.Contains(t, h.asked[0], `"max_tokens":8`)
	rows := h.records(t)
	require.Len(t, rows, 1)
	assert.EqualValues(t, 3+2*2, rows[0]["credits"])
	assert.Equal(t, h.provider(), rows[0]["provider"])
	assert.Equal(t, h.route(), rows[0]["route"])
	assert.NotEmpty(t, rows[0]["user"])
	assert.Equal(t, meterkeys.Amounts{Settled: 7}, h.counted(t))
}

func TestProviderTest_NeedsProvidersWrite(t *testing.T) {
	h := newHarness(t)
	status, body := h.do(t, "POST", "/huginn/v1/admin/providers/"+h.provider()+"/test", h.member(t, "reader"), `{}`)
	assert.Equal(t, 403, status, body)
	assert.Empty(t, h.asked)
}

func TestProviderTest_NoPriceSendsNothing(t *testing.T) {
	h := newHarness(t)
	status, body := h.try(t, `{"upstream_model":"other"}`)
	assert.Equal(t, 503, status, body)
	assert.Contains(t, body, `"code":"price_missing"`)
	assert.Empty(t, h.asked)
	assert.Empty(t, h.records(t))
}

func TestProviderTest_FullCeilingSendsNothing(t *testing.T) {
	h := newHarness(t)
	h.limited(1)
	status, body := h.try(t, `{}`)
	assert.Equal(t, 429, status, body)
	assert.Contains(t, body, `"code":"ceiling_reached"`)
	assert.Empty(t, h.asked)
	assert.Equal(t, meterkeys.Amounts{}, h.counted(t))
}

func TestProviderTest_PrivateAddressIsRefusedAndCostsNothing(t *testing.T) {
	for _, allow := range []bool{false, true} {
		h := newHarness(t)
		h.s.dial, h.s.AllowPrivate = nil, func() bool { return allow }
		out := h.result(t)
		assert.Equal(t, "address_refused", out.Code, "allow_private %v: loopback is never dialed", allow)
		assert.Nil(t, out.Status)
		assert.Empty(t, h.asked)
		assert.Equal(t, meterkeys.Amounts{}, h.counted(t))
	}
}

func TestProviderTest_FollowsNoRedirect(t *testing.T) {
	h := newHarness(t)
	h.answer = func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", h.server.URL+"/elsewhere")
		w.WriteHeader(http.StatusTemporaryRedirect)
	}
	out := h.result(t)
	assert.Equal(t, "unexpected_answer", out.Code)
	assert.Len(t, h.asked, 1)
}

// A provider that got the call and says nothing may have worked on it, so the estimate is paid. The test ends
// the call's time itself, once the provider has it.
func TestProviderTest_SilenceEndsAndIsPaid(t *testing.T) {
	h := newHarness(t)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	var end context.CancelFunc
	h.s.bound = func(ctx context.Context) (context.Context, context.CancelFunc) {
		ctx, end = context.WithCancel(ctx)
		return ctx, end
	}
	h.answer = func(http.ResponseWriter, *http.Request) {
		end()
		<-release
	}
	out := h.result(t)
	assert.Equal(t, "timeout", out.Code)
	assert.Positive(t, h.counted(t).Settled)
	assert.Zero(t, h.counted(t).Held)
}

func TestProviderTest_TenAMinuteForAMember(t *testing.T) {
	h := newHarness(t)
	token := h.member(t, "owner")
	path := "/huginn/v1/admin/providers/" + h.provider() + "/test"
	for range testsAMinute {
		status, body := h.do(t, "POST", path, token, `{}`)
		require.Equal(t, 200, status, body)
	}
	status, body := h.do(t, "POST", path, token, `{}`)
	assert.Equal(t, 429, status, body)
	assert.Len(t, h.asked, testsAMinute)
	status, body = h.try(t, `{}`)
	assert.Equal(t, 200, status, "another member: %s", body)
}

func TestProviderTest_NothingCountsInHealthButAKeyIsTakenAgain(t *testing.T) {
	h := newHarness(t)
	require.True(t, h.s.Health.Raise(t.Context(), alerts.Provider, h.provider(), 1))
	ok := h.answer
	h.answer = func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusUnauthorized) }
	for range 6 {
		assert.Equal(t, "key_refused", h.result(t).Code)
	}
	marked, err := h.s.Health.Marked(t.Context(), alerts.Provider, h.provider())
	require.NoError(t, err)
	assert.True(t, marked)
	require.NoError(t, h.s.Health.Refresh(t.Context(), []string{h.route()}))
	assert.Equal(t, health.State{}, h.s.Health.State(h.route()))

	h.answer = ok
	assert.True(t, h.result(t).OK)
	marked, err = h.s.Health.Marked(t.Context(), alerts.Provider, h.provider())
	require.NoError(t, err)
	assert.False(t, marked)
	assert.Len(t, h.queue.Sent("odin.huginn.alert.cleared"), 1)
}

// No word, address or secret of the provider is in an answer, a log or the record.
func TestProviderTest_NothingOfTheProviderGetsOut(t *testing.T) {
	const marker = "MARKER-of-the-provider"
	h := newHarness(t)
	var logs bytes.Buffer
	logx.Setup(&logs, "test", true)
	t.Cleanup(func() { logx.Setup(os.Stdout, "", false) })
	answers := []http.HandlerFunc{
		func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Request-Id", marker)
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, marker+r.Header.Get("Authorization")+r.Host)
		},
		func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"error":{"message":"`+marker+`","code":"`+marker+`"}}`)
		},
		func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "<html>"+marker) },
		func(w http.ResponseWriter, _ *http.Request) {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_, _ = io.WriteString(conn, marker+"\r\n\r\n")
				_ = conn.Close()
			}
		},
	}
	codes := []string{"provider_error", "refused", "unexpected_answer", "unreachable"}
	address := strings.TrimPrefix(h.server.URL, "http://")
	for i, answer := range answers {
		h.answer = answer
		status, body := h.try(t, `{}`)
		require.Equal(t, 200, status, body)
		assert.Contains(t, body, `"code":"`+codes[i]+`"`)
		for _, s := range []string{marker, "secret-alpha", address} {
			assert.NotContains(t, body, s)
		}
	}
	records, err := json.Marshal(h.records(t))
	require.NoError(t, err)
	for _, s := range []string{marker, "secret-alpha", address} {
		assert.NotContains(t, string(records), s)
		assert.NotContains(t, logs.String(), s)
	}
}

func TestProviderTest_RecordWaitsForTheQueue(t *testing.T) {
	h := newHarness(t)
	down := &broken{h.queue, errors.New("down")}
	h.s.Queue = down
	assert.True(t, h.result(t).OK)
	assert.Equal(t, meterkeys.Amounts{Settled: 7}, h.counted(t))
	assert.Empty(t, h.records(t))
	down.err = nil
	h.s.flush()
	assert.Len(t, h.records(t), 1)
	assert.Equal(t, meterkeys.Amounts{Settled: 7}, h.counted(t))
}

func (h *harness) healthOf(t *testing.T) []map[string]any {
	t.Helper()
	status, body := h.do(t, "GET", "/huginn/v1/admin/health", h.member(t, "reader"), "")
	require.Equal(t, 200, status, body)
	var out struct{ Routes []map[string]any }
	require.NoError(t, json.Unmarshal([]byte(body), &out))
	return out.Routes
}

func TestHealth_NeverMeasuredIsClosedWithNulls(t *testing.T) {
	h := newHarness(t)
	routes := h.healthOf(t)
	require.Len(t, routes, 1)
	assert.Equal(t, map[string]any{"route": h.route(), "model": "mdl_a", "provider": h.provider(), "state": "closed",
		"open_until": nil, "ttfb_ms": nil, "total_ms": nil, "ok_10m": nil, "fail_10m": nil}, routes[0])
}

func TestHealth_ShowsNumbersAndOpenUntilByTheCache(t *testing.T) {
	h := newHarness(t)
	report := func(r health.Result) {
		_, err := h.s.Health.Report(t.Context(), h.route(), r)
		require.NoError(t, err)
	}
	report(health.Result{OK: true, FirstByte: 20 * time.Millisecond, Total: 50 * time.Millisecond})
	got := h.healthOf(t)[0]
	assert.Equal(t, "closed", got["state"])
	assert.EqualValues(t, 20, got["ttfb_ms"])
	assert.EqualValues(t, 50, got["total_ms"])
	assert.EqualValues(t, 1, got["ok_10m"])
	assert.EqualValues(t, 0, got["fail_10m"])
	for range 5 {
		report(health.Result{FirstByte: -1, Total: -1})
	}
	got = h.healthOf(t)[0]
	assert.Equal(t, "open", got["state"])
	assert.EqualValues(t, 5, got["fail_10m"])
	until, err := time.Parse(time.RFC3339, got["open_until"].(string))
	require.NoError(t, err)
	assert.Equal(t, got["open_until"], h.healthOf(t)[0]["open_until"], "the cache's time, not a time left")
	assert.False(t, until.IsZero())
}

func TestHealth_SilentCacheIsAnError(t *testing.T) {
	h := newHarness(t)
	h.s.Health = health.New(silent{testkit.Stack(t).Cache()}, "huginn")
	status, body := h.do(t, "GET", "/huginn/v1/admin/health", h.member(t, "reader"), "")
	assert.Equal(t, 503, status, body)
	assert.Contains(t, body, `"code":"cache_unavailable"`)
}

func TestHealth_NeedsCatalogRead(t *testing.T) {
	h := newHarness(t)
	status, body := h.do(t, "GET", "/huginn/v1/admin/health", h.member(t, "member"), "")
	assert.Equal(t, 403, status, body)
}
