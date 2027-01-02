//go:build integration

package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/iRavenIO/huginn/internal/apitest"
	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/meter"
	"github.com/iRavenIO/huginn/internal/meterkeys"
	"github.com/iRavenIO/huginn/internal/store"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/ch"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type shifted struct{ by *time.Duration }

func (s shifted) Now() time.Time { return time.Now().Add(*s.by) }

// ownKeys gives the gateway and a meter keys that no other test uses, on this clock, and removes them after.
func ownKeys(t *testing.T, h *harness, clk clock.Clock) *meterkeys.Meter {
	t.Helper()
	c := h.cache.Client
	name := "gwm" + strings.ToLower(ids.New("tst"))[4:]
	base, err := meterkeys.New(c, clk)
	require.NoError(t, err)
	keys, err := meterkeys.NewWithPrefix(base, name)
	require.NoError(t, err)
	require.NoError(t, c.Set(context.Background(), keys.ReadyKey(), "1", time.Hour))
	h.g.Meter, h.meter = keys, keys
	t.Cleanup(func() {
		_, err := c.Run(context.Background(), cache.NewScript("for _, k in ipairs(redis.call('KEYS', ARGV[1])) do redis.call('DEL', k) end return 0"),
			nil, name+"*")
		assert.NoError(t, err)
	})
	return keys
}

func held(t *testing.T, m *meterkeys.Meter) int64 {
	t.Helper()
	window, err := domain.WindowAt(domain.WindowMonth, time.Now(), time.UTC)
	require.NoError(t, err)
	a, err := m.State(context.Background(), []meterkeys.Cell{{Kind: meterkeys.KindInstallation, ID: "-", Window: domain.WindowMonth,
		Stamp: window.Stamp, ResetsAt: window.End}})
	require.NoError(t, err)
	return a[0].Held
}

func TestHeartbeat_DeadGatewaysHoldsReleased(t *testing.T) {
	h := newHarness(t, options{})
	var by time.Duration
	keys := ownKeys(t, h, shifted{&by})
	h.g.deliver = func(*pending) bool { return true } // the settlement is lost with the gateway
	beat := make(chan time.Time)
	before := h.g.after
	h.g.after = func(d time.Duration) (<-chan time.Time, func()) {
		switch d {
		case meterkeys.HeartbeatEvery:
			return beat, func() {}
		case time.Second:
			return nil, func() {}
		}
		return before(d)
	}
	run, die := context.WithCancel(context.Background())
	ended := make(chan struct{})
	go func() { h.g.Run(run); close(ended) }()
	beat <- time.Time{} // the first beat was made
	resp, body := h.call(chat)
	require.Equal(t, http.StatusOK, resp.StatusCode, body)
	require.Positive(t, held(t, keys))

	reaper := &meter.Service{Meter: keys}
	by = 40 * time.Second
	beat <- time.Time{}
	beat <- time.Time{} // the beat at the new time was made
	require.NoError(t, reaper.Reap(context.Background()))
	assert.Positive(t, held(t, keys), "a gateway that lives keeps its holds")

	die()
	<-ended
	by = 80 * time.Second
	require.NoError(t, reaper.Reap(context.Background()))
	assert.Zero(t, held(t, keys))
}

// stream publishes the records of calls into a stream of the test.
type stream struct {
	js              jetstream.JetStream
	subject, tenant string
}

func (s stream) Publish(ctx context.Context, settled string, actor queue.Actor, data any) error {
	if settled != Settled {
		return nil // this stream holds the records of usage only
	}
	m, err := queue.Envelope(s.tenant, settled, actor, data, time.Now())
	if err != nil {
		return err
	}
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	_, err = s.js.Publish(ctx, s.subject, b)
	return err
}

// empty is a catalogue without rows.
type empty struct{ store.Store }

func (empty) Load(context.Context) (domain.Rows, error) { return domain.Rows{}, nil }

func TestCall_ToRowToUsage(t *testing.T) {
	h := newHarness(t, options{})
	keys := ownKeys(t, h, clock.System{})
	ctx := context.Background()
	env := testkit.Stack(t)
	name := strings.ToLower(ids.New("tst"))[4:]

	db := env.ClickHouse("default")
	require.NoError(t, db.Exec(ctx, "CREATE DATABASE huginn_t_"+name))
	t.Cleanup(func() { assert.NoError(t, db.Exec(ctx, "DROP DATABASE huginn_t_"+name+" SYNC")) })
	for _, part := range []string{"0001_usage.sql", "0002_stands_for.sql", "0003_refused_by.sql", "0004_run.sql", "0005_retry.sql"} {
		body, err := os.ReadFile("../../migrations/clickhouse/" + part)
		require.NoError(t, err)
		text := string(body)
		start := max(strings.Index(text, "CREATE TABLE"), strings.Index(text, "ALTER TABLE"))
		statement := strings.Replace(text[start:], "{huginn}.usage", "huginn_t_"+name+".usage", 1)
		require.NoError(t, db.Exec(ctx, strings.TrimSuffix(strings.TrimSpace(statement), ";")))
	}

	nc, err := nats.Connect(env.Var("ODIN_QUEUE_URL"))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	_, err = js.CreateStream(ctx, jetstream.StreamConfig{Name: "HTEST_" + name, Subjects: []string{"htest." + name}, Storage: jetstream.MemoryStorage})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, js.DeleteStream(ctx, "HTEST_"+name)) })
	records, err := queue.Open(env.Var("ODIN_QUEUE_URL"), h.issuer.Tenant)
	require.NoError(t, err)
	t.Cleanup(records.Close)
	h.g.Queue = stream{js, "htest." + name, h.issuer.Tenant}

	s := &meter.Service{Meter: keys, Queue: h.queue, Records: records, Clock: clock.System{}, Tenant: h.issuer.Tenant,
		Catalog: &catalog.Service{Store: empty{}}, Database: "huginn_t_" + name, StreamName: "HTEST_" + name,
		Subject: "htest." + name, Consumer: "huginn-meter-test",
		Trace: func(context.Context) (*ch.Conn, error) { return db, nil },
		Zone:  func() (*time.Location, error) { return time.UTC, nil }}
	rt := authz.NewRouter(authz.Deps{Limits: httpx.Limits{Product: "t" + name, Cache: h.cache.Client, Clock: clock.System{}},
		BaseURL: h.issuer.Base, InstallState: func(context.Context) (string, error) { return "installed", nil },
		Verifier: h.issuer.Verifier()})
	t.Cleanup(func() {
		_, err := h.cache.Client.Run(ctx, cache.NewScript("for _, k in ipairs(redis.call('KEYS', ARGV[1])) do redis.call('DEL', k) end return 0"),
			nil, "t"+name+"*")
		assert.NoError(t, err)
	})
	s.Register(rt)
	get := func(path, token string) map[string]any {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		rt.Public().ServeHTTP(w, r)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		apitest.Answer(t, http.MethodGet, path, w.Code, w.Body.Bytes())
		out := map[string]any{}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
		return out
	}

	user, other := ids.New("usr"), ids.New("usr")
	token := h.issuer.Token(t, map[string]any{"sub": user, "role": "reader"})
	resp := h.request(ctx, token, path, chat)
	require.Equal(t, http.StatusOK, resp.StatusCode, read(t, resp))
	h.g.calls.Wait() // the record is published after the answer
	require.Zero(t, h.g.Waiting(), "the record was published")
	spent := h.spent(t, s)
	require.Positive(t, spent)
	require.Zero(t, s.Dropped.Load(), "the record is one that can be written")
	age, err := s.Behind(ctx)
	require.NoError(t, err)
	require.Zero(t, age)

	authz.RegisterRole("reader", "huginn.usage.read")
	totals := get("/huginn/v1/usage", token)["totals"].(map[string]any)
	assert.EqualValues(t, spent, totals["credits"])
	assert.EqualValues(t, 1, totals["calls"])
	assert.EqualValues(t, spent, get("/huginn/v1/usage/me", token)["today"].(map[string]any)["credits"])
	assert.EqualValues(t, 0, get("/huginn/v1/usage/me", h.issuer.Token(t, map[string]any{"sub": other, "role": "reader"}))["today"].(map[string]any)["credits"])
}

// spent writes what waits and answers what the gateway counted in the installation's cell.
func (h *harness) spent(t *testing.T, s *meter.Service) int64 {
	t.Helper()
	ctx, stop := context.WithCancel(context.Background())
	ended := make(chan struct{})
	go func() { defer close(ended); s.Record(ctx) }()
	require.Eventually(t, func() bool {
		age, err := s.Behind(ctx)
		return err == nil && age == 0
	}, 20*time.Second, 10*time.Millisecond, "the usage is not written")
	stop()
	<-ended
	window, err := domain.WindowAt(domain.WindowMonth, time.Now(), time.UTC)
	require.NoError(t, err)
	a, err := s.Meter.State(context.Background(), []meterkeys.Cell{{Kind: meterkeys.KindInstallation, ID: "-", Window: domain.WindowMonth,
		Stamp: window.Stamp, ResetsAt: window.End}})
	require.NoError(t, err)
	return a[0].Settled
}
