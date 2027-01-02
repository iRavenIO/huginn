//go:build integration

package meter

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iRavenIO/huginn/internal/apitest"
	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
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

// Everything a test makes has a name of its own: the stream, the database, the first word of the keys. Nothing
// here depends on being alone on the stack.

type testClock struct {
	mu    sync.Mutex
	shift time.Duration
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.Now().Add(c.shift)
}

func (c *testClock) Advance(d time.Duration) { c.mu.Lock(); c.shift += d; c.mu.Unlock() }

// prefixed keeps the published catalogue of a test away from the shared one.
type prefixed struct {
	cache.Client
	p string
}

func (c prefixed) Get(ctx context.Context, k string) (string, bool, error) {
	return c.Client.Get(ctx, c.p+k)
}
func (c prefixed) Set(ctx context.Context, k, v string, l time.Duration) error {
	return c.Client.Set(ctx, c.p+k, v, l)
}
func (c prefixed) Run(ctx context.Context, s *cache.Script, keys []string, args ...any) (any, error) {
	own := make([]string, len(keys))
	for i, k := range keys {
		own[i] = c.p + k
	}
	return c.Client.Run(ctx, s, own, args...)
}

// memory is a catalogue store.
type memory struct {
	mu   sync.Mutex
	rows domain.Rows
}

func (m *memory) Load(context.Context) (domain.Rows, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.rows
	r.Ceilings, r.Limits, r.Names = slices.Clone(r.Ceilings), slices.Clone(r.Limits), slices.Clone(r.Names)
	return r, nil
}

func replace[T any](list []T, c store.Change, id func(T) string) []T {
	list = slices.DeleteFunc(slices.Clone(list), func(x T) bool { return id(x) == c.ID })
	if v, ok := c.Row.(T); ok {
		list = append(list, v)
	}
	return list
}

func (m *memory) Commit(_ context.Context, base int64, _ store.Meta, changes []store.Change) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if base != m.rows.Version {
		return false, nil
	}
	for _, c := range changes {
		switch c.Table {
		case store.Ceiling:
			m.rows.Ceilings = replace(m.rows.Ceilings, c, ceilingID)
		case store.Limit:
			m.rows.Limits = replace(m.rows.Limits, c, limitID)
		case store.Name:
			m.rows.Names = replace(m.rows.Names, c, func(n domain.Name) string { return n.ID })
		}
	}
	m.rows.Version++
	return true, nil
}

type harness struct {
	raw    string // the body of the last answer, as it was sent
	s      *Service
	clock  *testClock
	db     *ch.Conn
	table  string
	js     jetstream.JetStream
	rows   *memory
	issuer *testkit.Issuer
	cache  cache.Client
	keys   *meterkeys.Meter
	queue  *testkit.FakeQueue
	public http.Handler
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	env := testkit.Stack(t)
	ctx := context.Background()
	name := strings.ToLower(ids.New("tst"))[4:]
	h := &harness{clock: &testClock{}, rows: &memory{}, cache: env.Cache(), db: env.ClickHouse("default"), table: "huginn_t_" + name + ".usage"}

	require.NoError(t, h.db.Exec(ctx, "CREATE DATABASE huginn_t_"+name))
	t.Cleanup(func() { assert.NoError(t, h.db.Exec(ctx, "DROP DATABASE huginn_t_"+name+" SYNC")) })
	for _, part := range []string{"0001_usage.sql", "0002_stands_for.sql", "0003_refused_by.sql", "0004_run.sql", "0005_retry.sql"} {
		body, err := os.ReadFile("../../migrations/clickhouse/" + part)
		require.NoError(t, err)
		text := string(body)
		start := max(strings.Index(text, "CREATE TABLE"), strings.Index(text, "ALTER TABLE"))
		statement := strings.Replace(text[start:], "{huginn}.usage", h.table, 1)
		require.NoError(t, h.db.Exec(ctx, strings.TrimSuffix(strings.TrimSpace(statement), ";")))
	}

	nc, err := nats.Connect(env.Var("ODIN_QUEUE_URL"))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	h.js, err = jetstream.New(nc)
	require.NoError(t, err)
	stream := "HTEST_" + name
	_, err = h.js.CreateStream(ctx, jetstream.StreamConfig{Name: stream, Subjects: []string{"htest." + name}, Storage: jetstream.MemoryStorage})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, h.js.DeleteStream(ctx, stream)) })

	h.issuer = testkit.NewIssuer(t, h.cache, clock.System{})
	h.queue = testkit.Queue(h.issuer.Tenant, testkit.Clock(time.Now()))
	records, err := queue.Open(env.Var("ODIN_QUEUE_URL"), h.issuer.Tenant)
	require.NoError(t, err)
	t.Cleanup(records.Close)
	// The consumer of a release before, which is taken over as it stands.
	_, err = h.js.CreateOrUpdateConsumer(ctx, stream, jetstream.ConsumerConfig{Durable: "huginn-meter-test",
		FilterSubject: "htest." + name, AckPolicy: jetstream.AckExplicitPolicy, AckWait: time.Minute, MaxDeliver: -1, MaxAckPending: 4000})
	require.NoError(t, err)
	base, err := meterkeys.New(h.cache, h.clock)
	require.NoError(t, err)
	h.keys, err = meterkeys.NewWithPrefix(base, "t"+name)
	require.NoError(t, err)
	// Whatever stands under the test's first word goes: cells, holds, locks, marks, the published catalogue
	// and the counters of requests.
	t.Cleanup(func() {
		_, err := h.cache.Run(ctx, cache.NewScript("for _, k in ipairs(redis.call('KEYS', ARGV[1])) do redis.call('DEL', k) end return 0"),
			nil, "t"+name+"*")
		assert.NoError(t, err)
	})
	writes := &catalog.Service{Store: h.rows, Drivers: driver.NewRegistry(), Queue: h.queue, Clock: clock.System{},
		Publish: &catalog.Publisher{Store: h.rows, Cache: prefixed{h.cache, "t" + name}, Drivers: driver.NewRegistry(), Clock: clock.System{}}}
	h.s = &Service{Meter: h.keys, Catalog: writes, Records: records, Queue: h.queue, Clock: h.clock, Tenant: h.issuer.Tenant,
		Trace:    func(context.Context) (*ch.Conn, error) { return h.db, nil },
		Zone:     func() (*time.Location, error) { return time.UTC, nil },
		Database: "huginn_t_" + name, StreamName: stream, Subject: "htest." + name, Consumer: "huginn-meter-test",
		Grace: func(context.Context) error { return nil }, MaxBehind: time.Hour}
	rt := authz.NewRouter(authz.Deps{Limits: httpx.Limits{Product: "t" + name, Cache: h.cache, Clock: clock.System{}},
		BaseURL: h.issuer.Base, InstallState: func(context.Context) (string, error) { return "installed", nil },
		Verifier: h.issuer.Verifier()})
	h.s.Frames = h.frames(t, env, "t"+name+"_run_frame")
	h.s.Register(rt)
	h.public = rt.Public()
	return h
}

type use struct {
	call, user, key, group, model string
	credits, guard                int
	door                          string
	tokens                        int
	cached                        bool // answered from the cache: its units are saved, not used
	refused                       bool
	standsFor                     int // refused calls with nothing held that the record is for
	refusedBy                     string
	run                           string
	ceiling                       int
}

func (h *harness) message(t *testing.T, u use) []byte {
	t.Helper()
	groups := []string{}
	if u.group != "" {
		groups = []string{u.group}
	}
	data, err := json.Marshal(map[string]any{"call": u.call, "stands_for": u.standsFor, "refused_by": u.refusedBy, "run": u.run, "run_ceiling": u.ceiling, "at": h.clock.Now().UTC().Format(atForm), "tenant": h.s.Tenant,
		"user": u.user, "key": u.key, "groups": groups, "model": u.model, "name": "house", "provider": "prv_a", "door": cmp.Or(u.door, "chat"), "guard_credits": u.guard,
		"status": "ok", "credits": u.credits, "input_token": u.tokens, "output_token": u.tokens, "cached": map[bool]int{true: 1}[u.cached], "tags": map[string]string{"team": "a"}})
	require.NoError(t, err)
	if u.refused {
		data = bytes.Replace(data, []byte(`"status":"ok"`), []byte(`"status":"refused"`), 1)
	}
	b, err := json.Marshal(queue.Message{V: queue.Form, ID: ids.New("evt"), Tenant: h.s.Tenant, Data: data})
	require.NoError(t, err)
	return b
}

func (h *harness) publish(t *testing.T, u use) {
	t.Helper()
	_, err := h.js.Publish(context.Background(), h.s.Subject, h.message(t, u))
	require.NoError(t, err)
}

func (h *harness) record(t *testing.T, uses ...use) {
	t.Helper()
	for _, u := range uses {
		h.publish(t, u)
	}
	h.write(t)
}

// write runs the recorder until nothing waits.
func (h *harness) write(t *testing.T) {
	t.Helper()
	h.recorder(t, func() bool {
		age, err := h.s.Behind(context.Background())
		return err == nil && age == 0
	})
}

// failed runs the recorder until it has tried to write and could not. The record still waits then.
func (h *harness) failed(t *testing.T) {
	t.Helper()
	given := h.s.Trace
	defer func() { h.s.Trace = given }()
	var away, asked atomic.Int64
	h.s.Trace = func(ctx context.Context) (*ch.Conn, error) {
		db, err := given(ctx)
		if asked.Add(1); err != nil {
			away.Add(1)
		}
		return db, err
	}
	// It asks for the store before a batch and for the batch, so a third time says that the batch is over.
	h.recorder(t, func() bool { return away.Load() > 0 || asked.Load() > 2 })
	age, err := h.s.Behind(context.Background())
	require.NoError(t, err)
	assert.Positive(t, age, "a record that was not written is not acknowledged")
}

// recorder runs the recorder until something is so.
func (h *harness) recorder(t *testing.T, until func() bool) {
	t.Helper()
	ctx, stop := context.WithCancel(context.Background())
	ended := make(chan struct{})
	go func() { defer close(ended); h.s.Record(ctx) }()
	defer func() { stop(); <-ended }()
	require.Eventually(t, until, 20*time.Second, 10*time.Millisecond, "the usage is not written")
}

func (h *harness) count(t *testing.T) (rows, credits uint64) {
	t.Helper()
	found, err := h.db.Query(context.Background(), "SELECT count(), sum(credits) FROM "+h.table+" FINAL")
	require.NoError(t, err)
	defer func() { _ = found.Close() }()
	require.True(t, found.Next())
	require.NoError(t, found.Scan(&rows, &credits))
	return rows, credits
}

func (h *harness) get(t *testing.T, method, path, token, body string) (int, map[string]any) {
	t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	if method == http.MethodPut {
		r.Header.Set("Content-Type", "application/json")
	}
	if method == http.MethodPost {
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Idempotency-Key", ids.New("idm"))
	}
	w := httptest.NewRecorder()
	h.public.ServeHTTP(w, r)
	out := map[string]any{}
	b, err := io.ReadAll(w.Body)
	require.NoError(t, err)
	h.raw = string(b)
	apitest.Answer(t, method, path, w.Code, b)
	if len(bytes.TrimSpace(b)) > 0 {
		require.NoError(t, json.Unmarshal(b, &out), string(b))
	}
	return w.Code, out
}

// apiKey makes a key and removes its record after the test.
func (h *harness) apiKey(t *testing.T, fields map[string]any, scopes ...string) string {
	t.Helper()
	raw := h.issuer.KeyWith(t, fields, scopes...)
	t.Cleanup(func() { assert.NoError(t, h.cache.Del(context.Background(), testkit.KeyEntry(raw))) })
	return raw
}

func (h *harness) as(t *testing.T, role, user string) string {
	return h.issuer.Token(t, map[string]any{"role": role, "sub": user})
}

func (h *harness) cells(user string, groups ...string) []meterkeys.Cell {
	var cat meterkeys.Catalogue
	cat.Zone, cat.Providers = time.UTC, map[string]*meterkeys.Budget{"prv_a": nil}
	for _, c := range h.rows.rows.Ceilings {
		cat.Ceilings = append(cat.Ceilings, meterkeys.Ceiling{SubjectKind: c.SubjectKind, SubjectID: c.SubjectID, Window: c.Window, Limit: c.Limit})
	}
	out, _ := meterkeys.Cells(cat, meterkeys.Caller{User: user, Groups: groups}, "prv_a", h.clock.Now())
	return out
}

func ceiling(kind, id string, limit int64) domain.Ceiling {
	return domain.Ceiling{ID: ids.New(domain.PrefixCeiling), SubjectKind: kind, SubjectID: id, Window: "day", Limit: limit, Enabled: true, WarnPercent: 80, Version: 1}
}

func (h *harness) reserve(t *testing.T, gw string, amount int64, cells []meterkeys.Cell) *meterkeys.Hold {
	t.Helper()
	hold, err := h.keys.Reserve(context.Background(), meterkeys.Reservation{HoldID: ids.New(domain.PrefixHold), Gateway: gw, Call: ids.New("cal"), Amount: amount, Cells: cells})
	require.NoError(t, err)
	return hold
}

func (h *harness) state(t *testing.T, cells []meterkeys.Cell) []meterkeys.Amounts {
	t.Helper()
	out, err := h.keys.State(context.Background(), cells)
	require.NoError(t, err)
	return out
}

// open sets `ready` with empty cells.
func (h *harness) open(t *testing.T) {
	t.Helper()
	require.NoError(t, h.cache.Set(context.Background(), h.keys.ReadyKey(), "1", time.Hour))
}

func TestUsage_EventTwice_OneRow(t *testing.T) {
	h := newHarness(t)
	u := use{call: "cal_1", user: "usr_0000000000000000000000000a", credits: 7}
	h.record(t, u, u) // in one batch
	h.record(t, u)    // in another
	// The meter after a restart.
	h.s = &Service{Trace: h.s.Trace, Records: h.s.Records, Queue: h.s.Queue, Tenant: h.s.Tenant, Database: h.s.Database,
		StreamName: h.s.StreamName, Subject: h.s.Subject, Consumer: h.s.Consumer}
	h.record(t, u)
	rows, credits := h.count(t)
	assert.EqualValues(t, 1, rows)
	assert.EqualValues(t, 7, credits)
	status, out := h.get(t, "GET", "/huginn/v1/usage", h.as(t, "reader", ids.New("usr")), "")
	require.Equal(t, 200, status, "%v", out)
	assert.EqualValues(t, 1, out["totals"].(map[string]any)["calls"])
	assert.EqualValues(t, 7, out["totals"].(map[string]any)["credits"])
	status, out = h.get(t, "GET", "/huginn/v1/usage/calls", h.as(t, "reader", ids.New("usr")), "")
	require.Equal(t, 200, status)
	assert.Len(t, out["rows"], 1)
	age, err := h.s.Behind(context.Background())
	require.NoError(t, err)
	assert.Zero(t, age)
}

func TestUsage_AckAfterInsertAndPoisonAlone(t *testing.T) {
	h := newHarness(t)
	h.publish(t, use{call: "cal_1", user: "usr_0000000000000000000000000a", credits: 1})
	good := h.s.Database
	h.s.Database = good + "_missing"
	h.failed(t)
	h.s.Database = good
	_, err := h.js.Publish(context.Background(), h.s.Subject, []byte(`{"v":1}`))
	require.NoError(t, err)
	// And one that is a message of this installation, but no record of usage.
	bad, err := queue.Envelope(h.issuer.Tenant, "odin.huginn.call.settled", queue.Actor{}, map[string]any{"call": ""}, time.Now())
	require.NoError(t, err)
	b, err := json.Marshal(bad)
	require.NoError(t, err)
	_, err = h.js.Publish(context.Background(), h.s.Subject, b)
	require.NoError(t, err)
	h.publish(t, use{call: "cal_2", user: "usr_0000000000000000000000000a", credits: 2})
	h.write(t)
	assert.EqualValues(t, 2, h.s.Dropped.Load())
	require.Len(t, h.queue.Sent("odin.huginn.alert.raised"), 2, "each refused message raises an alert")
	rows, _ := h.count(t)
	assert.EqualValues(t, 2, rows, "cal_1 came again after its delay")
}

func TestReaper_DeadGatewayWithinAMinute(t *testing.T) {
	h := newHarness(t)
	h.rows.rows.Ceilings = []domain.Ceiling{ceiling("installation", "", 100)}
	h.open(t)
	ctx := context.Background()
	cells := h.cells("usr_0000000000000000000000000a")
	require.NoError(t, h.keys.Heartbeat(ctx, "gwi_dead"))
	require.NoError(t, h.keys.Heartbeat(ctx, "gwi_live"))
	dead := h.reserve(t, "gwi_dead", 30, cells)
	h.reserve(t, "gwi_live", 20, cells)
	h.clock.Advance(20 * time.Second)
	require.NoError(t, h.s.Reap(ctx))
	assert.EqualValues(t, 50, h.state(t, cells)[0].Held, "not yet silent for 30 seconds")
	require.NoError(t, h.keys.Heartbeat(ctx, "gwi_live"))
	h.clock.Advance(20 * time.Second) // 40 s of silence, and the reaper runs every 15
	require.NoError(t, h.s.Reap(ctx))
	assert.EqualValues(t, 20, h.state(t, cells)[0].Held)
	released, err := dead.Settle(ctx, 5)
	require.NoError(t, err)
	assert.True(t, released)
	assert.EqualValues(t, 5, h.state(t, cells)[0].Settled, "a released hold that settles is still counted")
}

// What changes between the listing of a silent copy and the release of its holds is seen by the release.
func TestReaper_HeardAgainOrRenewed_Kept(t *testing.T) {
	h := newHarness(t)
	h.rows.rows.Ceilings = []domain.Ceiling{ceiling("installation", "", 100)}
	h.open(t)
	ctx := context.Background()
	cells := h.cells("usr_0000000000000000000000000a")
	hold := h.reserve(t, "gwi_a", 30, cells)
	h.clock.Advance(time.Minute)
	require.NoError(t, h.keys.Heartbeat(ctx, "gwi_a"))
	n, err := h.keys.ReleaseOfLost(ctx, "gwi_a")
	require.NoError(t, err)
	assert.Zero(t, n, "heard again")
	h.clock.Advance(time.Minute)
	require.NoError(t, hold.Renew(ctx))
	n, err = h.keys.ReleaseOfLost(ctx, "gwi_a")
	require.NoError(t, err)
	assert.Zero(t, n, "renewed")
	assert.EqualValues(t, 30, h.state(t, cells)[0].Held)
}

func TestReaper_ExpiredHold(t *testing.T) {
	h := newHarness(t)
	h.rows.rows.Ceilings = []domain.Ceiling{ceiling("installation", "", 100)}
	h.open(t)
	ctx := context.Background()
	cells := h.cells("usr_0000000000000000000000000a")
	h.reserve(t, "gwi_a", 30, cells)
	kept := h.reserve(t, "gwi_a", 20, cells)
	h.clock.Advance(9 * time.Minute)
	require.NoError(t, kept.Renew(ctx))
	h.clock.Advance(2 * time.Minute)
	release, ok, err := h.keys.Lock(ctx, "reaper", "another", time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, h.s.Reap(ctx))
	assert.EqualValues(t, 50, h.state(t, cells)[0].Held, "another copy has the lock")
	release()
	require.NoError(t, h.s.Reap(ctx))
	assert.EqualValues(t, 20, h.state(t, cells)[0].Held, "the renewed hold stays")
	// Renewed between the reaper's listing and its release.
	released, err := h.keys.ReleaseExpired(ctx, kept.ID())
	require.NoError(t, err)
	assert.False(t, released)
}

func TestRebuild_RefusesUntilCellsEqualSums(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.rows.rows.Ceilings = []domain.Ceiling{ceiling("installation", "", 1000), ceiling("user_default", "", 500), ceiling("group", "grp_a", 500)}
	cells := h.cells("usr_0000000000000000000000000a", "grp_a") // installation, group, user
	require.Len(t, cells, 3)
	h.record(t, use{call: "cal_1", user: "usr_0000000000000000000000000a", group: "grp_a", credits: 10})
	h.publish(t, use{call: "cal_2", user: "usr_0000000000000000000000000a", group: "grp_a", credits: 4})  // settled, not yet written
	h.publish(t, use{call: "cal_1", user: "usr_0000000000000000000000000a", group: "grp_a", credits: 10}) // written, sent again
	_, err := h.keys.Reserve(ctx, meterkeys.Reservation{HoldID: "hld_x", Gateway: "gwi_a", Call: "cal_x", Amount: 1, Cells: cells})
	require.ErrorIs(t, err, meterkeys.ErrNotReady)

	// A call in flight at the loss settles while the sums are taken: it is added on top.
	h.s.Grace = func(context.Context) error {
		for _, c := range cells {
			_, err := h.cache.Run(ctx, cache.NewScript("return redis.call('HINCRBY', KEYS[1], 'settled', 3)"), []string{strings.TrimSuffix(h.keys.ReadyKey(), "ready") + "cell:" + c.Name()})
			require.NoError(t, err)
		}
		return nil
	}
	require.NoError(t, h.s.Rebuild(ctx))
	for i, a := range h.state(t, cells) {
		assert.EqualValues(t, 17, a.Settled, cells[i].Name())
		assert.Zero(t, a.Held)
	}
	ready, err := h.keys.Ready(ctx)
	require.NoError(t, err)
	assert.True(t, ready)

	// Only `ready` is lost: a hold that lives keeps its amount, and nothing is lowered.
	h.s.Grace = func(context.Context) error { return nil }
	h.reserve(t, "gwi_a", 8, cells)
	require.NoError(t, h.cache.Del(ctx, h.keys.ReadyKey()))
	require.NoError(t, h.s.Rebuild(ctx))
	assert.EqualValues(t, meterkeys.Amounts{Settled: 17, Held: 8}, h.state(t, cells)[0])

	// The cache is emptied again while the sums are taken.
	require.NoError(t, h.cache.Del(ctx, h.keys.ReadyKey()))
	h.s.Grace = func(context.Context) error {
		return h.cache.Del(ctx, strings.TrimSuffix(h.keys.ReadyKey(), "ready")+"mark")
	}
	require.Error(t, h.s.Rebuild(ctx))
	ready, err = h.keys.Ready(ctx)
	require.NoError(t, err)
	assert.False(t, ready)
}

// The ceiling of a run is in the cache alone. It comes back from the records, with what the run has spent.
func TestRebuild_RunKeepsItsCeiling(t *testing.T) {
	h := newHarness(t)
	ctx := t.Context()
	require.NoError(t, h.s.Rebuild(ctx))
	const owner, all = "usr_0000000000000000000000000a", 100
	run := func(tag string, limit int64) (meterkeys.Cell, bool) {
		got, err := h.keys.Run(ctx, owner, tag, limit, false)
		require.NoError(t, err)
		return got.Cell, got.Cell.Limit > 0
	}
	cell, made := run("night", all)
	require.True(t, made)
	of := func(u use) use { u.user, u.run, u.ceiling = owner, cell.ID, all; return u }
	h.record(t, of(use{call: "cal_1", credits: 30, guard: 5}), use{call: "cal_2", user: owner, credits: 50})
	h.publish(t, of(use{call: "cal_3", credits: 15}))

	// The cache is emptied.
	stem := strings.TrimSuffix(h.keys.ReadyKey(), "ready")
	require.NoError(t, h.cache.Del(ctx, h.keys.ReadyKey()))
	require.NoError(t, h.cache.Del(ctx, stem+"cell:"+cell.Name()))
	_, err := h.keys.Run(ctx, owner, "night", 1<<40, false)
	require.ErrorIs(t, err, meterkeys.ErrNotReady, "no call makes another ceiling meanwhile")
	require.NoError(t, h.s.Rebuild(ctx))

	again, made := run("night", 1<<40)
	require.True(t, made)
	assert.EqualValues(t, all, again.Limit)
	assert.EqualValues(t, meterkeys.Amounts{Settled: 50}, h.state(t, []meterkeys.Cell{again})[0])
	hold := func(id string, amount int64) error {
		_, err := h.keys.Reserve(ctx, meterkeys.Reservation{HoldID: id, Gateway: "gwi_a", Call: "cal_" + id, Amount: amount, Cells: []meterkeys.Cell{again}})
		return err
	}
	var full *meterkeys.Refused
	require.ErrorAs(t, hold("hld_more", 51), &full)
	assert.Equal(t, []int64{50}, full.Used)
	require.NoError(t, hold("hld_half", 50), "the other half")
	_, made = run("another", 0)
	assert.False(t, made)
}

func TestRebuild_WaitsWhileClickHouseDown(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.rows.rows.Ceilings = []domain.Ceiling{ceiling("installation", "", 1000)}
	down, err := ch.Open(ch.Config{Address: "127.0.0.1:1"})
	require.NoError(t, err)
	for _, trace := range []func(context.Context) (*ch.Conn, error){
		func(context.Context) (*ch.Conn, error) { return down, nil },
		func(context.Context) (*ch.Conn, error) { return nil, errors.New("not set") },
	} {
		h.s.Trace = trace
		require.Error(t, h.s.Rebuild(ctx))
		ready, err := h.keys.Ready(ctx)
		require.NoError(t, err)
		assert.False(t, ready)
	}
	h.publish(t, use{call: "cal_1", user: "usr_0000000000000000000000000a", credits: 1})
	h.failed(t) // without a trace store the message stays
	h.s.Trace = func(context.Context) (*ch.Conn, error) { return h.db, nil }
	h.s.MaxBehind = time.Nanosecond
	require.ErrorIs(t, h.s.Rebuild(ctx), errNotYet, "a record waits too long")
	h.s.MaxBehind = time.Hour
	require.NoError(t, h.s.Rebuild(ctx))
	assert.EqualValues(t, 1, h.state(t, h.cells("usr_0000000000000000000000000a"))[0].Settled)
}

func TestCompare_Corrects(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.rows.rows.Ceilings = []domain.Ceiling{ceiling("installation", "", 1000)}
	h.open(t)
	h.record(t, use{call: "cal_1", user: "usr_0000000000000000000000000a", credits: 40})
	cells := h.cells("usr_0000000000000000000000000a")
	_, err := h.reserve(t, "gwi_a", 90, cells).Settle(ctx, 90)
	require.NoError(t, err)
	require.NoError(t, h.s.Compare(ctx))
	assert.EqualValues(t, 40, h.state(t, cells)[0].Settled)
	require.Len(t, h.queue.Sent(corrected), 1)
}

// A call that is settled and written while the comparison reads is in the sum and in what the cell gained. It
// is counted once.
func TestCompare_ACallThatSettlesMeanwhileCountsOnce(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.rows.rows.Ceilings = []domain.Ceiling{ceiling("installation", "", 1000)}
	h.open(t)
	cells := h.cells("usr_0000000000000000000000000a")
	h.s.Grace = func(context.Context) error {
		_, err := h.reserve(t, "gwi_a", 40, cells).Settle(ctx, 40)
		require.NoError(t, err)
		h.record(t, use{call: "cal_1", user: "usr_0000000000000000000000000a", credits: 40})
		return nil
	}
	require.NoError(t, h.s.Compare(ctx))
	assert.EqualValues(t, 40, h.state(t, cells)[0].Settled)
	assert.Empty(t, h.queue.Sent(corrected))
}

// A record that a stopped gateway parked counts as used: the comparison lowers no cell by it.
func TestCompare_AParkedRecordIsNotTakenBack(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.rows.rows.Ceilings = []domain.Ceiling{ceiling("installation", "", 1000)}
	h.open(t)
	cells := h.cells("usr_0000000000000000000000000a")
	_, err := h.reserve(t, "gwi_a", 40, cells).Settle(ctx, 40)
	require.NoError(t, err)
	kept, err := h.s.Meter.Park(ctx, map[string]string{"cal_1": `{"actor":{},"row":{"call":"cal_1","at":"` +
		h.s.Clock.Now().UTC().Format(atForm) + `","tenant":"` + h.s.Tenant + `","credits":40}}`})
	require.NoError(t, err)
	require.Equal(t, []string{"cal_1"}, kept)
	require.NoError(t, h.s.Compare(ctx))
	assert.EqualValues(t, 40, h.state(t, cells)[0].Settled)
	require.NoError(t, h.s.Meter.Unpark(ctx, "cal_1"))
}

func (h *harness) sample(t *testing.T) {
	t.Helper()
	h.record(t,
		use{call: "cal_1", user: "usr_0000000000000000000000000a", group: "grp_a", model: "m1", credits: 1},
		use{call: "cal_2", user: "usr_0000000000000000000000000a", key: "key_a", model: "m2", credits: 2},
		use{call: "cal_3", user: "usr_0000000000000000000000000b", group: "grp_b", model: "m1", credits: 4})
}

// The record of a model guard's call adds its cost and counts as no call.
func TestUsage_GuardRowsAreNoCalls(t *testing.T) {
	h := newHarness(t)
	h.record(t, use{call: "cal_1", credits: 7}, use{call: "cal_2", door: "guard", guard: 3})
	status, out := h.get(t, "GET", "/huginn/v1/usage", h.as(t, "reader", ids.New("usr")), "")
	require.Equal(t, 200, status, "%v", out)
	totals := out["totals"].(map[string]any)
	assert.EqualValues(t, 1, totals["calls"])
	assert.EqualValues(t, 7, totals["credits"])
	assert.EqualValues(t, 3, totals["guard_credits"])
}

// Refused calls are counted by hour: those that held an amount, which are calls too, and those that did not,
// by the number each record stands for.
func TestUsage_RefusedCalls(t *testing.T) {
	h := newHarness(t)
	h.record(t, use{call: "cal_1", credits: 3}, use{call: "cal_2", refused: true, credits: 1},
		use{call: "cal_3", refused: true, standsFor: 4}, use{call: "cal_4", refused: true, standsFor: 1})
	status, out := h.get(t, "GET", "/huginn/v1/usage?group_by=hour", h.as(t, "reader", ids.New("usr")), "")
	require.Equal(t, 200, status, "%v", out)
	for _, row := range []any{out["totals"], out["rows"].([]any)[0]} {
		assert.EqualValues(t, 2, row.(map[string]any)["calls"])
		assert.EqualValues(t, 6, row.(map[string]any)["refused"])
		assert.EqualValues(t, 4, row.(map[string]any)["credits"])
	}
}

func TestUsage_GroupBy_Each(t *testing.T) {
	h := newHarness(t)
	h.sample(t)
	reader := h.as(t, "reader", ids.New("usr"))
	for group, want := range map[string]int{"day": 1, "hour": 1, "user": 2, "group": 3, "key": 2, "name": 1, "model": 2,
		"provider": 1, "door": 1, "status": 1, "tag.team": 1, "user,model,day": 3} {
		status, out := h.get(t, "GET", "/huginn/v1/usage?group_by="+group+"&tz=Europe/Berlin", reader, "")
		require.Equal(t, 200, status, "%s: %v", group, out)
		assert.Len(t, out["rows"], want, group)
		assert.EqualValues(t, 7, out["totals"].(map[string]any)["credits"], group)
		assert.EqualValues(t, 0, out["behind_seconds"], group)
	}
}

func TestUsage_RouteAndFilters(t *testing.T) {
	h := newHarness(t)
	h.sample(t)
	reader := h.as(t, "reader", ids.New("usr"))
	credits := func(q string) any {
		status, out := h.get(t, "GET", "/huginn/v1/usage?"+q, reader, "")
		require.Equal(t, 200, status, "%s: %v", q, out)
		return out["totals"].(map[string]any)["credits"]
	}
	assert.EqualValues(t, 3, credits("user=usr_0000000000000000000000000a"))
	assert.EqualValues(t, 4, credits("group=grp_b"))
	assert.EqualValues(t, 7, credits("tag.team=a"))
	// A value is never text of the query.
	assert.EqualValues(t, 0, credits("user=%27+OR+1%3D1+--"))
	assert.EqualValues(t, 0, credits("tag.team=%5C%27+OR+1%3D1+--"))
	for _, q := range []string{"group_by=tenant", "group_by=day,user,model,key", "tz=Local", "tz=x%27", "from=2000-01-01&to=2020-01-01",
		"tenant=other", "tag.a%27=1", "user=a&user=b"} {
		status, _ := h.get(t, "GET", "/huginn/v1/usage?"+q, reader, "")
		assert.Equal(t, 400, status, q)
	}
	good := h.s.StreamName
	h.s.StreamName = good + "_gone"
	_, out := h.get(t, "GET", "/huginn/v1/usage", reader, "")
	assert.Contains(t, out, "behind_seconds")
	assert.Nil(t, out["behind_seconds"], "a queue that cannot say is not 0")
	h.s.StreamName = good
	status, _ := h.get(t, "GET", "/huginn/v1/usage", "", "")
	assert.Equal(t, 401, status)
	status, _ = h.get(t, "GET", "/huginn/v1/usage", h.apiKey(t, nil, "huginn.call"), "")
	assert.Equal(t, 403, status)
	status, _ = h.get(t, "GET", "/huginn/v1/usage", h.apiKey(t, nil, "huginn.usage.read"), "")
	assert.Equal(t, 200, status)
}

func TestUsage_CallsRoute(t *testing.T) {
	h := newHarness(t)
	h.sample(t)
	reader := h.as(t, "reader", ids.New("usr"))
	var seen []string
	next := ""
	for range 4 {
		status, out := h.get(t, "GET", "/huginn/v1/usage/calls?limit=1&cursor="+next, reader, "")
		if next == "" {
			status, out = h.get(t, "GET", "/huginn/v1/usage/calls?limit=1", reader, "")
		}
		require.Equal(t, 200, status, out)
		for _, r := range out["rows"].([]any) {
			seen = append(seen, r.(map[string]any)["call"].(string))
		}
		if next, _ = out["next_cursor"].(string); next == "" {
			break
		}
	}
	assert.ElementsMatch(t, []string{"cal_1", "cal_2", "cal_3"}, seen)
	for _, q := range []string{"cursor=zzz", "cursor=" + httpx.EncodeCursor(cursor{1, "a' OR 1"}), "limit=100000"} {
		status, _ := h.get(t, "GET", "/huginn/v1/usage/calls?"+q, reader, "")
		assert.Equal(t, 400, status, q)
	}
	status, _ := h.get(t, "GET", "/huginn/v1/usage/calls", h.apiKey(t, nil, "huginn.call"), "")
	assert.Equal(t, 403, status)
}

func TestUsageMe_OnlyOwn(t *testing.T) {
	h := newHarness(t)
	h.sample(t)
	h.rows.rows.Ceilings = []domain.Ceiling{ceiling("user", "usr_0000000000000000000000000a", 10), ceiling("user", "usr_0000000000000000000000000b", 20), ceiling("group", "grp_b", 30)}
	status, _ := h.get(t, "GET", "/huginn/v1/usage/me", h.as(t, "reader", "usr_0000000000000000000000000a"), "")
	assert.Equal(t, 503, status, "while the cells are not right nothing is shown as free")
	h.open(t)
	for who, token := range map[string]string{
		"token":   h.as(t, "reader", "usr_0000000000000000000000000a"),
		"own key": h.apiKey(t, map[string]any{"user": "usr_0000000000000000000000000a"}, "huginn.call"),
		"application": h.issuer.AppToken(t, map[string]any{"sub": "usr_0000000000000000000000000a", "role": "owner"},
			"huginn.call"),
	} {
		status, out := h.get(t, "GET", "/huginn/v1/usage/me?group_by=day,name", token, "")
		require.Equal(t, 200, status, "%s: %v", who, out)
		assert.EqualValues(t, 3, out["today"].(map[string]any)["credits"], who)
		assert.Len(t, out["ceilings"], 1, who)
		assert.EqualValues(t, 3, out["rows"].([]any)[0].(map[string]any)["credits"], who)
		for _, q := range []string{"user=usr_0000000000000000000000000b", "group_by=user", "group=grp_b", "tag.team=a"} {
			status, _ := h.get(t, "GET", "/huginn/v1/usage/me?"+q, token, "")
			assert.Equal(t, 400, status, "%s: %s", who, q)
		}
	}
	status, _ = h.get(t, "GET", "/huginn/v1/usage/me", h.apiKey(t, nil, "huginn.call", "huginn.usage.read"), "")
	assert.Equal(t, 403, status, "an installation key has no usage of its own")
	status, _ = h.get(t, "GET", "/huginn/v1/usage/me", h.issuer.AppToken(t,
		map[string]any{"sub": "usr_0000000000000000000000000a", "role": "owner"}, "openid"), "")
	assert.Equal(t, 403, status, "an application without the scope")
}

func TestUsageMe_CeilingsOfOthersArePercentOnly(t *testing.T) {
	const (
		caller, other = "usr_0000000000000000000000000a", "usr_0000000000000000000000000b"
		group         = "grp_0000000000000000000000000a"
		// Made-up numbers that nothing else in an answer can hold.
		allLimit, groupLimit, ofOthers, ownLimit, own = 9_000_001, 7_000_003, 3_141_592, 800_009, 2_701
	)
	h := newHarness(t)
	h.open(t)
	h.rows.rows.Ceilings = []domain.Ceiling{ceiling("installation", "", allLimit), ceiling("group", group, groupLimit),
		ceiling("user", caller, ownLimit)}
	h.reserve(t, "gwi_a", ofOthers, h.cells(other, group))
	h.reserve(t, "gwi_a", own, h.cells(caller, group))

	token := func(role string) string {
		return h.issuer.Token(t, map[string]any{"role": role, "sub": caller, "groups": []string{group}})
	}
	key := func(scopes ...string) string {
		return h.apiKey(t, map[string]any{"user": caller, "groups": []string{group}}, scopes...)
	}
	for who, x := range map[string]struct {
		credential string
		all        bool
	}{
		"token without the permission": {token(""), false},
		"token with the permission":    {token("reader"), true},
		"key without the permission":   {key("huginn.call"), false},
		"key with the permission":      {key("huginn.call", "huginn.usage.read"), true},
		"application of an owner": {h.issuer.AppToken(t, map[string]any{"role": "owner", "sub": caller,
			"groups": []string{group}}, "huginn.call", "huginn.usage.read"), false},
	} {
		status, out := h.get(t, "GET", "/huginn/v1/usage/me", x.credential, "")
		require.Equal(t, 200, status, "%s: %v", who, out)
		byKind := map[string]map[string]any{}
		for _, c := range out["ceilings"].([]any) {
			byKind[c.(map[string]any)["subject_kind"].(string)] = c.(map[string]any)
		}
		require.Len(t, byKind, 3, who)
		assert.EqualValues(t, ownLimit, byKind["user"]["limit_credits"], who)
		assert.EqualValues(t, own, byKind["user"]["used_credits"], who)
		assert.EqualValues(t, 0, byKind["user"]["used_percent"], who)
		for kind, of := range map[string]int64{"installation": allLimit, "group": groupLimit} {
			assert.EqualValues(t, (ofOthers+own)*100/of, byKind[kind]["used_percent"], "%s: %s", who, kind)
			if x.all {
				assert.EqualValues(t, of, byKind[kind]["limit_credits"], "%s: %s", who, kind)
				assert.EqualValues(t, ofOthers+own, byKind[kind]["used_credits"], "%s: %s", who, kind)
				continue
			}
			assert.NotContains(t, byKind[kind], "limit_credits", "%s: %s", who, kind)
			assert.NotContains(t, byKind[kind], "used_credits", "%s: %s", who, kind)
		}
		if !x.all {
			for _, n := range []int64{allLimit, groupLimit, ofOthers, ofOthers + own} {
				assert.NotContains(t, h.raw, strconv.FormatInt(n, 10), who)
			}
		}
	}
}

func TestCeilingsAndLimits_Routes(t *testing.T) {
	h := newHarness(t)
	admin, reader := h.as(t, "admin", ids.New("usr")), h.as(t, "reader", ids.New("usr"))
	for path, body := range map[string]string{
		"ceilings": `{"subject_kind":"user","subject_id":"usr_0000000000000000000000000a","window":"day","limit_credits":5}`,
		"limits":   `{"subject_kind":"user","subject_id":"usr_0000000000000000000000000a","rpm":5}`,
	} {
		base := "/huginn/v1/" + path
		for _, token := range []string{reader, h.as(t, "developer", ids.New("usr"))} {
			status, _ := h.get(t, "POST", base, token, body)
			assert.Equal(t, 403, status, path)
		}
		status, made := h.get(t, "POST", base, admin, body)
		require.Equal(t, 201, status, "%v", made)
		id := made["id"].(string)
		status, _ = h.get(t, "POST", base, admin, body)
		assert.Equal(t, 400, status, "one for each subject")
		status, out := h.get(t, "GET", base, reader, "")
		require.Equal(t, 200, status)
		assert.Len(t, out[path], 1)
		status, _ = h.get(t, "GET", base+"/"+id, reader, "")
		assert.Equal(t, 200, status)
		status, _ = h.get(t, "GET", base, h.apiKey(t, nil, "huginn.usage.read"), "")
		assert.Equal(t, 403, status)
		for _, method := range []string{"PATCH", "DELETE"} {
			status, _ = h.get(t, method, base+"/"+id, reader, `{"version":1}`)
			assert.Equal(t, 403, status, method)
		}
		status, _ = h.get(t, "PATCH", base+"/"+id, admin, `{"version":7}`)
		assert.Equal(t, 409, status)
		status, _ = h.get(t, "PATCH", base+"/"+id, admin, `{"version":1}`)
		assert.Equal(t, 200, status)
	}
	assert.EqualValues(t, 4, h.rows.rows.Version, "every write raises the version")

	h.open(t)
	status, out := h.get(t, "GET", "/huginn/v1/ceilings/state?subject_kind=user&subject_id=usr_0000000000000000000000000a", reader, "")
	require.Equal(t, 200, status, "%v", out)
	assert.Len(t, out["cells"], 1)
	status, _ = h.get(t, "GET", "/huginn/v1/ceilings/state", h.apiKey(t, nil, "huginn.call"), "")
	assert.Equal(t, 403, status)

	for _, path := range []string{"ceilings", "limits"} {
		_, list := h.get(t, "GET", "/huginn/v1/"+path, reader, "")
		id := list[path].([]any)[0].(map[string]any)["id"].(string)
		status, _ := h.get(t, "DELETE", "/huginn/v1/"+path+"/"+id, admin, "")
		assert.Equal(t, 204, status)
	}
}

func TestDeletedUser_Cleanup(t *testing.T) {
	h := newHarness(t)
	h.rows.rows.Ceilings = []domain.Ceiling{ceiling("user", "usr_0000000000000000000000000a", 1), ceiling("user", "usr_0000000000000000000000000b", 1), ceiling("key", "key_a", 1), ceiling("group", "grp_a", 1)}
	h.rows.rows.Limits = []domain.Limit{{ID: "lim_1", SubjectKind: "user", SubjectID: "usr_0000000000000000000000000a"}}
	h.rows.rows.Names = []domain.Name{{ID: "nam_1", Name: "house", Policy: "priority", VisibleTo: json.RawMessage(`["grp_a"]`), Version: 1}}
	for _, m := range []queue.Message{
		{Type: "heimdall.user.deleted", Data: []byte(`{"user":"usr_0000000000000000000000000a"}`)},
		{Type: "heimdall.key.revoked", Data: []byte(`{"key":"key_a"}`)},
		{Type: "heimdall.group.deleted", Data: []byte(`{"group":"grp_a"}`)},
		{Type: "heimdall.user.deleted", Data: []byte(`{"user":"usr_0000000000000000000000000a"}`)},
	} {
		require.NoError(t, h.s.Deleted(context.Background(), m))
	}
	rows, err := h.rows.Load(context.Background())
	require.NoError(t, err)
	require.Len(t, rows.Ceilings, 1)
	assert.Equal(t, "usr_0000000000000000000000000b", rows.Ceilings[0].SubjectID)
	assert.Empty(t, rows.Limits)
	assert.Equal(t, "[]", string(rows.Names[0].VisibleTo), "seen by nobody, never by all")
}

// The roles of the app, as far as these routes ask.
func init() {
	read := []string{"huginn.usage.read", "huginn.ceilings.read"}
	authz.RegisterRole("reader", read...)
	authz.RegisterRole("developer", read...)
	authz.RegisterRole("admin", append(slices.Clone(read), "huginn.ceilings.write")...)
}

// A cell that only a default covers is compared again and again and holds the sum, not the sum twice.
func TestCompare_DefaultCellIsNotAddedTwice(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.rows.rows.Ceilings = []domain.Ceiling{ceiling("user_default", "", 1000)}
	h.open(t)
	h.record(t, use{call: "cal_1", user: "usr_0000000000000000000000000a", credits: 40})
	cells := h.cells("usr_0000000000000000000000000a")
	for range 3 {
		require.NoError(t, h.s.Compare(ctx))
		assert.EqualValues(t, 40, h.state(t, cells)[0].Settled)
	}
}

func TestCompare_ChangedCeilingRefusesAtOnce(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.open(t)
	require.NoError(t, h.s.CompareChanged(ctx))
	h.record(t, use{call: "cal_1", user: "usr_0000000000000000000000000a", credits: 40})
	admin := h.as(t, "admin", ids.New("usr"))
	status, made := h.get(t, "POST", "/huginn/v1/ceilings", admin, `{"subject_kind":"installation","window":"day","limit_credits":30}`)
	require.Equal(t, 201, status, "%v", made)
	reserve := func() error {
		_, err := h.keys.Reserve(ctx, meterkeys.Reservation{HoldID: ids.New(domain.PrefixHold), Gateway: "gwi_a",
			Call: "cal_x", Amount: 1, Cells: h.cells("usr_0000000000000000000000000a")})
		return err
	}
	require.NoError(t, h.s.CompareChanged(ctx))
	var refused *meterkeys.Refused
	require.ErrorAs(t, reserve(), &refused)

	// Switched off, spent meanwhile, and on again.
	path := "/huginn/v1/ceilings/" + made["id"].(string)
	status, _ = h.get(t, "PATCH", path, admin, `{"version":1,"limit_credits":45,"enabled":false}`)
	require.Equal(t, 200, status)
	h.record(t, use{call: "cal_2", user: "usr_0000000000000000000000000a", credits: 10})
	status, _ = h.get(t, "PATCH", path, admin, `{"version":2,"enabled":true}`)
	require.Equal(t, 200, status)
	require.NoError(t, h.s.CompareChanged(ctx))
	require.ErrorAs(t, reserve(), &refused)

	// Nothing changed: no second comparison.
	n := len(h.queue.Sent(corrected))
	require.NoError(t, h.s.CompareChanged(ctx))
	assert.Len(t, h.queue.Sent(corrected), n)
}

// A key that names a user sees the ceilings of that user's groups, and of the others' spending only the part used.
func TestUsageMe_ActingKeySeesTheUsersGroupCeilings(t *testing.T) {
	h := newHarness(t)
	group, user := ids.New("grp"), ids.New("usr")
	h.rows.rows.Ceilings = []domain.Ceiling{ceiling("group", group, 100)}
	require.NoError(t, h.cache.Set(t.Context(), h.keys.ReadyKey(), "1", time.Hour))
	h.issuer.User(t, user, map[string]any{"groups": []string{group}})
	t.Cleanup(func() { assert.NoError(t, h.cache.Del(context.Background(), testkit.UserEntry(user))) })
	h.reserve(t, ids.New(domain.PrefixGatewayCopy), 50, h.cells(user, group))

	r := httptest.NewRequest(http.MethodGet, "/huginn/v1/usage/me", nil)
	r.Header.Set("Authorization", "Bearer "+h.apiKey(t, nil, "huginn.call", "act_for_user"))
	r.Header.Set("Odin-User", user)
	w := httptest.NewRecorder()
	h.public.ServeHTTP(w, r)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	apitest.Answer(t, r.Method, r.URL.Path, w.Code, w.Body.Bytes())
	var out struct{ Ceilings []map[string]any }
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
	require.Len(t, out.Ceilings, 1)
	assert.Equal(t, "group", out.Ceilings[0]["subject_kind"])
	assert.EqualValues(t, 50, out.Ceilings[0]["used_percent"])
	assert.NotContains(t, out.Ceilings[0], "limit_credits")
}

func TestUsage_SavedTokensAreNotUsed(t *testing.T) {
	h := newHarness(t)
	h.record(t, use{call: "cal_1", credits: 7, tokens: 5}, use{call: "cal_2", tokens: 5, cached: true})
	status, out := h.get(t, "GET", "/huginn/v1/usage", h.as(t, "reader", ids.New("usr")), "")
	require.Equal(t, 200, status, "%v", out)
	totals := out["totals"].(map[string]any)
	assert.EqualValues(t, 2, totals["calls"])
	assert.EqualValues(t, 7, totals["credits"])
	assert.EqualValues(t, 5, totals["input_token"])
	assert.EqualValues(t, 5, totals["output_token"])
}

type answersGone struct {
	users []string
	err   error
}

func (a *answersGone) DeleteUser(_ context.Context, user string) error {
	a.users = append(a.users, user)
	return a.err
}

func TestDeletedUser_EntriesGone(t *testing.T) {
	h := newHarness(t)
	kept := &answersGone{}
	h.s.Answers = kept
	gone := queue.Message{Type: "heimdall.user.deleted", Data: []byte(`{"user":"usr_0000000000000000000000000a"}`)}
	require.NoError(t, h.s.Deleted(context.Background(), gone))
	require.NoError(t, h.s.Deleted(context.Background(), gone))
	require.NoError(t, h.s.Deleted(context.Background(), queue.Message{Type: "heimdall.key.revoked", Data: []byte(`{"key":"key_a"}`)}))
	assert.Equal(t, []string{"usr_0000000000000000000000000a", "usr_0000000000000000000000000a"}, kept.users)
	kept.err = errors.New("away")
	assert.Error(t, h.s.Deleted(context.Background(), gone), "the event comes again")
}
