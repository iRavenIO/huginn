//go:build integration

package app

import (
	"context"
	"encoding/json"
	"net"
	"net/http/httptest"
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
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/testkit"

	"github.com/iRavenIO/huginn/internal/apitest"
	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/driver/fake"
	"github.com/iRavenIO/huginn/internal/gateway"
	routes "github.com/iRavenIO/huginn/internal/health"
	metering "github.com/iRavenIO/huginn/internal/meter"
	"github.com/iRavenIO/huginn/internal/meterkeys"
)

const (
	jobsPath = "/huginn/v1/jobs"
	videoJob = `{"name":"clip","kind":"video","body":{"prompt":"a boat","seconds":5}}`
	batchJob = `{"name":"bulk","kind":"batch","body":{"requests":[{"text":"abc","max_tokens":10},{"text":"def","max_tokens":10}]}}`
	// videoHeld is 5 seconds at 100 credits; batchHeld is twice 1 token in at 1 and 10 out at 2.
	videoHeld, batchHeld = 500, 42
)

// ownKeys keeps a test's counters apart from everything else in the stack's cache.
type ownKeys struct {
	cache.Client
	p string
}

func (o ownKeys) Run(ctx context.Context, s *cache.Script, keys []string, args ...any) (any, error) {
	k := make([]string, len(keys))
	for i := range keys {
		k[i] = o.p + keys[i]
	}
	return o.Client.Run(ctx, s, k, args...)
}

type jobKit struct {
	*shelf
	a, b    *fake.Server
	meter   *meterkeys.Meter
	told    *testkit.FakeQueue
	flaky   *flakyQueue
	publish func(func(*domain.Rows))

	// empty takes every counter and hold away, and leaves the counters ready, as after a rebuild.
	empty func()

	mu    sync.Mutex
	dials []bool // whether a private address was allowed, of every dial
}

// flakyQueue fails the subjects it is told to.
type flakyQueue struct {
	gateway.Publisher
	mu   sync.Mutex
	down map[string]bool
}

func (q *flakyQueue) set(subject string, down bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.down[subject] = down
}

func (q *flakyQueue) Publish(ctx context.Context, subject string, by queue.Actor, data any) error {
	q.mu.Lock()
	down := q.down[subject]
	q.mu.Unlock()
	if down {
		return context.DeadlineExceeded
	}
	return q.Publisher.Publish(ctx, subject, by, data)
}

type jobSettings struct{}

func (jobSettings) Bool(string) bool   { return true }
func (jobSettings) Text(string) string { return "UTC" }
func (jobSettings) Int(name string) int64 {
	switch name {
	case "huginn.call.max_body_mb":
		return 1
	case "huginn.call.timeout_first_byte_seconds":
		return 60
	case "huginn.call.timeout_seconds":
		return 600
	}
	return 100
}

type openSealer struct{ catalog.Sealer }

func (openSealer) Open(_ context.Context, _, sealed, _ string) ([]byte, error) {
	return []byte(sealed), nil
}

func newJobKit(t *testing.T, edit ...func(*domain.Rows)) *jobKit {
	t.Helper()
	k := &jobKit{shelf: newShelf(t), a: fake.NewServer(), b: fake.NewServer()}
	t.Cleanup(k.a.Close)
	t.Cleanup(k.b.Close)
	rows := domain.Rows{Version: 1,
		Providers: []domain.Provider{
			{ID: "prv_a", Driver: "fake", Name: "alpha", BaseURL: k.a.URL, SecretSealed: "secret-alpha", Enabled: true},
			{ID: "prv_b", Driver: "fake", Name: "beta", BaseURL: k.b.URL, SecretSealed: "secret-beta", Enabled: true},
		},
		Models: []domain.Model{
			{ID: "mdl_v", Slug: "video-model", Doors: []string{"native"}, Policy: "priority", Enabled: true},
			{ID: "mdl_b", Slug: "batch-model", Doors: []string{"openai_chat"}, OutputTokens: 1000, Policy: "priority", Enabled: true},
		},
		Routes: []domain.Route{
			{ID: "rte_va", ModelID: "mdl_v", ProviderID: "prv_a", UpstreamModel: "up-video", Priority: 1, Weight: 1, Enabled: true},
			{ID: "rte_vb", ModelID: "mdl_v", ProviderID: "prv_b", UpstreamModel: "up-video", Priority: 2, Weight: 1, Enabled: true},
			{ID: "rte_ba", ModelID: "mdl_b", ProviderID: "prv_a", UpstreamModel: "up-batch", Priority: 1, Weight: 1, Enabled: true},
		},
		Names: []domain.Name{
			{ID: "nam_v", Name: "clip", Policy: "priority", VisibleTo: json.RawMessage(`"all"`), Enabled: true,
				Models: []domain.NameModel{{Model: "mdl_v", Priority: 1, Weight: 1}}},
			{ID: "nam_b", Name: "bulk", Policy: "priority", VisibleTo: json.RawMessage(`"all"`), Enabled: true,
				Models: []domain.NameModel{{Model: "mdl_b", Priority: 1, Weight: 1}}},
		},
		Ceilings: []domain.Ceiling{{ID: "cel_a", SubjectKind: "installation", Window: "month", Limit: 1 << 40, Enabled: true}},
	}
	for _, p := range []string{"prv_a", "prv_b"} {
		rows.Prices = append(rows.Prices, domain.Price{ID: ids.New("prc"), ProviderID: p, UpstreamModel: "up-video", Unit: "video_second", Credits: 100, Per: 1})
	}
	for unit, credits := range map[string]int64{"input_token": 1, "output_token": 2} {
		rows.Prices = append(rows.Prices, domain.Price{ID: ids.New("prc"), ProviderID: "prv_a", UpstreamModel: "up-batch", Unit: unit, Credits: credits, Per: 1})
	}
	for _, e := range edit {
		e(&rows)
	}

	drivers := driver.NewRegistry(fake.NewDriver())
	published := testkit.Cache(testkit.Clock(time.Now()))
	follower := &catalog.Follower{Cache: published, Sealer: openSealer{}, Drivers: drivers}
	k.publish = func(edit func(*domain.Rows)) {
		t.Helper()
		edit(&rows)
		rows.Version++
		doc, err := domain.Build(rows, time.Now()).Encode()
		require.NoError(t, err)
		require.NoError(t, published.Set(t.Context(), catalog.Key, string(doc), 0))
		require.NoError(t, follower.Load(t.Context()))
	}
	k.publish(func(*domain.Rows) {})

	own := ownKeys{k.cache, "jobtest-" + ids.New("tst") + ":"}
	var err error
	k.meter, err = meterkeys.New(own, k.clock)
	require.NoError(t, err)
	drop := func() {
		_, err := own.Client.Run(context.Background(), cache.NewScript("for _, x in ipairs(redis.call('KEYS', ARGV[1])) do redis.call('DEL', x) end return 0"),
			nil, own.p+"*")
		assert.NoError(t, err)
	}
	ready := func() { require.NoError(t, k.cache.Set(t.Context(), own.p+k.meter.ReadyKey(), "1", time.Hour)) }
	ready()
	k.empty = func() { drop(); ready() }
	t.Cleanup(drop)

	k.told = testkit.Queue(k.issuer.Tenant, k.clock)
	k.flaky = &flakyQueue{Publisher: k.told, down: map[string]bool{}}
	k.s.Gateway = gateway.New(gateway.Config{Catalogue: follower.Current, Drivers: drivers, Meter: k.meter, Queue: k.flaky,
		Settings: jobSettings{}, Clock: k.clock, Tenant: k.issuer.Tenant, ID: "gwi_jobs", Health: routes.New(own, "huginn"),
		AllowPrivate: func() bool { return true },
		// A seam of the test only: the fake providers stand on loopback, which the program never dials.
		Dial: func(allowPrivate, _ bool) func(context.Context, string, string) (net.Conn, error) {
			k.mu.Lock()
			k.dials = append(k.dials, allowPrivate)
			k.mu.Unlock()
			return (&net.Dialer{}).DialContext
		}})
	k.s.JobDays, k.s.MaxResultMB = func() int64 { return 7 }, func() int64 { return 1 }
	rt := authz.NewRouter(authz.Deps{
		Limits:       httpx.Limits{Product: product, Cache: k.cache, Clock: clock.System{}},
		BaseURL:      k.issuer.Base,
		InstallState: func(context.Context) (string, error) { return "installed", nil },
		Verifier:     k.issuer.Verifier(),
	})
	k.s.Register(rt)
	k.h = rt.Public()
	return k
}

// tick lets the time pass and looks at what is due.
func (k *jobKit) tick(after time.Duration) {
	k.t.Helper()
	k.clock.Add(after)
	require.NoError(k.t, k.s.Tick(k.t.Context()))
}

func (k *jobKit) submit(c who, body string) string {
	k.t.Helper()
	status, out := k.do(c, "POST", jobsPath, body)
	require.Equal(k.t, 202, status, out)
	return out["id"].(string)
}

func (k *jobKit) job(c who, id string) map[string]any {
	k.t.Helper()
	status, out := k.do(c, "GET", jobsPath+"/"+id, "")
	require.Equal(k.t, 200, status, out)
	return out
}

func (k *jobKit) started(upstream string) { k.a.Script(fake.Answer{Body: `{"id":"` + upstream + `"}`}) }

func (k *jobKit) says(body string) { k.a.Script(fake.Answer{Body: body}) }

// counted is what the installation's cell holds.
func (k *jobKit) counted() meterkeys.Amounts {
	k.t.Helper()
	cells, err := meterkeys.Cells(meterkeys.Catalogue{Zone: time.UTC, Providers: map[string]*meterkeys.Budget{"prv_a": nil},
		Ceilings: []meterkeys.Ceiling{{SubjectKind: "installation", Window: "month", Limit: 1 << 40}}},
		meterkeys.Caller{Key: "key_x"}, "prv_a", k.clock.Now())
	require.NoError(k.t, err)
	a, err := k.meter.State(context.Background(), cells)
	require.NoError(k.t, err)
	return a[0]
}

func (k *jobKit) sent(subject string) (out []map[string]any) {
	for _, s := range k.told.Sent(subject) {
		b, err := json.Marshal(s.Message.Data)
		require.NoError(k.t, err)
		var m map[string]any
		require.NoError(k.t, json.Unmarshal(b, &m))
		out = append(out, m)
	}
	return out
}

const finished = "odin.huginn.job.finished"

// once requires that the job ended in this state, was counted once at this cost and was told once.
func (k *jobKit) once(c who, id, state string, cost int64) map[string]any {
	k.t.Helper()
	// More turns change nothing.
	k.tick(time.Hour)
	k.tick(time.Hour)
	j := k.job(c, id)
	assert.Equal(k.t, state, j["state"], j)
	assert.EqualValues(k.t, cost, j["credits"], j)
	assert.Equal(k.t, meterkeys.Amounts{Settled: cost}, k.counted())
	rows := k.sent(gateway.Settled)
	require.Len(k.t, rows, 1)
	assert.Equal(k.t, id, rows[0]["job"])
	assert.EqualValues(k.t, cost, rows[0]["credits"])
	assert.Equal(k.t, []map[string]any{{"job": id, "state": state}}, k.sent(finished))
	return j
}

// resultOf reads a job's result file as its owner.
func (k *jobKit) resultOf(c who, j map[string]any) string {
	k.t.Helper()
	id, _ := j["result_file"].(string)
	require.NotEmpty(k.t, id, j)
	res, b := k.content(c, id)
	require.Equal(k.t, 200, res.StatusCode, b)
	return b
}

func TestJob_Succeeded_SettlesOnce(t *testing.T) {
	k := newJobKit(t)
	u := k.member()
	k.started("up1")
	id := k.submit(u, videoJob)
	j := k.job(u, id)
	assert.Equal(t, "queued", j["state"])
	assert.Equal(t, meterkeys.Amounts{Held: videoHeld}, k.counted())
	assert.Equal(t, "Bearer secret-alpha", k.a.Asked()[0].Header.Get("Authorization"))

	k.says(`{"state":"running"}`)
	k.tick(5 * time.Second)
	assert.Equal(t, "running", k.job(u, id)["state"])

	k.says(`{"state":"succeeded","seconds":4,"url":"` + k.a.URL + `/result"}`)
	k.says("the film")
	k.tick(time.Minute)
	j = k.once(u, id, "succeeded", 400)
	assert.Equal(t, "the film", k.resultOf(u, j))
	status, _ := k.do(k.member(), "GET", files+"/"+j["result_file"].(string)+"/content", "")
	assert.Equal(t, 404, status)
	row := k.sent(gateway.Settled)[0]
	assert.EqualValues(t, 4, row["video_second"])
	assert.Equal(t, "video-model", row["model"])
}

func TestJob_Batch_CountsWhatTheLinesTell(t *testing.T) {
	k := newJobKit(t)
	u := k.member()
	k.started("up1")
	id := k.submit(u, batchJob)
	assert.Equal(t, meterkeys.Amounts{Held: batchHeld}, k.counted())
	lines := `{"input_tokens":3,"output_tokens":4}` + "\n" + `{"input_tokens":1,"output_tokens":1}` + "\n"
	k.says(`{"state":"succeeded","url":"` + k.a.URL + `/result"}`)
	k.says(lines)
	k.tick(5 * time.Second)
	j := k.once(u, id, "succeeded", 11+3)
	assert.Equal(t, lines, k.resultOf(u, j))
}

func TestJob_Ends_SettleOnce(t *testing.T) {
	for _, c := range []struct {
		said, state string
		cost        int64
	}{
		// A provider that does not say that it charged nothing may have charged.
		{`{"state":"failed"}`, "failed", videoHeld},
		{`{"state":"failed","unbilled":true}`, "failed", 0},
		{`{"state":"cancelled","unbilled":true}`, "cancelled", 0},
		{`{"state":"expired","unbilled":true}`, "expired", 0},
		{`{"state":"succeeded"}`, "succeeded", videoHeld},
	} {
		t.Run(c.said, func(t *testing.T) {
			k := newJobKit(t)
			u := k.member()
			k.started("up1")
			id := k.submit(u, videoJob)
			k.says(c.said)
			k.tick(5 * time.Second)
			k.once(u, id, c.state, c.cost)
		})
	}
}

func TestJob_Cancel_ReleasesHold(t *testing.T) {
	k := newJobKit(t)
	u := k.member()
	k.started("up1")
	id := k.submit(u, videoJob)
	for _, other := range []who{k.member(), k.key("huginn.jobs.write", "huginn.jobs.read")} {
		status, _ := k.do(other, "DELETE", jobsPath+"/"+id, "")
		assert.Equal(t, 404, status)
	}
	status, _ := k.do(u, "DELETE", jobsPath+"/"+id, "")
	require.Equal(t, 204, status)
	k.says(`{"state":"queued"}`)
	k.says(`{}`) // the cancel is taken
	k.tick(time.Second)
	k.says(`{"state":"cancelled","unbilled":true}`)
	k.tick(time.Minute)
	k.once(u, id, "cancelled", 0)
	var deletes int
	for _, a := range k.a.Asked() {
		if a.Method == "DELETE" {
			deletes++
			assert.Equal(t, "/jobs/up1", a.Path)
		}
	}
	assert.Equal(t, 1, deletes)
	status, _ = k.do(u, "DELETE", jobsPath+"/"+id, "")
	assert.Equal(t, 204, status)
}

func TestJob_CancelRefused_GoesOnAndSettles(t *testing.T) {
	k := newJobKit(t)
	u := k.member()
	k.started("up1")
	id := k.submit(u, videoJob)
	status, _ := k.do(u, "DELETE", jobsPath+"/"+id, "")
	require.Equal(t, 204, status)
	k.says(`{"state":"queued"}`)
	k.a.Script(fake.Answer{Status: 400, Body: `{}`})
	k.tick(time.Second)
	// It runs after all: a running video takes no cancel, so none is sent.
	k.says(`{"state":"running"}`)
	k.tick(time.Minute)
	k.says(`{"state":"succeeded","seconds":5}`)
	k.tick(time.Minute)
	k.once(u, id, "succeeded", videoHeld)
}

func TestJob_Expired(t *testing.T) {
	for _, c := range []struct {
		said string
		cost int64
	}{
		// A job that still waits and takes the cancel has done no work.
		{`{"state":"queued"}`, 0},
		{`{"state":"running"}`, videoHeld},
	} {
		t.Run(c.said, func(t *testing.T) {
			k := newJobKit(t)
			u := k.member()
			k.started("up1")
			id := k.submit(u, videoJob)
			k.says(c.said)
			k.says(`{}`)
			k.tick(8 * 24 * time.Hour)
			j := k.job(u, id)
			assert.Equal(t, "expired", j["state"])
			assert.EqualValues(t, c.cost, j["credits"])
			assert.Equal(t, []map[string]any{{"job": id, "state": "expired"}}, k.sent(finished))
			require.Len(t, k.sent(gateway.Settled), 1)
		})
	}
}

func TestJob_PollBackoff(t *testing.T) {
	k := newJobKit(t)
	u := k.member()
	k.started("up1")
	k.submit(u, videoJob)
	for range 12 {
		k.says(`{"state":"running"}`)
	}
	polls := func() int { return len(k.a.Asked()) - 1 }
	for i, wait := range []int{5, 10, 20, 40, 80, 160, 300, 300} {
		k.tick(time.Duration(wait-1) * time.Second)
		require.Equal(t, i, polls(), "before %d s", wait)
		k.tick(time.Second)
		require.Equal(t, i+1, polls(), "after %d s", wait)
	}
}

func TestJob_TwoCopies_OnePolls(t *testing.T) {
	k := newJobKit(t)
	u := k.member()
	k.started("up1")
	k.submit(u, videoJob)
	release := make(chan struct{})
	k.a.Script(fake.Answer{Body: `{"state":"running"}`, Wait: release})
	k.clock.Add(5 * time.Second)
	other := *k.s
	var wg sync.WaitGroup
	wg.Go(func() { assert.NoError(t, k.s.Tick(t.Context())) })
	require.Eventually(t, func() bool { return len(k.a.Asked()) == 2 }, time.Minute, time.Millisecond)
	require.NoError(t, other.Tick(t.Context()))
	close(release)
	wg.Wait()
	assert.Len(t, k.a.Asked(), 2)
}

// A copy that dies between the steps leaves what another takes up: nothing is counted or told twice.
func TestJob_StepsAreRepeated_SettlesOnce(t *testing.T) {
	for _, subject := range []string{gateway.Settled, finished} {
		t.Run(subject, func(t *testing.T) {
			k := newJobKit(t)
			u := k.member()
			k.started("up1")
			id := k.submit(u, videoJob)
			k.flaky.set(subject, true)
			k.says(`{"state":"succeeded","seconds":5,"url":"` + k.a.URL + `/result"}`)
			k.says("the film")
			k.tick(5 * time.Second)
			k.tick(time.Hour)
			assert.Empty(t, k.sent(finished))
			k.flaky.set(subject, false)
			k.tick(time.Hour)
			k.once(u, id, "succeeded", videoHeld)
			assert.Len(t, k.a.Asked(), 3, "the provider is asked once for the state and once for the result")
		})
	}
}

func TestJob_Start_MayHaveStarted_CountsAndNeverStartsTwice(t *testing.T) {
	for name, answer := range map[string]fake.Answer{
		"5xx":   {Status: 500, Body: `{}`},
		"cut":   {Body: `{"id":`, Cut: true},
		"no id": {Body: `{}`},
	} {
		t.Run(name, func(t *testing.T) {
			k := newJobKit(t)
			u := k.member()
			k.a.Script(answer)
			status, out := k.do(u, "POST", jobsPath, videoJob)
			require.Equal(t, 502, status, out)
			k.tick(time.Hour)
			k.tick(time.Hour)
			assert.Len(t, k.a.Asked(), 1)
			assert.Empty(t, k.b.Asked())
			assert.Equal(t, meterkeys.Amounts{Settled: videoHeld}, k.counted())
			status, list := k.do(u, "GET", jobsPath, "")
			require.Equal(t, 200, status)
			items := list["jobs"].([]any)
			require.Len(t, items, 1)
			assert.Equal(t, "failed", items[0].(map[string]any)["state"])
			require.Len(t, k.sent(gateway.Settled), 1)
		})
	}
}

// A copy that died while it started the job: the job may have started.
func TestJob_Start_Lost(t *testing.T) {
	k := newJobKit(t)
	u := k.member()
	k.started("up1")
	id := k.submit(u, videoJob)
	_, err := k.db.Exec(t.Context(), rq.Stmt{SQL: "UPDATE huginn_job SET step = 'starting', upstream_id = NULL WHERE id = ?", Args: []any{id}})
	require.NoError(t, err)
	k.tick(time.Hour)
	j := k.once(u, id, "failed", videoHeld)
	assert.Equal(t, "upstream_timeout", j["error_code"])
	assert.Len(t, k.a.Asked(), 1)
}

func TestJob_Start_Refused_HoldsNothing(t *testing.T) {
	k := newJobKit(t)
	u := k.member()
	k.a.Script(fake.Answer{Status: 400, Body: `{}`})
	status, out := k.do(u, "POST", jobsPath, videoJob)
	require.Equal(t, 502, status, out)
	assert.Equal(t, meterkeys.Amounts{}, k.counted())
	assert.Empty(t, read(t, k.db, "SELECT id FROM huginn_job"))
	assert.Empty(t, k.b.Asked())

	// A provider that has no room did nothing: the next route is asked.
	k.a.Script(fake.Answer{Status: 429, Body: `{}`})
	k.b.Script(fake.Answer{Body: `{"id":"upb"}`})
	id := k.submit(u, videoJob)
	assert.Equal(t, "prv_b", k.job(u, id)["provider"])
}

func TestJob_Refused_NothingIsSent(t *testing.T) {
	ceiling := func(r *domain.Rows) { r.Ceilings[0].Limit = videoHeld - 1 }
	input := func(r *domain.Rows) { r.Guards = []domain.Guard{jobGuard("input")} }
	output := func(r *domain.Rows) { r.Guards = []domain.Guard{jobGuard("output")} }
	for name, c := range map[string]struct {
		edit   func(*domain.Rows)
		body   string
		status int
		code   string
	}{
		"ceiling":           {ceiling, videoJob, 429, "ceiling_reached"},
		"input guard":       {input, videoJob, 400, "guard_refused"},
		"input of a batch":  {input, `{"name":"bulk","kind":"batch","body":{"requests":[{"text":"x","max_tokens":1},{"text":"a boat","max_tokens":1}]}}`, 400, "guard_refused"},
		"unreadable result": {output, videoJob, 400, "guard_refused"},
		"no such kind":      {nil, `{"name":"clip","kind":"song","body":{}}`, 400, "invalid_request"},
		"no such name":      {nil, `{"name":"none","kind":"video","body":{"prompt":"x","seconds":1}}`, 404, "name_not_found"},
		"no body":           {nil, `{"name":"clip","kind":"video"}`, 400, "invalid_request"},
		"twice a member":    {nil, `{"name":"clip","name":"clip","kind":"video","body":{}}`, 400, "invalid_request"},
	} {
		t.Run(name, func(t *testing.T) {
			var edits []func(*domain.Rows)
			if c.edit != nil {
				edits = append(edits, c.edit)
			}
			k := newJobKit(t, edits...)
			status, out := k.do(k.member(), "POST", jobsPath, c.body)
			require.Equal(t, c.status, status, out)
			assert.Equal(t, c.code, out["error"].(map[string]any)["code"])
			assert.Empty(t, k.a.Asked())
			assert.Empty(t, k.b.Asked())
			assert.Equal(t, meterkeys.Amounts{}, k.counted())
		})
	}
	k := newJobKit(t)
	status, _ := k.do(k.key("huginn.call"), "POST", jobsPath, videoJob)
	assert.Equal(t, 403, status)
}

// What a guard masks is not sent.
func TestJob_InputMasked(t *testing.T) {
	k := newJobKit(t, func(r *domain.Rows) {
		g := jobGuard("input")
		g.Action = "mask"
		r.Guards = []domain.Guard{g}
	})
	k.started("up1")
	k.submit(k.member(), videoJob)
	sent := string(k.a.Asked()[0].Body)
	assert.NotContains(t, sent, "boat")
	assert.Contains(t, sent, `"seconds":5`)
}

// A guard that came while the job ran holds its result back; the work is counted.
func TestJob_ResultNoGuardCanRead(t *testing.T) {
	k := newJobKit(t)
	u := k.member()
	k.started("up1")
	id := k.submit(u, videoJob)
	k.publish(func(r *domain.Rows) { r.Guards = []domain.Guard{jobGuard("output")} })
	k.says(`{"state":"succeeded","seconds":5,"url":"` + k.a.URL + `/result"}`)
	k.tick(5 * time.Second)
	j := k.once(u, id, "failed", videoHeld)
	assert.Equal(t, "guard_refused", j["error_code"])
	assert.Nil(t, j["result_file"])
	assert.Empty(t, k.rows())
}

func TestJob_Provider_SwitchedOff_Or_Removed(t *testing.T) {
	k := newJobKit(t)
	u := k.member()
	k.started("up1")
	id := k.submit(u, videoJob)
	k.publish(func(r *domain.Rows) { r.Providers[0].Enabled = false })
	k.says(`{"state":"running"}`)
	k.tick(5 * time.Second)
	assert.Equal(t, "running", k.job(u, id)["state"])
	k.publish(func(r *domain.Rows) { r.Providers, r.Routes = r.Providers[1:], r.Routes[1:2] })
	k.tick(time.Hour)
	j := k.once(u, id, "failed", videoHeld)
	assert.Equal(t, "provider_removed", j["error_code"])
}

func TestJob_ResultAddress(t *testing.T) {
	t.Run("another host gets no key and no inside address", func(t *testing.T) {
		k := newJobKit(t)
		u := k.member()
		k.started("up1")
		id := k.submit(u, videoJob)
		k.says(`{"state":"succeeded","seconds":5,"url":"` + k.b.URL + `/result"}`)
		k.b.Script(fake.Answer{Body: "the film"})
		k.tick(5 * time.Second)
		k.once(u, id, "succeeded", videoHeld)
		require.Len(t, k.b.Asked(), 1)
		assert.Empty(t, k.b.Asked()[0].Header.Get("Authorization"))
		assert.Contains(t, k.dials, false)
	})
	t.Run("a redirect is not followed", func(t *testing.T) {
		k := newJobKit(t)
		u := k.member()
		k.started("up1")
		id := k.submit(u, videoJob)
		k.says(`{"state":"succeeded","seconds":5,"url":"` + k.a.URL + `/result"}`)
		k.a.Script(fake.Answer{Status: 302})
		k.tick(5 * time.Second)
		assert.Equal(t, "running", k.job(u, id)["state"])
		assert.Len(t, k.a.Asked(), 3)
		assert.Empty(t, k.rows())
	})
	t.Run("too large", func(t *testing.T) {
		k := newJobKit(t)
		u := k.member()
		k.started("up1")
		id := k.submit(u, videoJob)
		k.says(`{"state":"succeeded","seconds":5,"url":"` + k.a.URL + `/result"}`)
		k.says(string(make([]byte, 1<<20+1)))
		k.tick(5 * time.Second)
		j := k.once(u, id, "failed", videoHeld)
		assert.Equal(t, "result_too_large", j["error_code"])
		assert.Empty(t, k.listed("files/"))
	})
}

func TestJob_Facts(t *testing.T) {
	k := newJobKit(t)
	u, other := k.member(), k.member()
	k.started("up1")
	id := k.submit(u, videoJob)
	status, out := k.do(other, "GET", jobsPath+"/"+id, "")
	assert.Equal(t, 404, status, out)
	_, list := k.do(other, "GET", jobsPath, "")
	assert.Empty(t, list["jobs"])
	reader := k.key("huginn.jobs.read")
	assert.Equal(t, id, k.job(reader, id)["id"])
	_, list = k.do(reader, "GET", jobsPath, "")
	assert.Len(t, list["jobs"], 1)
}

func TestJob_GoesWithItsOwner(t *testing.T) {
	k := newJobKit(t)
	u := k.member()
	k.started("up1")
	id := k.submit(u, videoJob)
	owner := read(t, k.db, "SELECT user FROM huginn_job")[0]
	require.NoError(t, k.s.Deleted(t.Context(), queue.Message{Type: "heimdall.user.deleted", Data: []byte(`{"user":"` + owner + `"}`)}))
	k.says(`{"state":"queued"}`)
	k.says(`{}`)
	k.tick(time.Second)
	k.says(`{"state":"succeeded","seconds":5,"url":"` + k.a.URL + `/result"}`)
	k.tick(time.Minute)
	j := k.job(k.key("huginn.jobs.read"), id)
	assert.Nil(t, j["result_file"])
	assert.Empty(t, k.rows())
}

// Every copy of the jobs service is down for longer than a call's hold lives. The job runs at the provider all
// the same, so its amount stays held.
func TestJob_HoldOutlivesTheJobsService(t *testing.T) {
	k := newJobKit(t)
	k.started("up1")
	k.submit(k.member(), videoJob)
	k.clock.Add(time.Hour)
	require.NoError(t, (&metering.Service{Meter: k.meter, Clock: k.clock}).Reap(t.Context()))
	assert.Equal(t, meterkeys.Amounts{Held: videoHeld}, k.counted())
}

// The cache is emptied while a job runs. Its amount is held again, so that no ceiling is passed meanwhile.
func TestJob_HoldComesBackAfterTheCacheWasEmptied(t *testing.T) {
	k := newJobKit(t)
	u := k.member()
	k.started("up1")
	id := k.submit(u, videoJob)
	k.empty()
	require.NoError(t, k.s.Renew(t.Context()))
	assert.Equal(t, meterkeys.Amounts{Held: videoHeld}, k.counted())
	require.NoError(t, k.s.Renew(t.Context()))
	assert.Equal(t, meterkeys.Amounts{Held: videoHeld}, k.counted())
	k.says(`{"state":"succeeded","seconds":5}`)
	k.tick(5 * time.Second)
	k.once(u, id, "succeeded", videoHeld)
}

func jobGuard(stage string) domain.Guard {
	return domain.Guard{ID: "grd_1", Position: 1, Kind: "pattern", Stage: stage, Action: "refuse", StreamMode: "hold",
		OnError: "refuse", Enabled: true, Names: []string{}, Config: json.RawMessage(`{"detectors":[{"detector":"words","words":["boat"]}]}`)}
}

// A job's split counters hold its estimate while it runs, on the route chosen first, and end with what it
// cost on the route that ran it.
func TestJob_Split_CountersFollowTheCost(t *testing.T) {
	k := newJobKit(t, func(r *domain.Rows) { r.Models[0].Policy = "split" })
	served := func() map[string]int64 {
		out, err := k.s.Gateway.Health.Served(t.Context(), "mdl_v", 0)
		require.NoError(t, err)
		return out
	}
	u := k.member()
	k.a.Script(fake.Answer{Status: 429, Body: `{}`})
	k.b.Script(fake.Answer{Body: `{"id":"up1"}`})
	id := k.submit(u, videoJob)
	assert.EqualValues(t, videoHeld, served()["rte_va"]+served()["rte_vb"])
	k.b.Script(fake.Answer{Body: `{"state":"succeeded","seconds":4}`})
	k.tick(5 * time.Second)
	k.once(u, id, "succeeded", 400)
	k.tick(time.Minute)
	assert.Zero(t, served()["rte_va"])
	assert.EqualValues(t, 400, served()["rte_vb"])
}

// A job that moved on from the route chosen first and then did not start leaves the split counters as they were.
func TestJob_Split_MovedAndRefused_GivesTheEstimateBack(t *testing.T) {
	k := newJobKit(t, func(r *domain.Rows) { r.Models[0].Policy = "split" })
	k.a.Script(fake.Answer{Status: 429, Body: `{}`})
	k.b.Script(fake.Answer{Status: 400, Body: `{}`})
	status, out := k.do(k.member(), "POST", jobsPath, videoJob)
	require.Equal(t, 502, status, out)
	served, err := k.s.Gateway.Health.Served(t.Context(), "mdl_v", 0)
	require.NoError(t, err)
	assert.Zero(t, served["rte_va"])
	assert.Zero(t, served["rte_vb"])
}

// keyed starts a job under an Idempotency-Key.
func (k *jobKit) keyed(c who, key, body string) (int, map[string]any) {
	k.t.Helper()
	r := httptest.NewRequest("POST", jobsPath, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+c.token)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Idempotency-Key", key)
	w := httptest.NewRecorder()
	k.h.ServeHTTP(w, r)
	apitest.Answer(k.t, "POST", jobsPath, w.Code, w.Body.Bytes())
	var out map[string]any
	assert.NoError(k.t, json.Unmarshal(w.Body.Bytes(), &out))
	return w.Code, out
}

func TestJob_Repeat_GivesTheSameJob(t *testing.T) {
	k := newJobKit(t)
	u := k.member()
	k.started("up1")
	status, out := k.keyed(u, "one", videoJob)
	require.Equal(t, 202, status, out)
	id := out["id"].(string)

	status, out = k.keyed(u, "one", videoJob)
	require.Equal(t, 202, status, out)
	assert.Equal(t, id, out["id"])
	assert.Equal(t, meterkeys.Amounts{Held: videoHeld}, k.counted())

	status, out = k.keyed(u, "one", batchJob)
	require.Equal(t, 409, status, out)
	assert.Equal(t, "idempotency_conflict", out["error"].(map[string]any)["code"])
	for _, bad := range []string{"", "a b", strings.Repeat("x", 129)} {
		status, out = k.keyed(u, bad, videoJob)
		assert.Equal(t, 400, status, "%q %v", bad, out)
	}

	// Nothing of it is in the cache.
	k.empty()
	status, out = k.keyed(u, "one", videoJob)
	require.Equal(t, 202, status, out)
	assert.Equal(t, id, out["id"])
	assert.Len(t, k.a.Asked(), 1)

	k.started("up2")
	status, out = k.keyed(k.member(), "one", videoJob)
	require.Equal(t, 202, status, out)
	assert.NotEqual(t, id, out["id"])
	for _, upstream := range []string{"up3", "up4"} {
		k.started(upstream)
		k.submit(u, videoJob)
	}
	assert.Len(t, read(t, k.db, "SELECT id FROM huginn_job"), 4)
}

func TestJob_Repeat_AtTheSameTime(t *testing.T) {
	k := newJobKit(t)
	u := k.member()
	// Both have looked for the key and found nothing before either writes its row.
	var arrived atomic.Int32
	both := make(chan struct{})
	k.s.JobDays = func() int64 {
		if arrived.Add(1) == 2 {
			close(both)
		}
		<-both
		return 7
	}
	k.started("up1")
	var ids [2]any
	var wg sync.WaitGroup
	for i := range ids {
		wg.Go(func() {
			status, out := k.keyed(u, "one", videoJob)
			assert.Equal(t, 202, status, out)
			ids[i] = out["id"]
		})
	}
	wg.Wait()
	assert.Equal(t, ids[0], ids[1])
	assert.Len(t, k.a.Asked(), 1)
	assert.Len(t, read(t, k.db, "SELECT id FROM huginn_job"), 1)
	assert.Equal(t, meterkeys.Amounts{Held: videoHeld}, k.counted())
}

func TestJob_Repeat_AfterARefusalOrANextProvider(t *testing.T) {
	k := newJobKit(t)
	u := k.member()
	k.a.Script(fake.Answer{Status: 400, Body: `{}`})
	status, out := k.keyed(u, "one", videoJob)
	require.Equal(t, 502, status, out)

	k.a.Script(fake.Answer{Status: 429, Body: `{}`})
	k.b.Script(fake.Answer{Body: `{"id":"upb"}`})
	status, out = k.keyed(u, "one", videoJob)
	require.Equal(t, 202, status, out)
	id := out["id"].(string)
	status, out = k.keyed(u, "one", videoJob)
	require.Equal(t, 202, status, out)
	assert.Equal(t, id, out["id"])
	assert.Equal(t, "prv_b", out["provider"])
	assert.Len(t, k.a.Asked(), 2)
	assert.Len(t, k.b.Asked(), 1)
}

// The service stopped before the provider's answer was written: the job ends where it stands, and no second
// one is started.
func TestJob_Repeat_OfARowLeftAtTheStart(t *testing.T) {
	k := newJobKit(t)
	u := k.member()
	k.started("up1")
	status, out := k.keyed(u, "one", videoJob)
	require.Equal(t, 202, status, out)
	id := out["id"].(string)
	_, err := k.db.Exec(t.Context(), rq.Stmt{SQL: "UPDATE huginn_job SET step = 'starting', upstream_id = NULL, next_poll_at = 0"})
	require.NoError(t, err)

	status, out = k.keyed(u, "one", videoJob)
	require.Equal(t, 202, status, out)
	assert.Equal(t, id, out["id"])
	k.once(u, id, "failed", videoHeld)
	status, out = k.keyed(u, "one", videoJob)
	require.Equal(t, 202, status, out)
	assert.Equal(t, id, out["id"])
	assert.Equal(t, "failed", out["state"])
	assert.Len(t, k.a.Asked(), 1)
}
