//go:build integration

package app

// One test for each row of the table "Limits and failure". Each takes a store or a
// provider away from programs that run, and gives it back without starting anything again.

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/cache"

	"github.com/iRavenIO/huginn/internal/driver/fake"
	"github.com/iRavenIO/huginn/internal/meterkeys"
)

// working is an installation in which a call has been answered.
func working(t *testing.T) (e *estate, panel, meter, gateway *proc) {
	t.Helper()
	e = newEstate(t)
	panel = e.run("catalog")
	e.catalogued(panel)
	meter = e.run("meter")
	gateway = e.run("gateway")
	e.served(gateway)
	e.balanced(1, chatCost)
	return e, panel, meter, gateway
}

// studio makes the film provider answer for a video: the job runs until ready is set.
func (e *estate) studio() (ready *atomic.Bool) {
	ready = new(atomic.Bool)
	e.film.Otherwise(func(a fake.Asked) fake.Answer {
		switch {
		case a.Method == "POST":
			return fake.Answer{Body: `{"task_id":"t1"}`}
		case strings.HasSuffix(a.Path, "/v.mp4"):
			return fake.Answer{Body: "the film"}
		case ready.Load():
			return fake.Answer{Body: `{"task":{"status":"succeeded","content":{"url":"` + e.film.URL +
				`/v.mp4"},"usage":{"output_seconds":5}}}`}
		}
		return fake.Answer{Body: `{"task":{"status":"running"}}`}
	})
	return ready
}

func (e *estate) submit(j *proc) (int, map[string]any) {
	return send(e.key, "POST", j.public, "/huginn/v1/jobs", clipJob)
}

func (e *estate) state(j *proc, id any) any {
	_, out := send(e.key, "GET", j.public, "/huginn/v1/jobs/"+id.(string), "")
	return out["state"]
}

// started is how many jobs the film provider was asked to start.
func (e *estate) started() (n int) {
	for _, a := range e.film.Asked() {
		if a.Method == "POST" {
			n++
		}
	}
	return n
}

func isReady(p *proc) bool {
	resp, err := http.Get("http://" + p.internal + "/readyz")
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// staysReady looks after the program has checked its stores again, twice.
func staysReady(t *testing.T, ps ...*proc) {
	t.Helper()
	<-time.After(2*checkEvery + 3*time.Second)
	for _, p := range ps {
		assert.True(t, isReady(p), "%s left the entry, so no caller would reach it", p.name)
	}
}

func TestRow_TheCacheDoesNotAnswer(t *testing.T) {
	e, _, _, gateway := working(t)
	jobs := e.run("jobs")
	e.studio()
	asked := len(e.chat.Asked())

	for _, fail := range []func(){e.cache.Stall, e.cache.Cut} {
		fail()
		status, code := e.call(gateway)
		assert.Equal(t, 503, status)
		assert.Equal(t, "cache_unavailable", code) // the caller cannot even be checked
		status, out := e.submit(jobs)
		assert.Equal(t, 503, status)
		assert.Equal(t, "cache_unavailable", errorOf(out))
		e.cache.Mend()
		e.served(gateway)
		asked++
		require.Equal(t, asked, len(e.chat.Asked()), "nothing ran unreserved")
	}
	assert.Zero(t, e.started())
	e.balanced(3, 3*chatCost)
	e.cache.Cut()
	staysReady(t, gateway, jobs) // they answer for themselves
	e.cache.Mend()

	// The cache goes while a call is at the provider: it is settled when the cache is back, once.
	e.chatDoor.Stall()
	answered := make(chan int, 1)
	go func() { status, _ := e.call(gateway); answered <- status }()
	until(t, func() bool { return e.counted().Held > 0 })
	e.cache.Cut()
	e.chatDoor.Mend()
	assert.Equal(t, 200, <-answered)
	assert.Positive(t, e.counted().Held, "its amount stays held meanwhile")
	e.cache.Mend()
	e.balanced(4, 4*chatCost)
}

func TestRow_TheCacheWasEmptied(t *testing.T) {
	e, _, meter, gateway := working(t)
	var mu sync.Mutex
	alerts := map[string]bool{}
	nc, err := nats.Connect(e.stack.Var("ODIN_QUEUE_URL"))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	_, err = nc.Subscribe(">", func(m *nats.Msg) {
		if strings.Contains(string(m.Data), e.issuer.Tenant) && strings.Contains(string(m.Data), "huginn.meter.rebuilding") {
			mu.Lock()
			defer mu.Unlock()
			alerts[m.Subject[strings.LastIndex(m.Subject, ".")+1:]] = true
		}
	})
	require.NoError(t, err)
	require.NoError(t, nc.Flush())
	raised := func(what string) func() bool {
		return func() bool { mu.Lock(); defer mu.Unlock(); return alerts[what] }
	}

	// While the trace store does not answer, the counters cannot be rebuilt.
	e.trace.Cut()
	e.empty()
	until(t, raised("raised"))
	asked := len(e.chat.Asked())
	status, code := e.call(gateway)
	assert.Equal(t, 503, status)
	assert.Equal(t, "meter_unavailable", code)
	assert.Equal(t, asked, len(e.chat.Asked()))

	e.trace.Mend()
	e.served(gateway)
	until(t, raised("cleared"))
	e.balanced(2, 2*chatCost) // what was used before the loss is counted again, once
	_ = meter
}

// empty takes away what Huginn keeps in the cache about money, and the catalogue.
func (e *estate) empty() {
	e.t.Helper()
	keys := cache.NewScript("local out = redis.call('KEYS', 'huginn:{*') return out")
	v, err := e.store.Run(context.Background(), keys, nil)
	require.NoError(e.t, err)
	for _, k := range v.([]any) {
		require.NoError(e.t, e.store.Del(context.Background(), k.(string)))
	}
}

func TestRow_RqliteHasNoLeader(t *testing.T) {
	e, panel, meter, gateway := working(t)
	jobs := e.run("jobs")
	ready := e.studio()
	status, job := e.submit(jobs)
	require.Equal(t, 202, status, job)

	e.rqlite.Cut()
	// Calls go on with the present catalogue.
	status, code := e.call(gateway)
	require.Equal(t, 200, status, code)
	status, out := send(e.owner, "POST", panel.public, admin+"names", `{"name":"other","models":[]}`)
	assert.Equal(t, 503, status)
	assert.Equal(t, "store_unavailable", errorOf(out))
	// A job cannot be kept, so none is started, and nothing stays held for it.
	ready.Store(true)
	status, out = e.submit(jobs)
	assert.Equal(t, 503, status, out)
	assert.Equal(t, 1, e.started())
	assert.Equal(t, int64(clipCost), e.counted().Held, "the job that runs")
	staysReady(t, gateway)

	e.rqlite.Mend()
	until(t, func() bool { return e.state(jobs, job["id"]) == "succeeded" })
	e.balanced(4, 2*chatCost+clipCost) // the refused job has a record that costs nothing
	until(t, func() bool {
		status, _ := send(e.owner, "POST", panel.public, admin+"models",
			`{"slug":"later","doors":["openai_chat"],"context_tokens":10,"output_tokens":1}`)
		return status == 201
	})
	_ = meter
}

func TestRow_TheKeyServiceIsDown(t *testing.T) {
	e, panel, _, gateway := working(t)
	e.keys.Cut()

	status, code := e.call(gateway)
	require.Equal(t, 200, status, code)
	// A change of the catalogue reaches a running gateway: it holds the secrets already.
	e.made(panel, "models", `{"slug":"spare-model","doors":["openai_chat"],"context_tokens":10,"output_tokens":1}`)
	status, out := send(e.owner, "POST", panel.public, admin+"providers",
		`{"driver":"openai","name":"new","base_url":"`+e.spare.URL+`","secret":"sk-new"}`)
	assert.Equal(t, 503, status)
	assert.Equal(t, "key_service_unavailable", errorOf(out))

	late := e.begin("gateway")
	late.wait("catalogue.not_loaded")
	assert.False(t, isReady(late))
	asked := len(e.chat.Asked())
	status, _ = e.call(late)
	assert.NotEqual(t, 200, status)
	assert.Equal(t, asked, len(e.chat.Asked()))

	e.keys.Mend()
	late.wait(`"service.ready"`)
	e.served(late)
	e.made(panel, "providers", `{"driver":"openai","name":"new","base_url":"`+e.spare.URL+`","secret":"sk-new"}`)
	e.balanced(3, 3*chatCost)
	late.stop()
}

func TestRow_TheQueueIsDown(t *testing.T) {
	e, _, _, gateway := working(t)
	jobs := e.run("jobs")
	ready := e.studio()
	e.queue.Cut()

	for range 3 {
		status, code := e.call(gateway)
		require.Equal(t, 200, status, code)
	}
	status, job := e.submit(jobs)
	require.Equal(t, 202, status, job)
	ready.Store(true)
	until(t, func() bool { return e.state(jobs, job["id"]) == "succeeded" })
	// Counted at once; only the records wait.
	assert.Equal(t, meterkeys.Amounts{Settled: 4*chatCost + clipCost}, e.counted())
	n, _ := e.recorded()
	assert.Equal(t, 1, n)
	staysReady(t, gateway, jobs)

	e.queue.Mend()
	e.balanced(5, 4*chatCost+clipCost)
}

func TestRow_ClickHouseIsDown(t *testing.T) {
	e, _, meter, gateway := working(t)
	e.trace.Cut()

	for range 3 {
		status, code := e.call(gateway)
		require.Equal(t, 200, status, code)
	}
	assert.Equal(t, meterkeys.Amounts{Settled: 4 * chatCost}, e.counted())
	meter.wait("meter.usage_not_written")
	status, out := send(e.owner, "GET", meter.public, "/huginn/v1/usage?group_by=model", "")
	assert.Equal(t, 503, status, out)
	assert.Equal(t, "store_unavailable", errorOf(out))
	assert.True(t, isReady(gateway))

	e.trace.Mend()
	e.balanced(4, 4*chatCost)
	status, out = send(e.owner, "GET", meter.public, "/huginn/v1/usage?group_by=model", "")
	assert.Equal(t, 200, status, out)
}

// A provider that takes no connection has surely done nothing, so those tries cost nothing. One that takes a
// request and then breaks off may have worked, so each such try costs the estimate of its input.
func TestRow_AProviderIsDown(t *testing.T) {
	e, panel, _, gateway := working(t)
	e.chatDoor.Refuse()
	asked := len(e.spare.Asked())

	for range 7 {
		status, code := e.call(gateway)
		require.Equal(t, 200, status, code)
	}
	assert.Equal(t, asked+7, len(e.spare.Asked()))
	health := func() string {
		status, out := send(e.owner, "GET", panel.public, admin+"health", "")
		require.Equal(t, 200, status, out)
		b, err := json.Marshal(out)
		require.NoError(t, err)
		return string(b)
	}
	assert.Contains(t, health(), `"open"`)
	e.balanced(8, 8*chatCost)

	// The provider is back: its breaker lets one call through after half a minute.
	e.chatDoor.Reopen(t)
	before, calls := len(e.chat.Asked()), 8
	until(t, func() bool {
		status, code := e.call(gateway)
		require.Equal(t, 200, status, code)
		calls++
		<-time.After(time.Second)
		return len(e.chat.Asked()) > before
	})
	e.balanced(calls, int64(calls)*chatCost)

	// Now it takes the request and breaks off.
	e.chatDoor.Cut()
	status, code := e.call(gateway)
	require.Equal(t, 200, status, code)
	const lostTry = 21 // the input estimate of this call, at one credit a token
	e.balanced(calls+1, int64(calls+1)*chatCost+2*lostTry)
}

func TestRow_TheObjectStoreIsAway(t *testing.T) {
	e, _, _, gateway := working(t)
	jobs := e.run("jobs")
	ready := e.studio()
	status, job := e.submit(jobs)
	require.Equal(t, 202, status, job)

	e.objects.Cut()
	ready.Store(true)
	jobs.wait("job.result_waits")
	assert.Equal(t, "running", e.state(jobs, job["id"]), "no job is said to have ended well without its file")
	assert.Equal(t, meterkeys.Amounts{Settled: chatCost, Held: clipCost}, e.counted())
	status, code := e.call(gateway)
	require.Equal(t, 200, status, code)

	e.objects.Mend()
	until(t, func() bool { return e.state(jobs, job["id"]) == "succeeded" })
	e.balanced(3, 2*chatCost+clipCost)
}

// What a stopping gateway cannot send it parks in the cache, and another publishes it: nothing is lost.
func TestRow_AGatewayStopsWhileTheQueueIsDown(t *testing.T) {
	e, _, _, gateway := working(t)
	e.queue.Cut()
	for range 2 {
		status, code := e.call(gateway)
		require.Equal(t, 200, status, code)
	}

	log := gateway.stop()
	assert.Contains(t, log, `"msg":"gateway.records_parked","service":"gateway","count":2`)
	assert.NotContains(t, log, "records_lost")
	assert.Equal(t, meterkeys.Amounts{Settled: 3 * chatCost}, e.counted())
	n, _ := e.recorded()
	assert.Equal(t, 1, n)

	e.queue.Mend()
	next := e.run("gateway")
	e.balanced(3, 3*chatCost)
	next.stop()
}
