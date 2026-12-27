package pastcalls

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/credential"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/guards"
)

// judge stands for the model of a guard: each request costs most.
type judge struct {
	mu    sync.Mutex
	most  int64
	texts []string
	takes time.Duration
	asked chan struct{} // closed at the first request
	once  sync.Once
	wait  chan struct{} // nothing is answered before this closes
}

func (j *judge) Most() int64 { return j.most }

func (j *judge) Ask(_ context.Context, text string, under *guards.Cap) (bool, string, error) {
	if !under.Count() {
		return false, "", guards.ErrRequests
	}
	if !under.Raise(0, j.most) {
		under.Done(0, 0, false)
		return false, "", guards.ErrCeiling
	}
	defer under.Done(j.most, j.most, true)
	j.mu.Lock()
	defer j.mu.Unlock()
	j.texts = append(j.texts, text)
	time.Sleep(j.takes)
	if j.asked != nil {
		j.once.Do(func() { close(j.asked) })
	}
	if j.wait != nil {
		<-j.wait
	}
	return !strings.Contains(text, "@"), "address", nil
}

// Without a ceiling the person is told the most the try can cost and no model is asked; with one it is asked,
// never past it, and no text comes back.
func TestPast_ModelGuard_UnderACeiling(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", private), call("c2", "nothing"))
	b.saga.keep("two", call("c3", private))
	j := &judge{most: 10}
	var by []string
	b.service.Models = func(_ context.Context, m credential.Caller, g guards.Guard) (guards.Asked, error) {
		by = append(by, m.User)
		assert.Equal(t, "chat", g.Model.Name)
		return j, nil
	}
	body := func(more string) string {
		return `{"guard":{"title":"m","kind":"model","stage":"input","action":"refuse","names":[],
			"config":{"name":"chat","instruction":"judge it","send":"all_messages"}},"limit":5` + more + `}`
	}
	out := b.ok(guardsPath, body(""))
	assert.Equal(t, map[string]any{"most_credits": 50.0, "ceiling_credits": 0.0, "spent_credits": 0.0, "asked": 0.0}, out["cost"])
	assert.Equal(t, map[string]any{"model_guard": 3.0}, skipped(out))
	assert.Empty(t, j.texts)

	out = b.ok(guardsPath, body(yes(1000)))
	assert.Equal(t, map[string]any{"most_credits": 50.0, "ceiling_credits": 50.0, "spent_credits": 30.0, "asked": 3.0}, out["cost"])
	assert.Equal(t, 3.0, out["tried"])
	assert.Equal(t, 2.0, would(t, out)["refuse"])
	assert.Nil(t, out["stopped"])
	assert.Len(t, j.texts, 3)

	out = b.ok(guardsPath, body(yes(25)))
	assert.Equal(t, map[string]any{"most_credits": 50.0, "ceiling_credits": 25.0, "spent_credits": 20.0, "asked": 2.0}, out["cost"])
	assert.Equal(t, map[string]any{"ceiling": 1.0}, skipped(out))
	assert.Equal(t, "ceiling", out["stopped"])
	require.Len(t, by, 3)
	assert.NotEmpty(t, by[0])

	b.refused(400, "invalid_request", b.owner, guardsPath, body(`,"ceiling_credits":0`))
}

// A mask that stands before the guard hides what it finds before anything goes to the guard's model, also in the
// calls from before it was switched on.
func TestPast_ModelGuard_MaskBeforeIt(t *testing.T) {
	b := newBench(t)
	b.store.rows.Guards = []domain.Guard{{ID: "grd_01haaaaaaaaaaaaaaaaaaaaaaa", Position: 1, Title: "hide", Kind: "pattern", Stage: "input",
		Action: "mask", StreamMode: "hold", OnError: "refuse", Enabled: true, Names: []string{},
		Config: json.RawMessage(`{"detectors":[{"detector":"email"}]}`)}}
	b.saga.keep("one", call("c1", private))
	j := &judge{most: 10}
	b.service.Models = func(context.Context, credential.Caller, guards.Guard) (guards.Asked, error) { return j, nil }
	out := b.ok(guardsPath, `{"guard":{"title":"m","kind":"model","stage":"input","action":"refuse","names":[],
		"config":{"name":"chat","instruction":"judge it","send":"all_messages"}}`+yes(1000)+`}`)
	assert.Equal(t, 1.0, out["tried"])
	require.Len(t, j.texts, 1)
	assert.NotContains(t, j.texts[0], private)
}

// One trace may hold more calls than the try may send requests: that is said for what it is, not as the ceiling.
func TestPast_ModelGuard_MostRequests(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "a"), call("c2", "b"), call("c3", "c"))
	j := &judge{most: 10}
	b.service.Models = func(context.Context, credential.Caller, guards.Guard) (guards.Asked, error) { return j, nil }
	out := b.ok(guardsPath, `{"guard":{"title":"m","kind":"model","stage":"input","action":"refuse","names":[],
		"config":{"name":"chat","instruction":"judge it","send":"all_messages"}},"limit":1`+yes(1000)+`}`)
	assert.Equal(t, "requests", out["stopped"])
	assert.Equal(t, map[string]any{"requests": 2.0}, skipped(out))
}

// Once a request was paid for, a try that fails answers with what was done and what it cost.
func TestPast_ModelGuard_FailsAfterAsking(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "a"))
	b.saga.keep("two", call("c2", "b"))
	j := &judge{most: 10, asked: make(chan struct{})}
	b.saga.answers(func(w http.ResponseWriter, r *http.Request) bool {
		if !strings.HasSuffix(r.URL.Path, "/traces/two") {
			return false
		}
		<-j.asked
		w.WriteHeader(500)
		return true
	})
	b.service.Models = func(context.Context, credential.Caller, guards.Guard) (guards.Asked, error) { return j, nil }
	out := b.ok(guardsPath, modelBody(yes(1000)))
	assert.Equal(t, "failed", out["stopped"])
	assert.Equal(t, 10.0, out["cost"].(map[string]any)["spent_credits"])
	sent := b.queue.Sent(Read)
	require.NotEmpty(t, sent)
	assert.Contains(t, string(sent[0].Data), `"ceiling_credits":1000`)
	assert.Contains(t, string(sent[0].Data), `"model_name":"`+namChat+`"`)
}

// A request is not begun when less time is left than the slowest one took: what was not reached is counted, and
// nothing that was paid for is thrown away.
func TestPast_ModelGuard_SlowModel(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "a"), call("c2", "b"), call("c3", "c"), call("c4", "d"))
	j := &judge{most: 10, takes: 300 * time.Millisecond}
	b.service.bound = func(ctx context.Context) (context.Context, context.CancelFunc) {
		return context.WithTimeoutCause(ctx, 750*time.Millisecond, errTime)
	}
	b.service.Models = func(context.Context, credential.Caller, guards.Guard) (guards.Asked, error) { return j, nil }
	out := b.ok(guardsPath, modelBody(yes(1000)))
	assert.Equal(t, 2.0, out["tried"])
	assert.Equal(t, map[string]any{"time": 2.0}, skipped(out))
	assert.Equal(t, "time", out["stopped"])
}

var marks atomic.Int64

func yes(ceiling int) string {
	return fmt.Sprintf(`,"ceiling_credits":%d,"confirmation":"mark-000000000000-%d"`, ceiling, marks.Add(1))
}

func modelBody(more string) string {
	return `{"guard":{"title":"m","kind":"model","stage":"input","action":"refuse","names":[],
		"config":{"name":"chat","instruction":"judge it","send":"all_messages"}}` + more + `}`
}

// One yes is spent once, and one try with a ceiling runs at a time for a member.
func TestPast_ModelGuard_OneYes(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "a"))
	release := make(chan struct{})
	j := &judge{most: 10, asked: make(chan struct{}), wait: release}
	b.service.Models = func(context.Context, credential.Caller, guards.Guard) (guards.Asked, error) { return j, nil }
	b.refused(400, "invalid_request", b.owner, guardsPath, modelBody(`,"ceiling_credits":100`))
	first := modelBody(yes(100))
	done := make(chan map[string]any)
	go func() { done <- b.ok(guardsPath, first) }()
	<-j.asked
	e := b.refused(409, "idempotency_conflict", b.owner, guardsPath, modelBody(yes(100)))
	assert.Equal(t, "in_progress", e["details"].(map[string]any)["reason"])
	close(release)
	<-done
	e = b.refused(409, "idempotency_conflict", b.owner, guardsPath, first)
	assert.Equal(t, "used", e["details"].(map[string]any)["reason"])
	assert.Len(t, j.texts, 1)
}

// A model that costs nothing was still asked: a failure after it answers with what was done.
func TestPast_ModelGuard_FreeAndFails(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "a"), call("c2", "b"))
	b.saga.keep("two", call("c3", "c"))
	j := &judge{most: 0, asked: make(chan struct{})}
	b.saga.answers(func(w http.ResponseWriter, r *http.Request) bool {
		if !strings.HasSuffix(r.URL.Path, "/traces/two") {
			return false
		}
		<-j.asked
		w.WriteHeader(500)
		return true
	})
	b.service.Models = func(context.Context, credential.Caller, guards.Guard) (guards.Asked, error) { return j, nil }
	out := b.ok(guardsPath, modelBody(yes(1000)))
	assert.Equal(t, "failed", out["stopped"])
	assert.Equal(t, 2.0, out["cost"].(map[string]any)["asked"])
}

// Saga says that the member may no longer read, after requests were paid for: 403 with their cost, and no result.
func TestPast_ModelGuard_ForbiddenAfterAsking(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "a"))
	b.saga.keep("two", call("c2", "b"))
	j := &judge{most: 10, asked: make(chan struct{})}
	b.saga.answers(func(w http.ResponseWriter, r *http.Request) bool {
		if !strings.HasSuffix(r.URL.Path, "/traces/two") {
			return false
		}
		<-j.asked
		w.WriteHeader(403)
		return true
	})
	b.service.Models = func(context.Context, credential.Caller, guards.Guard) (guards.Asked, error) { return j, nil }
	e := b.refused(403, "forbidden", b.owner, guardsPath, modelBody(yes(1000)))
	details := e["details"].(map[string]any)
	assert.Equal(t, 10.0, details["cost"].(map[string]any)["spent_credits"])
	assert.NotContains(t, details, "calls")
}
