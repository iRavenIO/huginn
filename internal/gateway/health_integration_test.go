//go:build integration

package gateway

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/cache"

	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/driver/fake"
)

// alerts are the keys of the alerts published as raised, or as cleared.
func (h *harness) alerts(what string) []string {
	var out []string
	for _, m := range h.queue.Sent("odin.huginn.alert." + what) {
		var d struct{ Key string }
		require.NoError(h.t, json.Unmarshal(m.Data, &d))
		out = append(out, d.Key)
		for _, secret := range []string{"secret-", "127.0.0.1", "http"} {
			assert.NotContains(h.t, string(m.Data), secret)
		}
	}
	return out
}

// expire moves the end of a route's open time into the past, so that no test waits.
var expire = cache.NewScript("redis.call('HSET', KEYS[1], 'open_until', 0) return 0")

func (h *harness) refresh() {
	require.NoError(h.t, h.g.Health.Refresh(context.Background(), []string{"rte_a", "rte_b"}))
}

func (h *harness) status(t *testing.T) int {
	t.Helper()
	resp, _ := h.call(chat)
	return resp.StatusCode
}

var down = fake.Answer{Status: 500, Body: `{"error":{"message":"no"}}`}

const ok = `{"model":"up","choices":[{"message":{"content":"yo"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`

// Five failed calls open the breaker of a route; then it is left out, and said once.
func TestAlerts_RouteAndModel(t *testing.T) {
	h := newHarness(t, options{})
	for range 5 {
		h.a.Script(down)
		h.b.Script(fake.Answer{Body: ok})
		assert.Equal(t, 200, h.status(t))
	}
	h.refresh()
	assert.Equal(t, []string{"huginn.route.unhealthy.rte_a"}, h.alerts("raised"))
	h.b.Script(fake.Answer{Body: ok})
	assert.Equal(t, 200, h.status(t))
	assert.Len(t, h.a.Asked(), 5, "an open route is not asked")

	for range 5 {
		h.b.Script(down)
		assert.Equal(t, 502, h.status(t))
	}
	h.refresh()
	assert.Equal(t, []string{"huginn.route.unhealthy.rte_a", "huginn.route.unhealthy.rte_b",
		"huginn.model.unavailable.mdl_a"}, h.alerts("raised"))
	assert.Empty(t, h.alerts("cleared"))
	resp, _ := h.call(chat)
	assert.Equal(t, 503, resp.StatusCode)
	wait, err := strconv.Atoi(resp.Header.Get("Retry-After"))
	require.NoError(t, err)
	assert.Equal(t, "after", resp.Header.Get("Odin-Retry"))
	assert.Greater(t, wait, 1, "both routes are open for longer")

	// The time of the first route has passed: one call is let through, and closes it.
	_, err = h.cache.Run(t.Context(), expire, []string{"huginn:route:{rte_a}"})
	require.NoError(t, err)
	h.refresh()
	h.a.Script(fake.Answer{Body: ok})
	assert.Equal(t, 200, h.status(t))
	assert.Equal(t, []string{"huginn.route.unhealthy.rte_a", "huginn.model.unavailable.mdl_a"}, h.alerts("cleared"))
	assert.Len(t, h.alerts("raised"), 3)
}

// A refused key counts against the route, is said once, and is taken back when the key works again.
func TestAlerts_ProviderAuth(t *testing.T) {
	h := newHarness(t, options{})
	for range 2 {
		h.a.Script(fake.Answer{Status: 401, Body: `{}`})
		h.b.Script(fake.Answer{Body: ok})
		assert.Equal(t, 200, h.status(t))
	}
	h.a.Script(fake.Answer{Body: ok})
	assert.Equal(t, 200, h.status(t))
	assert.Equal(t, []string{"huginn.provider.auth.prv_a"}, h.alerts("raised"))
	assert.Equal(t, []string{"huginn.provider.auth.prv_a"}, h.alerts("cleared"))
}

// Only what tells something about the provider counts.
func TestBreaker_CallersFaultDoesNotCount(t *testing.T) {
	h := newHarness(t, options{})
	for range 8 {
		h.a.Script(fake.Answer{Status: 400, Body: `{"error":{"message":"bad"}}`})
		assert.Equal(t, 400, h.status(t))
	}
	h.refresh()
	assert.False(t, h.g.Health.State("rte_a").Open)
	assert.Zero(t, h.g.Health.State("rte_a").Calls)
}

// A stream that breaks after its first byte is a failure.
func TestBreaker_BrokenStreamCounts(t *testing.T) {
	h := newHarness(t, options{})
	for range 5 {
		h.a.Script(fake.Answer{Events: events("a"), Cut: true})
		resp := h.request(t.Context(), h.key, path, streamed)
		read(t, resp)
		h.refresh()
	}
	assert.True(t, h.g.Health.State("rte_a").Open)
}

// The split counters take the estimate of the route chosen first, and at the end what the call cost, by the
// route that served it.
func TestSplit_CountersFollowTheCost(t *testing.T) {
	h := newHarness(t, options{policy: "split"})
	h.a.Script(down)
	h.b.Script(fake.Answer{Body: ok})
	resp := h.request(t.Context(), h.key, path, chat)
	require.Equal(t, 200, resp.StatusCode, read(t, resp))
	h.once(1)
	served, err := h.g.Health.Served(t.Context(), "mdl_a", 0)
	require.NoError(t, err)
	assert.Zero(t, served["rte_a"])
	assert.EqualValues(t, 3, served["rte_b"])
}

func TestWish_PolicyChecked(t *testing.T) {
	h := newHarness(t, options{})
	key := h.apiKey(t, map[string]any{}, "huginn.call", "huginn.route.override")
	resp := h.request(t.Context(), key, path, chat, "Odin-Policy", "luck")
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode, read(t, resp))
}

// changed is the catalogue of a later version, edited.
func (h *harness) changed(edit func(*catalog.Index)) *catalog.Index {
	now := h.g.Catalogue()
	later := *now
	later.Catalogue.Version++
	later.Catalogue.Models = slices.Clone(now.Catalogue.Models)
	for i := range later.Catalogue.Models {
		later.Catalogue.Models[i].Routes = slices.Clone(later.Catalogue.Models[i].Routes)
	}
	later.ProviderByID = maps.Clone(now.ProviderByID)
	edit(&later)
	return &later
}

func (h *harness) fail(n int) {
	for range n {
		h.a.Script(down)
		h.b.Script(fake.Answer{Body: ok})
		assert.Equal(h.t, 200, h.status(h.t))
	}
}

// A thing that left the catalogue or was switched off takes its alert with it, told by one copy of two.
func TestAlerts_ClearedWhenTheThingGoes(t *testing.T) {
	for name, edit := range map[string]func(*catalog.Index){
		"route deleted":    func(i *catalog.Index) { i.Catalogue.Models[0].Routes = i.Catalogue.Models[0].Routes[1:] },
		"route off":        func(i *catalog.Index) { i.Catalogue.Models[0].Routes[0].Enabled = false },
		"provider off":     func(i *catalog.Index) { p := *i.ProviderByID["prv_a"]; p.Enabled = false; i.ProviderByID["prv_a"] = &p },
		"provider deleted": func(i *catalog.Index) { delete(i.ProviderByID, "prv_a") },
		"model off":        func(i *catalog.Index) { i.Catalogue.Models[0].Enabled = false },
		"model deleted":    func(i *catalog.Index) { i.Catalogue.Models = nil },
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, options{})
			other := New(h.g.Config)
			h.a.Script(fake.Answer{Status: 401, Body: `{}`})
			h.b.Script(fake.Answer{Body: ok})
			assert.Equal(t, 200, h.status(t))
			h.fail(4)
			require.Len(t, h.alerts("raised"), 2)
			h.g.reconcile(t.Context(), h.g.Catalogue())
			assert.Empty(t, h.alerts("cleared"), "nothing has gone")

			later := h.changed(edit)
			h.g.reconcile(t.Context(), later)
			other.reconcile(t.Context(), later)
			want := []string{"huginn.route.unhealthy.rte_a"}
			if name != "route deleted" && name != "route off" && name != "model off" && name != "model deleted" {
				want = append(want, "huginn.provider.auth.prv_a")
			}
			assert.ElementsMatch(t, want, h.alerts("cleared"))
		})
	}
}

// A route added beside the failing ones makes the model available again.
func TestAlerts_ModelClearedByAHealthyRoute(t *testing.T) {
	h := newHarness(t, options{})
	h.fail(5)
	for range 5 {
		h.b.Script(down)
		assert.Equal(t, 502, h.status(t))
	}
	later := h.changed(func(i *catalog.Index) {
		added := i.Catalogue.Models[0].Routes[1]
		added.ID = "rte_c"
		i.Catalogue.Models[0].Routes = append(i.Catalogue.Models[0].Routes, added)
	})
	h.g.reconcile(t.Context(), later)
	assert.Equal(t, []string{"huginn.model.unavailable.mdl_a"}, h.alerts("cleared"))
}

// A copy that has an older catalogue than the one an alert was raised under leaves it alone.
func TestAlerts_AnOlderCopyClearsNothing(t *testing.T) {
	h := newHarness(t, options{})
	h.fail(5)
	older := h.changed(func(i *catalog.Index) { i.Catalogue.Version -= 2; i.Catalogue.Models = nil })
	h.g.reconcile(t.Context(), older)
	assert.Empty(t, h.alerts("cleared"))
}

// What the queue would not take is told later, a raise and a clear alike, and never after it stopped being true.
func TestAlerts_QueueRefuses(t *testing.T) {
	h := newHarness(t, options{})
	h.fail(4)
	h.queue.SetDown(true)
	h.fail(1)
	h.queue.SetDown(false)
	assert.Empty(t, h.alerts("raised"))
	h.g.sayAlerts()
	h.g.sayAlerts()
	assert.Equal(t, []string{"huginn.route.unhealthy.rte_a"}, h.alerts("raised"))

	h.queue.SetDown(true)
	h.g.reconcile(t.Context(), h.changed(func(i *catalog.Index) { i.Catalogue.Models = nil }))
	h.queue.SetDown(false)
	h.g.sayAlerts()
	assert.Equal(t, []string{"huginn.route.unhealthy.rte_a"}, h.alerts("cleared"))
}
