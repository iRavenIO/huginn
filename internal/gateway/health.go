package gateway

import (
	"context"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/iRavenIO/odin/pkg/logx"

	"github.com/iRavenIO/huginn/internal/alerts"
	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/choose"
	"github.com/iRavenIO/huginn/internal/health"
)

// Without a health store every route is healthy and nothing is shared; the program has one with its cache.

// watch reads the health of every route into memory, so that no call waits for it.
func (g *Gateway) watch(ctx context.Context) {
	for g.Health != nil && ctx.Err() == nil {
		if index := g.Catalogue(); index != nil {
			if g.Health.Refresh(ctx, routesOf(index)) != nil && ctx.Err() == nil {
				logx.Event(ctx, "health.not_read", logx.ErrorKind("cache"))
			}
			g.reconcile(ctx, index)
		}
		select {
		case <-ctx.Done():
		case <-time.After(health.Every):
		}
	}
}

// shared fills in what choosing takes from the other copies.
func (c *call) shared(ctx context.Context, q *choose.Query) {
	q.Stream, q.Draw, q.Now = c.req.Stream, rand.Float64, c.g.Clock.Now()
	if c.trial != nil {
		q.Draw = c.trial.draw
	}
	h := c.g.Health
	if h == nil {
		return
	}
	q.State = h.State
	q.Probe = func(route string) bool {
		// What only asks, a try or the price of a request, takes no turn from the call that would test the route.
		if c.trial != nil || c.pricing {
			return h.MayProbe(ctx, route)
		}
		return h.Probe(ctx, route)
	}
	q.Served = func(id string, version int64) map[string]int64 {
		served, err := h.Served(ctx, id, version)
		if err != nil {
			logx.Event(ctx, "health.split_not_read", logx.ErrorKind("cache"))
		}
		return served
	}
}

// split adds credits to the counters a candidate's cost belongs to.
func (c *call) split(cand choose.Candidate, credits int64) {
	c.g.count(context.WithoutCancel(c.r.Context()), cand.Shares, credits)
}

func (g *Gateway) count(ctx context.Context, shares []choose.Share, credits int64) {
	if g.Health == nil || credits == 0 {
		return
	}
	for _, s := range shares {
		if g.Health.Add(ctx, s.ID, s.Version, s.Member, credits) != nil {
			logx.Event(ctx, "health.split_not_counted", logx.ErrorKind("cache"))
		}
	}
}

// fault is what a failed try told about its route; auth says that the provider refused its key.
func (c *call) fault(cand choose.Candidate, auth bool) {
	c.report(cand, health.Result{Auth: auth, FirstByte: -1, Total: -1})
}

// report takes in what a try told about its route, and says what changed by it.
func (c *call) report(cand choose.Candidate, r health.Result) {
	h := c.g.Health
	if h == nil {
		return
	}
	// The caller may be gone by now; what the try told stays true.
	ctx := context.WithoutCancel(c.r.Context())
	r.Probe = cand.Probe
	route, provider := cand.Route.ID, cand.Provider.ID
	change, err := h.Report(ctx, route, r)
	if err != nil {
		logx.Event(ctx, "health.not_reported", logx.ErrorKind("cache"))
		return
	}
	version := c.index.Catalogue.Version
	about := map[string]any{"route": route, "provider": provider, "model": cand.Model.ID}
	switch change {
	case health.Opened:
		c.g.healthAlerts.Raise(ctx, alerts.Route, route, version, about)
	case health.Closed:
		c.g.healthAlerts.Clear(ctx, alerts.Route, route, about)
		c.g.healthAlerts.Clear(ctx, alerts.Model, cand.Model.ID, map[string]any{"model": cand.Model.ID})
	}
	if change == health.Closed || change == health.AuthOK {
		c.g.healthAlerts.Clear(ctx, alerts.Provider, provider, map[string]any{"provider": provider})
	}
	if r.Auth {
		c.g.healthAlerts.Raise(ctx, alerts.Provider, provider, version, map[string]any{"provider": provider})
	}
	if change == health.Opened {
		c.g.noneLeft(ctx, c.index, cand.Model.ID)
	}
}

// live are the routes in use: the route, its model and its provider are switched on. By model and by provider.
func live(index *catalog.Index) (routes map[string]bool, models map[string][]string, providers map[string]bool) {
	routes, models, providers = map[string]bool{}, map[string][]string{}, map[string]bool{}
	for id, p := range index.ProviderByID {
		providers[id] = p.Enabled
	}
	for _, m := range index.Catalogue.Models {
		for _, r := range m.Routes {
			if m.Enabled && r.Enabled && providers[r.Provider] {
				routes[r.ID] = true
				models[m.ID] = append(models[m.ID], r.ID)
			}
		}
	}
	return routes, models, providers
}

// allOpen reads the routes now and tells whether every one is open.
func (g *Gateway) allOpen(ctx context.Context, routes []string) (open, known bool) {
	if g.Health.Refresh(ctx, routes) != nil {
		return false, false
	}
	return !slices.ContainsFunc(routes, func(r string) bool { return !g.Health.State(r).Open }), true
}

// noneLeft raises the alert of a model of which every route in use is open.
func (g *Gateway) noneLeft(ctx context.Context, index *catalog.Index, model string) {
	_, models, _ := live(index)
	if open, known := g.allOpen(ctx, models[model]); len(models[model]) > 0 && known && open {
		g.healthAlerts.Raise(ctx, alerts.Model, model, index.Catalogue.Version, map[string]any{"model": model})
	}
}

// reconcile clears the alerts of what is no longer in use, and that of a model which has a route again that
// is not open. The marks are in the cache, so a restart of every copy loses none. A copy whose catalogue is
// older than the one an alert was raised under leaves it alone.
func (g *Gateway) reconcile(ctx context.Context, index *catalog.Index) {
	if g.Health == nil {
		return
	}
	marks, err := g.Health.Marks(ctx)
	if err != nil {
		if ctx.Err() == nil {
			logx.Event(ctx, "health.marks_not_read", logx.ErrorKind("cache"))
		}
		return
	}
	routes, models, providers := live(index)
	for _, m := range marks {
		if index.Catalogue.Version < m.Version {
			continue
		}
		gone := false
		switch m.Kind {
		case "route":
			// What was known of it goes too, so that it can open and be told again when it comes back.
			gone = !routes[m.ID] && g.Health.Forget(ctx, m.ID) == nil
		case "provider":
			gone = !providers[m.ID]
		case "price":
			gone = !lacksPrice(index, m.ID)
		case "model":
			open, known := g.allOpen(ctx, models[m.ID])
			gone = len(models[m.ID]) == 0 || known && !open
		}
		if gone {
			what := m.Kind
			if what == alerts.Price {
				what = alerts.Model
			}
			g.healthAlerts.Clear(ctx, m.Kind, m.ID, map[string]any{what: m.ID})
		}
	}
}
