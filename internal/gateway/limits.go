package gateway

// The limits a minute and of calls at once, and the alerts that the settlement and the choosing call for.

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/logx"

	"github.com/iRavenIO/huginn/internal/alerts"
	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/choose"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/meterkeys"
)

// subjects are whose limits a call counts against: the installation, its user and its key. A user or key
// without a row of its own has the default's.
func (c *call) subjects() []meterkeys.Subject {
	of := func(kind, id, rowKind, rowID, fallback string) meterkeys.Subject {
		s := meterkeys.Subject{Kind: kind, ID: id}
		rows := c.index.Catalogue.Limits
		find := func(kind, id string) *domain.Limit {
			if i := slices.IndexFunc(rows, func(l domain.Limit) bool { return l.SubjectKind == kind && l.SubjectID == id }); i >= 0 {
				return &rows[i]
			}
			return nil
		}
		row := find(rowKind, rowID)
		if row == nil && fallback != "" {
			row = find(fallback, "")
		}
		if row != nil {
			s.RPM, s.TPM, s.Concurrent = row.RPM, row.TPM, row.Concurrent
		}
		return s
	}
	out := []meterkeys.Subject{of(meterkeys.KindInstallation, "-", "installation", "", "")}
	// An installation key names no user; any other value than a user's id is not one.
	if u := c.caller.User; strings.HasPrefix(u, "usr_") {
		out = append(out, of(meterkeys.KindUser, u, "user", u, "user_default"))
	}
	if k := c.caller.Key; k != "" {
		out = append(out, of(meterkeys.KindKey, k, "key", k, "key_default"))
	}
	return out
}

// seconds rounds a wait up to whole seconds, at least one.
func seconds(d time.Duration) int { return int(max((d+time.Second-1)/time.Second, 1)) }

// rate is step 3: requests and tokens a minute and calls at once. A call that cannot be counted does not run.
func (c *call) rate() error {
	// A caller that leaves now must not be counted without anybody knowing it.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(c.r.Context()), cacheLimit)
	defer cancel()
	var t *meterkeys.Ticket
	var err error
	subjects, end := c.subjects(), c.g.Clock.Now().Add(meterkeys.OpenLease)
	if c.trial != nil {
		c.trial.subjects = subjects
		err = c.g.Meter.MayAdmit(ctx, subjects, c.id, c.est.InputToken, end)
	} else {
		t, err = c.g.Meter.Admit(ctx, subjects, c.id, c.est.InputToken, end)
	}
	var limited *meterkeys.Limited
	switch {
	case errors.As(err, &limited):
		return errs.New("rate_limited", map[string]any{"subject_kind": limited.SubjectKind, "limit": limited.Limit,
			"retry_after": seconds(limited.RetryAfter)})
	case err != nil:
		logx.Event(ctx, "call.meter_unavailable", logx.ErrorKind("meter"))
		return errs.New("meter_unavailable")
	case t == nil:
		return nil // a try counts nothing, so nothing is to be given back
	}
	c.ticket = t
	c.g.mu.Lock()
	c.g.tickets[t] = struct{}{}
	c.g.mu.Unlock()
	return nil
}

// release takes the call out of those in flight and counts its output. It runs on every way out. If the cache
// does not answer, the lease of the call ends by itself.
func (c *call) release() {
	if c.ticket == nil {
		return
	}
	c.g.mu.Lock()
	delete(c.g.tickets, c.ticket)
	c.g.mu.Unlock()
	ctx, cancel := context.WithTimeout(c.g.base(), cacheLimit)
	defer cancel()
	out := max(0, min(c.usage.OutputToken, meterkeys.MaxAmount)) + max(0, min(c.usage.ReasoningToken, meterkeys.MaxAmount))
	if err := c.ticket.Finish(ctx, min(out+c.judged, meterkeys.MaxAmount)); err != nil {
		logx.Event(ctx, "call.rate_not_counted", logx.ErrorKind("cache"))
	}
}

// renewTickets keeps the calls of this copy among those in flight.
func (g *Gateway) renewTickets(ctx context.Context) {
	g.mu.Lock()
	tickets := make([]*meterkeys.Ticket, 0, len(g.tickets))
	for t := range g.tickets {
		tickets = append(tickets, t)
	}
	g.mu.Unlock()
	for _, t := range tickets {
		bounded, cancel := context.WithTimeout(ctx, cacheLimit)
		err := t.Renew(bounded, meterkeys.OpenLease)
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				logx.Event(ctx, "gateway.calls_not_renewed", logx.ErrorKind("cache"))
			}
			return
		}
	}
}

func providerLimit(p *domain.Provider) meterkeys.ProviderLimit {
	return meterkeys.ProviderLimit{ID: p.ID, RPM: p.RPM, TPM: p.TPM}
}

// room tells choosing whether a provider could take the call. It counts nothing; when the cache does not
// answer, the count before the request decides.
func (c *call) room(ctx context.Context) func(*domain.Provider) bool {
	known := map[string]bool{}
	return func(p *domain.Provider) bool {
		// What is never sent takes nothing from a limit, so every provider has room for it.
		if c.pricing {
			return true
		}
		if ok, seen := known[p.ID]; seen {
			return ok
		}
		bounded, cancel := context.WithTimeout(ctx, cacheLimit)
		defer cancel()
		ok, after, err := c.g.Meter.Room(bounded, providerLimit(p), c.est.InputToken)
		ok = ok || err != nil
		if !ok {
			c.busy(after)
		}
		known[p.ID] = ok
		return ok
	}
}

// busy remembers the shortest wait after which a provider has room again.
func (c *call) busy(after time.Duration) {
	if s := seconds(after); c.wait == 0 || s < c.wait {
		c.wait = s
	}
}

// noRoom is the answer when every candidate is left out only for its provider's limits.
func (c *call) noRoom() *errs.Error {
	return errs.New("model_unavailable", map[string]any{"retry_after": max(c.wait, 1)})
}

// take counts one request at the candidate's provider before it is sent. No slot and no error with full set
// means that the provider has no room.
func (c *call) take(ctx context.Context, cand choose.Candidate) (slot *meterkeys.Slot, full bool, err error) {
	bounded, cancel := context.WithTimeout(context.WithoutCancel(ctx), cacheLimit)
	defer cancel()
	slot, err = c.g.Meter.Take(bounded, providerLimit(cand.Provider), c.est.InputToken)
	var busy *meterkeys.Busy
	switch {
	case errors.As(err, &busy):
		c.busy(busy.RetryAfter)
		return nil, true, nil
	case err != nil:
		logx.Event(ctx, "call.meter_unavailable", logx.ErrorKind("meter"))
		return nil, false, errs.New("meter_unavailable")
	}
	return slot, false, nil
}

// unsent gives back the count of a request that did not leave.
func (c *call) unsent(slot *meterkeys.Slot) {
	ctx, cancel := context.WithTimeout(c.g.base(), cacheLimit)
	defer cancel()
	if err := slot.Cancel(ctx); err != nil {
		logx.Event(ctx, "call.rate_not_counted", logx.ErrorKind("cache"))
	}
}

// spendSlot puts what the provider really used in place of the estimate it was counted with.
func (c *call) spendSlot(slot *meterkeys.Slot, u driver.Usage) {
	var used int64
	input := []int64{u.InputToken, u.CachedInputToken, u.CacheWriteToken}
	for _, n := range append(input, u.OutputToken, u.ReasoningToken) {
		used = min(used+max(0, min(n, meterkeys.MaxAmount)), meterkeys.MaxAmount)
	}
	// An estimated usage may know the output only.
	if u.Estimated && u.InputToken == 0 {
		used = min(used+c.est.InputToken, meterkeys.MaxAmount)
	}
	ctx, cancel := context.WithTimeout(c.g.base(), cacheLimit)
	defer cancel()
	if err := slot.Spend(ctx, used); err != nil {
		logx.Event(ctx, "call.rate_not_counted", logx.ErrorKind("cache"))
	}
}

// warn raises the alerts of the ceilings that the settled amounts have reached.
func (g *Gateway) warn(cells []meterkeys.Cell) {
	// The ceiling of a run is its caller's own and nobody watches it.
	cells = slices.DeleteFunc(slices.Clone(cells), func(x meterkeys.Cell) bool { return x.Kind == meterkeys.KindRun })
	ctx, cancel := context.WithTimeout(g.base(), cacheLimit)
	defer cancel()
	due, err := g.Meter.Due(ctx, cells)
	if err != nil {
		logx.Event(ctx, "call.warnings_not_read", logx.ErrorKind("cache"))
		return
	}
	for _, w := range due {
		g.announce(ctx, w)
	}
}

func (g *Gateway) announce(ctx context.Context, w meterkeys.Warning) {
	kind := alerts.CeilingWarn
	if w.Level == meterkeys.LevelReached {
		kind = alerts.CeilingReached
	}
	data := alerts.SubjectData(w.Cell.Kind, w.Cell.ID)
	data["window"], data["amount_credits"], data["limit_credits"] = w.Cell.Window, w.Settled, w.Cell.Limit
	g.ceilingAlerts.Announce(ctx, kind, alerts.Subject(w.Cell.Kind, w.Cell.ID), data)
}

// tellRefusal raises "reached" for a call that a ceiling refused while its settled spending is near it: else a subject a little under its ceiling is refused and nobody is told.
func (c *call) tellRefusal(e *errs.Error) {
	if e.Code != "ceiling_reached" || c.full == nil || c.full.Kind == meterkeys.KindRun {
		return
	}
	ctx, cancel := context.WithTimeout(c.g.base(), cacheLimit)
	defer cancel()
	w, due, err := c.g.Meter.Refusal(ctx, *c.full)
	if err != nil {
		logx.Event(ctx, "call.warnings_not_read", logx.ErrorKind("cache"))
		return
	}
	if due {
		c.g.announce(ctx, w)
	}
}

func (g *Gateway) sayAlerts() {
	g.healthAlerts.Say()
	g.ceilingAlerts.Say()
}

// lacksPrice tells whether a route in use of this model cannot price a call.
func lacksPrice(index *catalog.Index, model string) bool {
	_, models, _ := live(index)
	for _, m := range index.Catalogue.Models {
		if m.ID != model {
			continue
		}
		for _, r := range m.Routes {
			if slices.Contains(models[m.ID], r.ID) && !choose.Priced(&m, &r) {
				return true
			}
		}
	}
	return false
}

// priceMissing raises the alert of a model with a route that has no price, once until it has one.
func (c *call) priceMissing(model string) {
	if c.trial != nil {
		return
	}
	logx.Event(context.WithoutCancel(c.r.Context()), "huginn.price.missing", logx.ID(model))
	if c.g.Health == nil || !lacksPrice(c.index, model) {
		return
	}
	c.g.healthAlerts.Raise(context.WithoutCancel(c.r.Context()), alerts.Price, model, c.index.Catalogue.Version,
		map[string]any{"model": model})
}
