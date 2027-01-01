package gateway

// Model guards: a guard asks a model about a text. The request to that model is a call of the same caller, held,
// sent and settled like any other, but with no rule, guard, cache or trace of its own.

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/guards"
	"github.com/iRavenIO/huginn/internal/meterkeys"
)

const (
	// judgeTime bounds one request to a guard's model.
	judgeTime = 15 * time.Second
	// maxEntries bounds what the trace of one call records of its guards.
	maxEntries = 64
)

// inputGuards runs the input guards in their order, so that a model guard sees the text as those before it
// masked it.
func (c *call) inputGuards(set guards.Set) error {
	from, l := 0, c.g.looking(c.ctx)
	defer l.end()
	for i, g := range set {
		if g.Model == nil {
			continue
		}
		if err := c.lookInput(set[from:i], l); err != nil {
			return err
		}
		if err := c.judgeInput(g); err != nil {
			return err
		}
		from = i + 1
	}
	return c.lookInput(set[from:], l)
}

func (c *call) judgeInput(g guards.Guard) error {
	parts, err := c.textParts()
	if err != nil {
		return c.unreadable(guards.Set{g})
	}
	if g.Model.Send == "last_user_message" {
		parts = driver.LastUserMessage(c.req.Body, parts)
	}
	var texts []string
	for _, p := range parts {
		if p.Text != "" {
			texts = append(texts, p.Text)
		}
	}
	pieces, ok := guards.Pieces(strings.Join(texts, "\n"))
	if !ok {
		return c.unreadable(guards.Set{g})
	}
	for _, piece := range pieces {
		if fail := c.consult(g, piece); fail != nil {
			return fail
		}
	}
	return nil
}

// modelRun is one model guard on an answer: the guards that mask before it, and how much it has judged.
type modelRun struct {
	guard  guards.Guard
	before guards.Set
	done   guards.Judged
	total  int
}

func modelRuns(set guards.Set) (out []modelRun) {
	var before guards.Set
	for _, g := range set {
		if g.Model == nil {
			before = append(before, g)
			continue
		}
		out = append(out, modelRun{guard: g, before: slices.Clip(before)})
	}
	return out
}

// judge asks the model guards of an answer: each at its end, and a chunk guard of a stream that is not held
// every so many characters. Every character is in a piece that was judged before the answer ends as good.
func (g *guarding) judge(end bool) *errs.Error {
	if len(g.models) == 0 {
		return nil
	}
	total := g.answer.Total()
	every := int(g.c.g.Settings.Int("huginn.guards.chunk_chars"))
	for i := range g.models {
		m := &g.models[i]
		due := end || m.guard.Chunked && !g.answer.Holds() && total-m.total >= every
		if !due || total == m.total {
			continue
		}
		if fail := g.run(m, total, end); fail != nil {
			return fail
		}
	}
	return nil
}

// run asks one model guard about what it has not judged yet.
func (g *guarding) run(m *modelRun, total int, end bool) *errs.Error {
	texts, done, lost := g.answer.Unjudged(m.done)
	for i, text := range texts {
		var res guards.Result
		g.looking.one(len(text), func() { res = m.before.Until(g.looking.ctx).Look(text) })
		if res.Refused == nil && g.looking.ctx.Err() != nil {
			_, late := m.before.Late()
			switch {
			case context.Cause(g.looking.ctx) != guards.ErrTime:
				g.left = true
				return nil
			case late != nil:
				g.c.fired([]guards.Fired{*late})
				return refusal(*late)
			}
			continue // they only flag, and change no text
		}
		if res.Refused == nil {
			texts[i] = res.Text
			continue
		}
		// The guard before decides while the answer still comes; at its end nothing passes unjudged.
		if !end {
			return nil
		}
		g.c.fired(res.Fired)
		return refusal(*res.Refused)
	}
	m.done, m.total = done, total
	pieces, ok := guards.Pieces(strings.Join(texts, "\n"))
	if !ok || lost {
		var e *errs.Error
		errors.As(g.c.unreadable(guards.Set{m.guard}), &e)
		return e
	}
	for _, piece := range pieces {
		if fail := g.c.consult(m.guard, piece); fail != nil {
			return fail
		}
	}
	return nil
}

// consult asks one guard about one text, and gives the refusal of the guarded call, if any. Nothing passes for
// a caller who left or a service that stops, and a full ceiling refuses whatever the guard says of errors.
func (c *call) consult(g guards.Guard, text string) *errs.Error {
	allow, reason, cost, fail := c.ask(g, text)
	entry := guards.Fired{Guard: g.ID, Stage: g.Stage, Action: g.Action, Name: g.Title, Verdict: "allow", Reason: reason, Credits: cost}
	switch {
	case c.ctx.Err() != nil:
		return errs.New("model_unavailable")
	case fail != nil && fail.Code == "ceiling_reached":
		entry.Verdict = "error"
		c.judgedBy(entry)
		return fail
	case fail != nil:
		entry.Verdict = "error"
		if g.OnError == "allow" {
			c.cache.unjudged = true
			c.judgedBy(entry)
			return nil
		}
		entry.Reason = guards.Failed
		c.judgedBy(entry)
		return refusal(guards.Fired{Guard: g.ID, Reason: guards.Failed})
	case allow:
		c.judgedBy(entry)
		return nil
	}
	entry.Verdict = "refuse"
	c.judgedBy(entry)
	if g.Action != guards.Refuse {
		return nil
	}
	return refusal(guards.Fired{Guard: g.ID, Reason: reason})
}

func (c *call) judgedBy(f guards.Fired) {
	if len(c.tr.guards) < maxEntries {
		c.tr.guards = append(c.tr.guards, f)
	}
	if f.Verdict != "allow" {
		c.logFired(f)
	}
}

// ask runs one request to the guard's model as a call of this caller: steps 9 to 14.
func (c *call) ask(g guards.Guard, text string) (allow bool, reason string, cost int64, fail *errs.Error) {
	found, ok := c.index.ByName[g.Model.Name]
	if !ok || !found.Enabled {
		if c.trial == nil {
			c.g.nameGone(c.r.Context(), c.index.Catalogue.Version, g.ID)
		}
		return false, "", 0, errs.New("name_not_found")
	}
	if c.trial != nil {
		// Asking costs. The try goes on as if the model let the text pass, and says that it did not ask.
		c.trial.asked = append(c.trial.asked, g.ID)
		return true, "", 0, nil
	}
	out := &recorder{header: http.Header{}}
	inner := &call{ctx: c.ctx, g: c.g, w: out, r: c.r, id: ids.New(domain.PrefixCall), start: c.g.Clock.Now(), status: "ok",
		caller: c.caller, index: c.index, name: found.Name, found: found, tags: c.tags, runID: c.runID, only: c.only, runCell: c.runCell, runUsed: c.runUsed, guarded: c.found.Name,
		req: driver.Request{Door: driver.DoorOpenAIChat, Body: g.Model.Request(text),
			Header: http.Header{"Content-Type": {"application/json"}}}}
	inner.alone()
	used := inner.usage
	for _, n := range []int64{used.InputToken, used.CachedInputToken, used.CacheWriteToken, used.OutputToken, used.ReasoningToken} {
		c.judged = min(c.judged+max(0, min(n, meterkeys.MaxAmount)), meterkeys.MaxAmount)
	}
	cost = inner.spent
	c.guardCredits = min(c.guardCredits+cost, meterkeys.MaxAmount)
	if c.runCell != nil && c.held == nil {
		c.tellRun(c.runUsed + cost)
	}
	switch {
	case inner.failed != nil:
		return false, "", cost, inner.failed
	case inner.status != "ok" || out.status != http.StatusOK:
		return false, "", cost, errs.New("upstream_error")
	}
	allow, reason, err := guards.Verdict(out.body.Bytes())
	if err != nil {
		return false, "", cost, errs.New("upstream_error")
	}
	return allow, reason, cost, nil
}

// alone is the whole of a guard's call. It is settled when this returns.
func (c *call) alone() {
	defer c.settle()
	if err := c.estimate(); err != nil {
		c.refuse(err)
		return
	}
	ctx, cancel := context.WithCancelCause(c.ctx)
	defer cancel(nil)
	tick, stop := c.g.after(judgeTime)
	done := make(chan struct{})
	defer func() { close(done); stop() }()
	go func() {
		select {
		case <-tick:
			cancel(errTooLong)
		case <-done:
		}
	}()
	c.ctx = ctx
	if err := c.candidates(); err != nil {
		c.refuse(err)
		return
	}
	if err := c.reserve(ctx); err != nil {
		c.refuse(err)
		return
	}
	stopRenew := c.renew(ctx, cancel)
	defer stopRenew()
	c.run(ctx, cancel)
}

// nameGone says once for each version of the catalogue that a guard's name is not there.
func (g *Gateway) nameGone(ctx context.Context, version int64, guard string) {
	key := strconv.FormatInt(version, 10) + " " + guard
	if _, told := g.gone.LoadOrStore(key, true); !told {
		logx.Event(ctx, "huginn.guard.name_gone", logx.ID(guard))
	}
}

// recorder takes the answer of a guard's call.
type recorder struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (r *recorder) Header() http.Header         { return r.header }
func (r *recorder) WriteHeader(status int)      { r.status = status }
func (r *recorder) Write(b []byte) (int, error) { return r.body.Write(b) }
func (r *recorder) Flush()                      {}
