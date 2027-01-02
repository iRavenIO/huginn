package gateway

import (
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptrace"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"

	"github.com/iRavenIO/huginn/internal/choose"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/health"
	"github.com/iRavenIO/huginn/internal/meterkeys"
)

// Why a call or a try was ended by the gateway.
var (
	errStopping  = errors.New("gateway: the service is stopping")
	errHoldLost  = errors.New("gateway: the hold is lost")
	errFirstByte = errors.New("gateway: no first byte in time")
	errTooLong   = errors.New("gateway: the try took too long")
)

// holding is the present hold of a call. It changes when a candidate at another provider takes over.
type holding struct {
	mu   sync.Mutex
	hold *meterkeys.Hold
}

func (h *holding) get() *meterkeys.Hold {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.hold
}

func (h *holding) set(x *meterkeys.Hold) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.hold = x
}

// take gives the hold to the one who ends it.
func (h *holding) take() *meterkeys.Hold {
	h.mu.Lock()
	defer h.mu.Unlock()
	x := h.hold
	h.hold = nil
	return x
}

// cells are the counters a call at this provider is held in.
func (c *call) cells(provider string) ([]meterkeys.Cell, error) {
	zone, err := time.LoadLocation(c.g.Settings.Text("huginn.meter.timezone"))
	if err != nil {
		return nil, err
	}
	cat := meterkeys.Catalogue{Zone: zone, Providers: map[string]*meterkeys.Budget{}}
	for _, x := range c.index.Catalogue.Ceilings {
		cat.Ceilings = append(cat.Ceilings, meterkeys.Of(x))
	}
	for _, p := range c.index.Catalogue.Providers {
		var b *meterkeys.Budget
		if p.BudgetCredit != nil && p.BudgetWindow != nil {
			b = &meterkeys.Budget{Window: *p.BudgetWindow, Limit: *p.BudgetCredit}
		}
		cat.Providers[p.ID] = b
	}
	out, err := meterkeys.Cells(cat, meterkeys.Caller{User: c.caller.User, Key: c.caller.Key, Groups: c.caller.Groups},
		provider, c.g.Clock.Now())
	if err == nil && c.runCell != nil {
		out = append(out, *c.runCell)
	}
	return out, err
}

// hold reserves the candidate's estimate. Any failure refuses the call: it never runs without a hold.
func (c *call) hold(ctx context.Context, cand choose.Candidate) (*meterkeys.Hold, error) {
	if choose.TooLarge(cand.EstCredits) {
		return nil, errs.New("invalid_request", map[string]any{"field": "max_tokens"})
	}
	if err := c.cover(cand.EstCredits); err != nil {
		return nil, err
	}
	cells, err := c.cells(cand.Provider.ID)
	if err != nil {
		logx.Event(ctx, "call.cells_unknown", logx.ErrorKind("catalogue"))
		return nil, errs.New("meter_unavailable")
	}
	// A caller that leaves now must not leave a hold that nobody knows of.
	limited, cancel := context.WithTimeout(context.WithoutCancel(ctx), cacheLimit)
	defer cancel()
	of := meterkeys.Reservation{HoldID: ids.New(domain.PrefixHold), Gateway: c.holder(), Call: c.id, Amount: cand.EstCredits, Cells: cells}
	var h *meterkeys.Hold
	if c.trial != nil {
		c.trial.cells = cells
		err = c.g.Meter.MayReserve(limited, of)
	} else {
		h, err = c.g.Meter.Reserve(limited, of)
	}
	if err != nil {
		if full := (*meterkeys.Refused)(nil); errors.As(err, &full) {
			c.heldNow(cells, full.Used)
		}
		return nil, c.meterError(ctx, err)
	}
	if h != nil {
		c.heldNow(cells, h.Used())
	}
	return h, nil
}

// meterError is the answer to a refusal of the counters. The cell that refused is remembered for the alert of a
// call that is refused for it.
func (c *call) meterError(ctx context.Context, err error) *errs.Error {
	var full *meterkeys.Refused
	if errors.As(err, &full) {
		cell := full.Cell
		c.full = &cell
		return errs.New("ceiling_reached", map[string]any{"subject_kind": full.Cell.Kind, "window": full.Cell.Window,
			"resets_at": full.Cell.ResetsAt.UTC().Format(time.RFC3339)})
	}
	logx.Event(ctx, "call.meter_unavailable", logx.ErrorKind("meter"))
	return errs.New("meter_unavailable")
}

// budgetFull tells whether only this provider's budget stops the call, so that another provider may serve it.
func budgetFull(err error) bool {
	var e *errs.Error
	return errors.As(err, &e) && e.Code == "ceiling_reached" && e.Details["subject_kind"] == meterkeys.KindProvider
}

// reserve is step 10, for the first candidate whose provider has room in its budget.
func (c *call) reserve(ctx context.Context) error {
	if c.trial != nil {
		c.trial.list = c.list
	}
	for {
		h, err := c.hold(ctx, c.list[0])
		if err == nil {
			c.current = c.list[0]
			if c.trial != nil {
				return nil
			}
			c.held = &holding{hold: h}
			c.estimated = c.current
			c.split(c.estimated, c.estimated.EstCredits)
			return nil
		}
		if !budgetFull(err) {
			return err
		}
		c.trial.skipped(c.list[0])
		if len(c.list) == 1 {
			return err
		}
		c.list = c.list[1:]
	}
}

// need is what the hold must cover before a try at this candidate: its estimate, and the tries already lost.
func (c *call) need(cand choose.Candidate) choose.Candidate {
	cand.EstCredits += min(c.lost, meterkeys.MaxAmount)
	return cand
}

// raise sets the present hold to what a try at this candidate needs. A refusal ends the call.
func (c *call) raise(ctx context.Context, cand choose.Candidate) error {
	h, amount := c.held.get(), c.need(cand).EstCredits
	if choose.TooLarge(amount) {
		return errs.New("invalid_request", map[string]any{"field": "max_tokens"})
	}
	if err := c.cover(amount); err != nil {
		return err
	}
	limited, cancel := context.WithTimeout(context.WithoutCancel(ctx), cacheLimit)
	defer cancel()
	if delta := amount - h.Amount(); delta != 0 {
		if err := h.Adjust(limited, delta); err != nil {
			if full := (*meterkeys.Refused)(nil); errors.As(err, &full) {
				c.heldNow(h.Cells(), full.Used)
			}
			return c.meterError(ctx, err)
		}
		c.heldNow(h.Cells(), h.Used())
	}
	return nil
}

// move changes the hold for the next candidate: the same provider adjusts it, another provider has another
// counter, so the hold is ended at no cost and a new one is made.
func (c *call) move(ctx context.Context, next choose.Candidate) error {
	if next.Provider.ID == c.current.Provider.ID {
		if err := c.raise(ctx, next); err != nil {
			return err
		}
		c.current = next
		return nil
	}
	old := c.held.get()
	h, err := c.hold(ctx, c.need(next))
	if err != nil {
		return err
	}
	c.held.set(h)
	c.g.keep(&pending{hold: old})
	c.current = next
	return nil
}

// renew keeps the hold alive while the call runs, and ends the call when that fails.
func (c *call) renew(ctx context.Context, cancel context.CancelCauseFunc) (stop func()) {
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		last := c.g.Clock.Now()
		for {
			tick, stopTick := c.g.after(meterkeys.RenewEvery)
			select {
			case <-done:
				stopTick()
				return
			case <-ctx.Done():
				stopTick()
				return
			case <-tick:
			}
			h := c.held.get()
			if h == nil {
				return
			}
			limited, end := context.WithTimeout(context.WithoutCancel(ctx), cacheLimit)
			err := h.Renew(limited)
			end()
			switch {
			case err == nil:
				last = c.g.Clock.Now()
			case errors.Is(err, meterkeys.ErrSettled): // moved to another hold just now
			case errors.Is(err, meterkeys.ErrHoldGone), c.g.Clock.Now().Sub(last) >= meterkeys.HoldLife:
				cancel(errHoldLost)
				return
			}
		}
	})
	return func() { close(done); wg.Wait() }
}

// try is one request to one route.
type try struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	// started ends the wait for the first byte.
	started func()
	wrote   atomic.Bool // the request reached the provider
	end     func()
}

// begin makes the time limits of one try: to the first byte, and for the whole of it.
func (c *call) begin(ctx context.Context) *try {
	t := &try{}
	ctx, t.cancel = context.WithCancelCause(ctx)
	t.ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				t.wrote.Store(true)
			}
		}})
	seconds := func(name string) time.Duration { return time.Duration(c.g.Settings.Int(name)) * time.Second }
	// An answer that is not a stream sends its first byte when it is finished, so only the whole time limits it.
	var first <-chan time.Time
	stopFirst := func() {}
	if c.req.Stream {
		first, stopFirst = c.g.after(seconds("huginn.call.timeout_first_byte_seconds"))
	}
	whole, stopWhole := c.g.after(seconds("huginn.call.timeout_seconds"))
	got := make(chan struct{})
	t.started = sync.OnceFunc(func() { close(got) })
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case <-first:
				select {
				case <-got:
					first = nil
					continue
				default:
					t.cancel(errFirstByte)
				}
			case <-got:
				first, got = nil, nil
				continue
			case <-whole:
				t.cancel(errTooLong)
			case <-t.ctx.Done():
			}
			return
		}
	})
	t.end = func() {
		t.cancel(nil)
		wg.Wait()
		stopFirst()
		stopWhole()
	}
	return t
}

// run is step 11: each candidate in turn, and each as often as its model says. Once the provider has
// answered 2xx, nothing is tried again: it may have produced something that costs.
func (c *call) run(ctx context.Context, cancel context.CancelCauseFunc) {
	var timedOut bool
	for i, cand := range c.list {
		// The request is counted at the provider before anything moves to it.
		slot, full, err := c.take(ctx, cand)
		if err != nil {
			c.status = "error"
			c.refuse(err)
			return
		}
		if full {
			continue
		}
		if i > 0 {
			if err := c.move(ctx, cand); err != nil {
				c.unsent(slot)
				if budgetFull(err) && i < len(c.list)-1 {
					continue
				}
				c.status = "error"
				c.refuse(err)
				return
			}
		}
		d, _ := c.g.Drivers.Get(cand.Provider.Driver)
		retries := int(min(max(cand.Model.Retries, 0), maxRetries))
		if cand.Probe {
			retries = 0 // one call is let through
		}
		for n := 0; n <= retries; n++ {
			if n > 0 {
				wait := 200 * time.Millisecond << (n - 1)
				wait += time.Duration(rand.Int64N(int64(wait)/5 + 1))
				tick, stop := c.g.after(wait)
				select {
				case <-tick:
				case <-ctx.Done():
					stop()
				}
			}
			if ctx.Err() != nil {
				if n == 0 {
					c.unsent(slot)
				}
				c.left(ctx, false)
				return
			}
			if n > 0 {
				// Each try is a request of its own at the provider.
				if slot, full, err = c.take(ctx, cand); err != nil {
					c.status = "error"
					c.refuse(err)
					return
				} else if full {
					break
				}
				if err := c.raise(ctx, cand); err != nil {
					c.unsent(slot)
					c.status = "error"
					c.refuse(err)
					return
				}
			}
			t := c.begin(ctx)
			tried := c.g.Clock.Now()
			resp, err := c.send(t, d, cand)
			c.wasSent = c.wasSent || resp != nil || t.wrote.Load()
			if ctx.Err() != nil {
				if resp != nil {
					_ = resp.Body.Close()
				}
				t.end()
				c.left(ctx, t.wrote.Load())
				return
			}
			if err != nil {
				var refused *errs.Error
				if errors.As(err, &refused) {
					c.unsent(slot)
					t.end()
					c.status = "error"
					c.refuse(refused) // what the caller sent cannot be passed on
					return
				}
				if cause := context.Cause(t.ctx); errors.Is(cause, errFirstByte) || errors.Is(cause, errTooLong) {
					err = context.DeadlineExceeded
				}
			}
			if resp == nil && t.wrote.Load() {
				// A try that ran out of time may be answered, and billed, in full.
				c.lose(cand, errors.Is(err, context.DeadlineExceeded))
			}
			outcome := d.Classify(resp, err)
			status := 0
			if resp != nil {
				status = resp.StatusCode
			}
			c.tries = append(c.tries, map[string]any{"model": cand.Model.Slug, "status": status})
			timedOut = errors.Is(err, context.DeadlineExceeded)
			class := ""
			switch {
			case timedOut:
				class = "timeout"
			case err != nil:
				class = "connection"
			case outcome != driver.OK:
				class = "refused"
			}
			c.tr.tries = append(c.tr.tries, traceTry{Model: cand.Model.Slug, Provider: cand.Provider.ID, Route: cand.Route.ID,
				Status: status, Error: class, Ms: c.g.Clock.Now().Sub(tried).Milliseconds()})
			// What the caller got wrong says nothing of the provider; a refused key does.
			auth := outcome == driver.NextCandidate && (status == 400 || status == 401 || status == 403)
			if outcome == driver.RetrySameRoute || auth {
				c.fault(cand, auth)
			}
			switch {
			case outcome == driver.OK && resp != nil:
				c.pass(ctx, t, d, resp, tried, slot)
				t.end()
				return
			case outcome == driver.ReturnToCaller && resp != nil:
				c.returnRefusal(d, resp)
				t.end()
				return
			}
			if resp != nil {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
				_ = resp.Body.Close()
			}
			t.end()
			if outcome != driver.RetrySameRoute {
				break
			}
		}
	}
	c.status = "error"
	if len(c.tries) == 0 && c.wait > 0 {
		c.status = "refused"
		c.refuse(c.noRoom())
		return
	}
	c.again.after = c.nextRoute()
	code := "upstream_error"
	if timedOut {
		code = "upstream_timeout"
	}
	c.refuse(errs.New(code, map[string]any{"tries": slices.Clone(c.tries)}))
}

// build makes the request to a candidate. Its error is an errs.Error when what the caller sent cannot be passed on.
func (c *call) build(ctx context.Context, d driver.Driver, cand choose.Candidate) (*http.Request, error) {
	secret, _ := c.index.Secret(cand.Provider.ID)
	options := map[string]any{}
	for k, v := range cand.Provider.Options {
		options[k] = v
	}
	req := c.req
	req.Header = req.Header.Clone()
	for name := range req.Header {
		if n := strings.ToLower(name); strings.HasPrefix(n, "odin-") || n == "authorization" || n == "x-api-key" || n == "cookie" {
			delete(req.Header, name)
		}
	}
	return d.Build(ctx, req, driver.Target{BaseURL: cand.Provider.BaseURL, Secret: secret,
		UpstreamModel: cand.Route.UpstreamModel, Options: options})
}

// send builds the request and sends it. No redirect is followed: RoundTrip returns it as it is.
func (c *call) send(t *try, d driver.Driver, cand choose.Candidate) (*http.Response, error) {
	out, err := c.build(t.ctx, d, cand)
	if err != nil {
		return nil, err
	}
	resp, err := c.g.transport(out.URL.Scheme == "http").RoundTrip(out)
	if resp != nil {
		resp.Request = out
	}
	return resp, err
}

// left ends a call that the gateway stopped before an answer: the caller went, the service stops or the hold
// was lost. A request the provider had received may be billed in full, so what is held is counted.
func (c *call) left(ctx context.Context, sent bool) {
	c.status = "error"
	if sent {
		c.usage = driver.Usage{InputToken: c.est.InputToken, Estimated: true}
		c.count()
		c.atLeastHeld()
	}
	switch cause := context.Cause(ctx); {
	case errors.Is(cause, errHoldLost):
		c.refuse(errs.New("meter_unavailable"))
	case errors.Is(cause, errTooLong): // only the call of a model guard is bounded as a whole from outside
		c.refuse(errs.New("upstream_timeout"))
	case errors.Is(cause, errStopping):
		c.refuse(errs.New("model_unavailable"))
	default:
		c.errorCode = "caller_gone"
		c.tellRetry(retryYes, 0)
		c.w.WriteHeader(499)
	}
}

// served names what answers, in the headers.
func (c *call) served() {
	c.w.Header().Set("Odin-Served-Model", c.current.Model.Slug)
	c.w.Header().Set("Odin-Served-Provider", c.current.Provider.Name)
	c.tellTried()
}

// returnRefusal answers the provider's own status and body, as far as the driver lets the caller read it.
// Nothing was used, so it costs nothing.
func (c *call) returnRefusal(d driver.Driver, resp *http.Response) {
	c.status, c.errorCode = "error", "upstream_refused"
	c.roomFor(resp)
	a, err := d.Read(c.req, resp)
	if err != nil {
		_ = resp.Body.Close()
		c.refuse(errs.New("upstream_error"))
		return
	}
	defer func() { _ = a.Close() }()
	body, _, _, err := a.Next()
	if err != nil {
		c.refuse(errs.New("upstream_error"))
		return
	}
	c.served()
	own := ofProvider(a.Status(), resp.Header.Get("Retry-After"))
	c.tellRetry(own.retry, own.after)
	c.tr.encoded = encoded(resp)
	c.answerHeader(a)
	c.w.WriteHeader(a.Status())
	body = driver.ReplaceModel(body, c.name)
	n, _ := c.w.Write(body)
	c.sent(body[:n])
}

// pass is step 12: the answer goes to the caller one event at a time, so that nothing piles up for a slow one.
// However it ends, a panic included, what was produced is counted.
func (c *call) pass(ctx context.Context, t *try, d driver.Driver, resp *http.Response, since time.Time, slot *meterkeys.Slot) {
	c.tr.encoded = encoded(resp)
	room := c.roomFor(resp)
	a, err := d.Read(c.req, resp)
	if err != nil {
		_ = resp.Body.Close()
		c.usage = driver.Usage{InputToken: c.est.InputToken, Estimated: true}
		c.count()
		c.status = "error"
		c.fault(c.current, false)
		c.refuse(errs.New("upstream_error"))
		return
	}
	// A stream takes the time to its first byte, any answer the whole time.
	first := time.Duration(-1)
	produced := int64(0)
	whole := false // the answer reached the caller to its end
	defer func() {
		c.usage = a.Usage()
		// A broken answer may have no usage and yet have produced text.
		uncounted := c.usage.Estimated
		if uncounted {
			c.usage.OutputToken = max(c.usage.OutputToken, driver.CharTokens(produced))
		}
		// Nothing was read of a compressed answer: the estimate stands for what it holds, and is not free.
		if c.tr.encoded && c.est.OutputToken > 0 {
			c.usage.OutputToken = max(c.usage.OutputToken,
				choose.Output(c.est.OutputToken, c.current.Model.OutputTokens, c.answers))
		}
		c.count()
		c.spendSlot(slot, c.usage)
		// The provider may have produced far more than was seen of an answer that was cut or could not be read.
		if (c.cut || c.tr.encoded) && uncounted {
			c.atLeastHeld()
		}
		if whole {
			c.keepAnswer(a.Status(), a.Header().Get("Content-Type"))
		}
		_ = a.Close()
	}()

	rc := http.NewResponseController(c.w)
	defer func() { _ = rc.SetWriteDeadline(time.Time{}) }()
	// A write that waits for a slow caller must not keep a stopping service from settling.
	defer context.AfterFunc(c.g.stopping, func() { _ = rc.SetWriteDeadline(time.Now().Add(stopWrite)) })()
	stream := strings.HasPrefix(strings.ToLower(a.Header().Get("Content-Type")), "text/event-stream") || c.req.Stream
	step := max(c.current.EstCredits, 0)
	heldOutput := choose.Output(c.est.OutputToken, c.current.Model.OutputTokens, c.answers)
	// The top-up is the first estimate's output part.
	outputStep := heldOutput
	if only, ok := choose.Cost(c.current.Route, driver.Usage{InputToken: c.est.InputToken}); ok {
		step = max(step-only, 0)
	}
	var guard *guarding
	quiet := func() {}
	if len(c.outputGuards) > 0 {
		// As the drivers tell a stream from a whole body.
		kind := strings.ToLower(a.Header().Get("Content-Type"))
		guard = c.newGuarding(t.ctx, strings.HasPrefix(kind, "text/event-stream") || c.req.Stream && !strings.Contains(kind, "json"))
		defer guard.free()
		if guard.answer.Holds() {
			quiet = c.keepAlive()
			defer quiet()
		}
	}
	// begun: the provider has answered. wrote: the status of the answer is sent to the caller.
	begun, wrote := false, false
	open := func() {
		if !wrote {
			quiet()
			c.served()
			c.answerHeader(a)
			c.w.WriteHeader(a.Status())
			wrote = true
		}
	}
	// fail ends the call with an error of our own, in the way that is still open.
	fail := func(e *errs.Error) {
		quiet()
		if wrote {
			c.event(e, stream)
			if !stream {
				panic(http.ErrAbortHandler) // a cut answer must not look whole
			}
			return
		}
		c.refuse(e)
	}
	for {
		chunk, text, done, err := a.Next()
		if err != nil {
			c.status = "error"
			guard.cut()
			quiet()
			if room != nil && room.full {
				c.cut = true
				c.refuse(errs.New("rate_limited", map[string]any{"retry_after": 1}))
				return
			}
			c.cut = errors.Is(err, driver.ErrTooLarge)
			if ctx.Err() == nil { // not the caller, who left, nor this gateway, which stops
				c.fault(c.current, false)
			}
			c.broke(ctx, t, wrote, stream)
			return
		}
		produced += int64(utf8.RuneCountInString(text))
		if !begun {
			t.started()
			begun = true
			c.firstByte = c.g.Clock.Now().Sub(c.start)
			if stream {
				first = c.g.Clock.Now().Sub(since)
			}
		}
		ready := [][]byte{chunk}
		var refused *errs.Error
		if guard == nil {
			open()
		} else {
			ready, refused = guard.look(chunk, done)
			if guard.left {
				c.status, c.cut = "error", !done
				guard.cut()
				quiet()
				c.broke(ctx, t, wrote, stream)
				return
			}
		}
		for i, one := range ready {
			if len(one) == 0 {
				continue
			}
			open()
			_ = rc.SetWriteDeadline(time.Now().Add(c.writeTime()))
			out := one
			if !c.tr.encoded { // compressed bytes are passed on as they are
				out = driver.ReplaceModel(one, c.name)
			}
			n, werr := c.w.Write(out)
			c.sent(out[:n])
			c.collect(out[:n])
			if werr == nil && !(done && i == len(ready)-1 && refused == nil) {
				werr = rc.Flush()
			}
			if werr != nil {
				c.status, c.errorCode = "error", "caller_gone"
				c.cut = !done
				guard.cut()
				return
			}
		}
		if refused != nil {
			c.status, c.cut = "refused", !done
			if refused.Code != "guard_refused" {
				c.status = "error"
			}
			c.report(c.current, health.Result{OK: true, FirstByte: first, Total: c.g.Clock.Now().Sub(since)})
			fail(refused)
			return
		}
		if done {
			open()
			whole = true
			c.report(c.current, health.Result{OK: true, FirstByte: first, Total: c.g.Clock.Now().Sub(since)})
			return
		}
		for outputStep > 0 && driver.CharTokens(produced) >= heldOutput {
			if err := c.topUp(ctx, step); err != nil {
				c.status, c.cut = "error", true
				fail(err)
				return
			}
			heldOutput += outputStep
		}
	}
}

// answerHeader takes over what says how the answer is to be read.
func (c *call) answerHeader(a driver.Answer) {
	h := a.Header()
	c.w.Header().Set("Content-Type", h.Get("Content-Type"))
	if e := h.Get("Content-Encoding"); e != "" {
		c.w.Header().Set("Content-Encoding", e)
	}
}

// encoded tells whether the provider's answer is compressed or otherwise not the plain bytes.
func encoded(resp *http.Response) bool {
	e := strings.TrimSpace(resp.Header.Get("Content-Encoding"))
	return e != "" && !strings.EqualFold(e, "identity")
}

// roomFor bounds an answer that will be read whole. It answers nil for a stream.
func (c *call) roomFor(resp *http.Response) *roomy {
	kind := strings.ToLower(resp.Header.Get("Content-Type"))
	stream := strings.HasPrefix(kind, "text/event-stream") || c.req.Stream && !strings.Contains(kind, "json")
	if stream && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	r := &roomy{ReadCloser: resp.Body, g: c.g}
	resp.Body = r
	return r
}

// topUp raises the hold by one step of output.
func (c *call) topUp(ctx context.Context, step int64) *errs.Error {
	h := c.held.get()
	if step == 0 || h == nil {
		return nil
	}
	if err := c.cover(h.Amount() + min(step, meterkeys.MaxAmount)); err != nil {
		return err
	}
	limited, cancel := context.WithTimeout(context.WithoutCancel(ctx), cacheLimit)
	defer cancel()
	if err := h.Adjust(limited, min(step, meterkeys.MaxAmount)); err != nil {
		return c.meterError(ctx, err)
	}
	return nil
}

// writeTime is how long the next write may take.
func (c *call) writeTime() time.Duration {
	if c.g.stopping.Err() != nil {
		return stopWrite
	}
	return writeLimit
}

// event ends a stream with the door's error event.
func (c *call) event(e *errs.Error, stream bool) {
	c.errorCode = e.Code
	c.tellRefusal(e)
	if !stream {
		return
	}
	name := ""
	if c.req.Door == driver.DoorOpenAIResponses || c.req.Door == driver.DoorAnthropicMessages {
		name = "error"
	}
	_ = http.NewResponseController(c.w).SetWriteDeadline(time.Now().Add(c.writeTime()))
	out := driver.FormatEvent(name, c.errorBody(c.inStream(e)))
	n, _ := c.w.Write(out)
	c.sent(out[:n])
	_ = http.NewResponseController(c.w).Flush()
}

// broke ends a call whose answer stopped before its end.
func (c *call) broke(ctx context.Context, t *try, begun, stream bool) {
	code := "upstream_error"
	cause := context.Cause(t.ctx)
	// All but a fault of the provider is our cut or the caller's.
	c.cut = c.cut || ctx.Err() != nil || errors.Is(cause, errFirstByte) || errors.Is(cause, errTooLong)
	switch {
	case errors.Is(context.Cause(ctx), errHoldLost):
		code = "meter_unavailable"
	case errors.Is(context.Cause(ctx), errStopping):
		code = "model_unavailable"
	case ctx.Err() != nil:
		c.errorCode = "caller_gone"
		if !begun {
			c.tellRetry(retryYes, 0)
			c.w.WriteHeader(499)
		}
		return
	case errors.Is(cause, errFirstByte), errors.Is(cause, errTooLong):
		code = "upstream_timeout"
	}
	if !begun {
		c.refuse(errs.New(code, map[string]any{"tries": slices.Clone(c.tries)}))
		return
	}
	if c.tr.encoded {
		c.errorCode = code // an event of our own would not be read among compressed bytes
	} else {
		c.event(errs.New(code), stream)
	}
	if !stream || c.tr.encoded {
		// A cut answer must not look whole.
		panic(http.ErrAbortHandler)
	}
}
