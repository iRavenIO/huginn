package gateway

// A job is a call whose result comes later. It passes the steps of a call up to the
// provider here; the jobs service keeps what is returned and ends it.

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/netguard"
	"github.com/iRavenIO/odin/pkg/queue"

	"github.com/iRavenIO/huginn/internal/choose"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/guards"
	"github.com/iRavenIO/huginn/internal/meterkeys"
	"github.com/iRavenIO/huginn/internal/rules"
)

const (
	// askTime bounds one question to a provider about a job.
	askTime = 30 * time.Second
	// maxAnswer bounds what is read of such an answer.
	maxAnswer = 1 << 20
)

var (
	// ErrProviderGone says that the provider of a job is not configured any more.
	ErrProviderGone = errors.New("gateway: the provider is gone")
	// ErrJobGone says that the provider does not know the job.
	ErrJobGone = errors.New("gateway: the provider does not know the job")
	errAsk     = errors.New("gateway: the provider did not answer")
)

// jobCall is what a call holds of a job.
type jobCall struct {
	driver   driver.JobDriver
	kind     string
	requests []driver.Usage
}

// JobPlan is what is kept of a job's reservation, so that any copy can end it.
type JobPlan struct {
	Name        string `json:"name"`
	Kind        string `json:"kind"`
	Call        string `json:"call"`
	Hold        string `json:"hold"`
	HoldGateway string `json:"hold_gateway"`
	Cells       []meterkeys.Cell
	Held        int64  `json:"held"`
	Model       string `json:"model"`
	Provider    string `json:"provider"`
	Route       string `json:"route"`
	// The prices of the route when the job was taken: what it costs does not move while it runs.
	Prices map[string][]domain.Tier `json:"prices"`
	// Names are the ids whose guards apply to the result.
	Names  []string       `json:"names"`
	Record map[string]any `json:"record"`
	Actor  queue.Actor    `json:"actor"`
	// The split counters that took the estimate, and those of the route that runs the job: when it ends the
	// estimate is taken back from the first and the cost added to the second.
	Estimate     int64          `json:"estimate,omitempty"`
	Estimated    []choose.Share `json:"estimated,omitempty"`
	ServedShares []choose.Share `json:"served,omitempty"`
}

// holder is the name a call's hold is kept under. A job's hold has one that sends no heartbeat: it is not
// released when no copy of the jobs service runs, only when its own long life ends.
func (c *call) holder() string {
	if c.asJob != nil {
		return c.g.ID + "_held"
	}
	return c.g.ID
}

// textParts are the caller's texts, by the driver that reads the body.
func (c *call) textParts() ([]driver.TextPart, error) {
	if c.asJob != nil {
		b, err := c.asJob.driver.JobRead(c.asJob.kind, c.req.Body)
		return b.Texts, err
	}
	d, ok := c.estimator()
	if !ok {
		return nil, errs.New("name_not_found")
	}
	return d.TextParts(c.req.Door, c.req.Body)
}

func (c *call) replaceText(changed []driver.TextPart) ([]byte, error) {
	if c.asJob != nil {
		return c.asJob.driver.JobReplace(c.asJob.kind, c.req.Body, changed)
	}
	d, ok := c.estimator()
	if !ok {
		return nil, errs.New("name_not_found")
	}
	return d.ReplaceText(c.req.Door, c.req.Body, changed)
}

// StartJob reads {"name","kind","body"}, takes it through the steps of a call and starts it at a provider.
// read is given the whole request before any other step; its error ends the call there.
// save is called before every request to a provider, so that a job that may have started is never unknown.
//
// Without an error the provider took the job and upstream is its id. With an error and a plan the job may
// have started: what is held is to be counted, and it is not started again. With an error and no plan nothing
// is held and no work was done.
func (g *Gateway) StartJob(w http.ResponseWriter, r *http.Request, id string, read func([]byte) error, save func(JobPlan) error) (upstream string, plan *JobPlan, err error) {
	c := &call{g: g, w: w, r: r, id: ids.New(domain.PrefixCall), start: g.Clock.Now(), status: "ok",
		caller: credential.From(r.Context())}
	if !g.admit() {
		return "", nil, errs.New("queue_unavailable")
	}
	defer g.leave()
	defer func() { g.free(c.taken) }()
	ctx, cancel := context.WithCancelCause(r.Context())
	defer cancel(nil)
	c.ctx = ctx
	defer context.AfterFunc(g.stopping, func() { cancel(errStopping) })()
	defer c.release()
	// Ends the hold at no cost on every way out that did not hand it over.
	defer c.settle()
	defer func() {
		if err != nil {
			c.tellJobRefusal(err)
		}
	}()

	raw, err := c.readJob()
	if err != nil {
		return "", nil, err
	}
	if err := read(raw); err != nil {
		return "", nil, err
	}
	for _, step := range []func() error{c.rate, c.rules, c.wish, c.resolve, c.guardJob, c.candidates} {
		if err := step(); err != nil {
			return "", nil, err
		}
	}
	if err := c.reserve(ctx); err != nil {
		return "", nil, err
	}
	return c.startJob(ctx, id, save)
}

func (c *call) tellJobRefusal(err error) {
	var e *errs.Error
	if errors.As(err, &e) {
		c.errorCode = e.Code
		c.tellRefusal(e)
		if c.status == "ok" {
			c.status = "refused"
		}
	}
}

// readJob is step 2 for a job.
func (c *call) readJob() ([]byte, error) {
	c.index = c.g.Catalogue()
	if c.index == nil {
		return nil, errs.New("meter_unavailable")
	}
	raw, err := c.body(c.g.Settings.Int("huginn.call.max_body_mb") << 20)
	if err != nil {
		return nil, err
	}
	// Refuses what two readers could read in two ways.
	if _, err := driver.Parse(raw); err != nil {
		return nil, errs.New("invalid_request", map[string]any{"field": "body"})
	}
	var in struct {
		Name string          `json:"name"`
		Kind string          `json:"kind"`
		Body json.RawMessage `json:"body"`
	}
	strict := json.NewDecoder(strings.NewReader(string(raw)))
	strict.DisallowUnknownFields()
	switch {
	case strict.Decode(&in) != nil || len(in.Body) == 0 || in.Body[0] != '{':
		return nil, errs.New("invalid_request", map[string]any{"field": "body"})
	case in.Name == "":
		return nil, errs.New("invalid_request", map[string]any{"field": "name"})
	}
	j, ok := c.jobDriver(in.Kind)
	if !ok {
		return nil, errs.New("invalid_request", map[string]any{"field": "kind"})
	}
	tags, bad := rules.ReadTags(c.r.Header)
	if bad != "" {
		return nil, errs.New("invalid_request", map[string]any{"field": bad})
	}
	read, err := j.JobRead(in.Kind, in.Body)
	if err != nil {
		return nil, err
	}
	c.name, c.tags = in.Name, tags
	c.req = driver.Request{Door: j.JobDoor(in.Kind), Body: in.Body, Header: c.r.Header}
	c.asJob = &jobCall{driver: j, kind: in.Kind, requests: read.Requests}
	c.hasTools, c.hasImages = read.HasTools, read.HasImages
	for _, u := range read.Requests {
		c.est.InputToken = min(c.est.InputToken+u.InputToken, meterkeys.MaxAmount)
		c.est.OutputToken = min(c.est.OutputToken+u.OutputToken, meterkeys.MaxAmount)
		c.est.VideoSecond += u.VideoSecond
	}
	return raw, nil
}

func (c *call) jobDriver(kind string) (driver.JobDriver, bool) {
	for _, n := range c.g.Drivers.Names() {
		d, _ := c.g.Drivers.Get(n)
		if j, ok := driver.Jobs(d); ok && slices.Contains(j.JobKinds(), kind) {
			return j, true
		}
	}
	return nil, false
}

// guardJob is step 7. No result of a job can be read by a guard (a video, a file of a batch), so a name whose
// output guard refuses what it cannot read takes no job.
func (c *call) guardJob() error {
	if err := c.guardInput(); errors.Is(err, errLeft) {
		return errs.New("model_unavailable") // nobody reads it, or the service stops
	} else if err != nil {
		return err
	}
	return c.unreadable(c.outputGuards)
}

// startJob sends the job, to the next candidate only while the one before surely did nothing.
func (c *call) startJob(ctx context.Context, id string, save func(JobPlan) error) (string, *JobPlan, error) {
	for {
		plan := c.plan(id)
		slot, full, err := c.take(ctx, c.current)
		if err != nil {
			return "", nil, err
		}
		var sent outcome
		var upstream string
		if !full {
			if err := save(plan); err != nil {
				c.unsent(slot)
				return "", nil, err
			}
			upstream, sent = c.sendJob(ctx)
		}
		switch sent {
		case taken:
			c.held.take() // the jobs service has it now
			return upstream, &plan, nil
		case maybe:
			c.held.take()
			return "", &plan, errs.New("upstream_error")
		case refused:
			return "", nil, errs.New("upstream_error")
		}
		// No room, or a provider that did nothing.
		if len(c.list) == 1 {
			return "", nil, c.noRoom()
		}
		c.list = c.list[1:]
		if err := c.move(ctx, c.list[0]); err != nil {
			return "", nil, err
		}
	}
}

func (c *call) plan(id string) JobPlan {
	h := c.held.get()
	row := c.row()
	row["job"] = id
	return JobPlan{Name: c.found.Name, Kind: c.asJob.kind, Call: c.id, Hold: h.ID(), HoldGateway: c.holder(), Cells: h.Cells(),
		Held: h.Amount(), Model: c.current.Model.Slug, Provider: c.current.Provider.ID, Route: c.current.Route.ID,
		Prices: c.current.Route.Prices, Names: c.guardNames(), Record: row, Actor: c.actor(),
		Estimate: c.estimated.EstCredits, Estimated: c.estimated.Shares, ServedShares: c.current.Shares}
}

type outcome int

const (
	busy    outcome = iota // the provider did nothing and another may
	refused                // the provider did nothing and no other is asked
	maybe                  // the job may run
	taken                  // the job runs
)

func (c *call) sendJob(ctx context.Context) (string, outcome) {
	cand := c.current
	d, _ := c.g.Drivers.Get(cand.Provider.Driver)
	j, _ := driver.Jobs(d)
	secret, _ := c.index.Secret(cand.Provider.ID)
	// A caller that leaves must not leave a job that nobody knows of.
	bounded, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Duration(c.g.Settings.Int("huginn.call.timeout_first_byte_seconds"))*time.Second)
	defer cancel()
	req, err := j.JobStart(bounded, c.asJob.kind, c.req.Body, driver.Target{BaseURL: cand.Provider.BaseURL, Secret: secret,
		UpstreamModel: cand.Route.UpstreamModel})
	if err != nil {
		logx.Event(ctx, "job.not_built", logx.ID(cand.Route.ID))
		return "", refused
	}
	status, answer, err := c.g.ask(c.g.transport(req.URL.Scheme == "http"), req)
	var op *net.OpError
	switch {
	case errors.Is(err, netguard.ErrNotAllowed) || errors.As(err, &op) && op.Op == "dial":
		return "", busy
	case err != nil:
		return "", maybe
	case status == http.StatusTooManyRequests:
		return "", busy
	case status >= 500 || status == http.StatusRequestTimeout || status == http.StatusConflict:
		return "", maybe
	case status >= 300 || status < 200:
		return "", refused
	}
	upstream, err := j.JobStarted(answer)
	if err != nil || !driver.JobID(upstream) {
		return "", maybe
	}
	return upstream, taken
}

// ask sends one request and reads a bounded answer. No redirect is followed.
func (g *Gateway) ask(t *http.Transport, req *http.Request) (int, []byte, error) {
	resp, err := t.RoundTrip(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	answer, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer+1))
	if err == nil && len(answer) > maxAnswer {
		err = driver.ErrTooLarge
	}
	// A status that says that nothing was done counts also when the rest is lost.
	if err != nil && resp.StatusCode < 300 {
		return 0, nil, err
	}
	return resp.StatusCode, answer, nil
}

// jobProvider is what reaches the provider of a job now. A provider that was switched off is still asked.
func (g *Gateway) jobProvider(plan JobPlan) (driver.JobDriver, driver.Target, error) {
	index := g.Catalogue()
	if index == nil {
		return nil, driver.Target{}, errAsk
	}
	p := index.ProviderByID[plan.Provider]
	if p == nil {
		return nil, driver.Target{}, ErrProviderGone
	}
	d, ok := g.Drivers.Get(p.Driver)
	if !ok {
		return nil, driver.Target{}, ErrProviderGone
	}
	j, ok := driver.Jobs(d)
	secret, has := index.Secret(p.ID)
	if !ok || !has {
		return nil, driver.Target{}, ErrProviderGone
	}
	return j, driver.Target{BaseURL: p.BaseURL, Secret: secret}, nil
}

// AskJob asks the provider how a job is.
func (g *Gateway) AskJob(ctx context.Context, plan JobPlan, upstream string) (driver.JobStatus, error) {
	var none driver.JobStatus
	j, target, err := g.jobProvider(plan)
	if err != nil {
		return none, err
	}
	ctx, cancel := context.WithTimeout(ctx, askTime)
	defer cancel()
	req, err := j.JobPoll(ctx, plan.Kind, upstream, target)
	if err != nil {
		return none, errAsk
	}
	status, answer, err := g.ask(g.transport(req.URL.Scheme == "http"), req)
	switch {
	case err != nil:
		return none, errAsk
	case status == http.StatusNotFound:
		return none, ErrJobGone
	case status != http.StatusOK:
		return none, errAsk
	}
	return j.JobPolled(plan.Kind, answer)
}

// CancelJob asks the provider to cancel a job, where it takes that in this state. A refusal is not an error:
// the job goes on being asked about.
func (g *Gateway) CancelJob(ctx context.Context, plan JobPlan, upstream, state string) (taken bool, err error) {
	j, target, err := g.jobProvider(plan)
	if err != nil {
		return false, err
	}
	if !j.JobCancellable(plan.Kind, state) {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, askTime)
	defer cancel()
	req, err := j.JobCancel(ctx, plan.Kind, upstream, target)
	if err != nil {
		return false, errAsk
	}
	status, _, err := g.ask(g.transport(req.URL.Scheme == "http"), req)
	if err != nil {
		return false, errAsk
	}
	return status >= 200 && status < 300, nil
}

// JobResult opens the result of a job. The address is the provider's: it is reached only through the checked
// dialer, with no redirect, and only the provider's own host gets the key and may be an inside address. The
// caller closes the body and bounds what it reads.
func (g *Gateway) JobResult(ctx context.Context, plan JobPlan, address string) (io.ReadCloser, string, error) {
	j, target, err := g.jobProvider(plan)
	if err != nil {
		return nil, "", err
	}
	base, err1 := url.Parse(target.BaseURL)
	at, err2 := url.Parse(address)
	if err1 != nil || err2 != nil || at.User != nil || at.Scheme != "https" && at.Scheme != "http" {
		return nil, "", errAsk
	}
	own := at.Scheme == base.Scheme && at.Host == base.Host
	if !own {
		target.Secret = ""
	}
	req, err := j.JobFetch(ctx, address, target)
	if err != nil {
		return nil, "", errAsk
	}
	allow := own && g.AllowPrivate != nil && g.AllowPrivate()
	resp, err := g.transportFor(allow, at.Scheme == "http").RoundTrip(req)
	if err != nil {
		return nil, "", errAsk
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, "", errAsk
	}
	return resp.Body, resp.Header.Get("Content-Type"), nil
}

// JobLine is the usage that one line of a job's result tells.
func (g *Gateway) JobLine(plan JobPlan, line []byte) (driver.Usage, bool) {
	j, _, err := g.jobProvider(plan)
	if err != nil {
		return driver.Usage{}, false
	}
	return j.JobLine(plan.Kind, line)
}

// JobCost prices usage at the prices the job was taken at. ok is false when it cannot be counted.
func JobCost(plan JobPlan, u driver.Usage) (int64, bool) {
	cost, ok := choose.Cost(&domain.DocRoute{Prices: plan.Prices}, u)
	return cost, ok && !choose.TooLarge(cost)
}

// ResultBlocked tells whether a guard on the answers of the job's name now holds back what it cannot read.
func (g *Gateway) ResultBlocked(plan JobPlan) bool {
	index := g.Catalogue()
	if index == nil {
		return true
	}
	_, blocks := index.Guards.For(plan.Names...).Stage(guards.Output).Blocks()
	return blocks
}

func (g *Gateway) jobHold(plan JobPlan) (*meterkeys.Hold, error) {
	if g.Meter == nil {
		return nil, meterkeys.ErrNotReady
	}
	return g.Meter.Resume(plan.Hold, plan.HoldGateway, plan.Cells, plan.Held)
}

// SettleJob counts the cost of a job and ends its hold. It may be called again: a settled hold stays so.
func (g *Gateway) SettleJob(ctx context.Context, plan JobPlan, cost int64) error {
	h, err := g.jobHold(plan)
	if err != nil {
		return err
	}
	bounded, cancel := context.WithTimeout(ctx, cacheLimit)
	defer cancel()
	_, err = h.Settle(bounded, cost)
	switch {
	case err == nil:
		// Only the run that settled moves the split counters, so that a step that is repeated does not.
		g.count(bounded, plan.Estimated, -plan.Estimate)
		g.count(bounded, plan.ServedShares, cost)
	case !errors.Is(err, meterkeys.ErrSettled):
		return err
	}
	g.warn(h.Cells())
	return nil
}

// KeepJob holds the amount of a job that lives for this long, and holds it again if the cache lost it.
func (g *Gateway) KeepJob(ctx context.Context, plan JobPlan, life time.Duration) error {
	h, err := g.jobHold(plan)
	if err != nil {
		return err
	}
	bounded, cancel := context.WithTimeout(ctx, cacheLimit)
	defer cancel()
	err = h.KeepFor(bounded, life)
	if errors.Is(err, meterkeys.ErrHoldGone) {
		if err = h.Restore(bounded, plan.Call); err == nil {
			err = h.KeepFor(bounded, life)
		}
	}
	return err
}

// RecordJob sends the record of a job. The table keeps one row for a call and its time, so it may be sent again.
func (g *Gateway) RecordJob(ctx context.Context, plan JobPlan, row map[string]any) error {
	bounded, cancel := context.WithTimeout(ctx, cacheLimit)
	defer cancel()
	return g.Queue.Publish(bounded, Settled, plan.Actor, row)
}
