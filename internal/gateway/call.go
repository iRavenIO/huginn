package gateway

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"

	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/choose"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/guards"
	"github.com/iRavenIO/huginn/internal/meterkeys"
	"github.com/iRavenIO/huginn/internal/rules"
)

// The native paths of each driver whose whole cost is in their answer. Others could start work that the
// provider bills later, which nothing here would count.
var nativePaths = map[string][]string{
	"anthropic": {"v1/messages"},
	"gemini":    {"generateContent"},
	"minimax":   {"chat/completions"},
}

// compatiblePaths are those of openai and of any driver that is not named above.
var compatiblePaths = []string{"completions", "moderations"}

func native(driverName, path string) bool {
	paths, ok := nativePaths[driverName]
	if !ok {
		paths = compatiblePaths
	}
	return slices.Contains(paths, path)
}

// call is one call from its start to its settlement.
type call struct {
	g     *Gateway
	w     http.ResponseWriter
	r     *http.Request
	id    string
	start time.Time

	caller  credential.Caller
	index   *catalog.Index
	req     driver.Request
	name    string
	found   *domain.DocName
	wishes  choose.Wishes
	tags    map[string]string
	rule    string // the id of the rule that matched
	useName string // the name the rule gave, in place of the asked one
	// outputGuards are those that look at the answer (step 13).
	outputGuards guards.Set

	hasTools, hasImages bool
	noStore             bool         // the answer cache is left alone (step 8)
	est                 driver.Usage // the output is that of one answer
	answers             int64
	taken               int64 // the room the body has
	cut                 bool  // the answer did not end as the provider meant it to: the caller left, or the gateway ended it
	list                []choose.Candidate
	current             choose.Candidate
	// estimated is the candidate whose split counters took the estimate.
	estimated choose.Candidate

	held   *holding
	ticket *meterkeys.Ticket
	full   *meterkeys.Cell // the ceiling that last refused a hold
	wait   int             // the seconds until a provider without room has some
	// lost is what the tries cost that the provider received and did not answer.
	lost, lostInput int64
	// spent is what the call costs. usage is what it was counted from.
	spent     int64
	usage     driver.Usage
	tries     []map[string]any
	firstByte time.Duration
	took      time.Duration // of the whole call, read once for its usage and its trace
	errorCode string
	// again is what this call knows of its refusal beyond the code, and retry what its caller was told.
	again  again
	retry  string
	status string // ok, error or refused

	tr tracing
	// ctx ends when the caller leaves or the service stops.
	ctx context.Context
	// wished says that the call carries a wish about its route, which is not cached.
	wished bool
	// chainOnly says that the caller pins a model by the narrow right, so none outside the chain.
	chainOnly bool
	cache     answering
	// runID is the id of the counter of the call's run, when it has a ceiling or a frame, and only the routes that the
	// frame leaves it.
	runID string
	only  []string
	// runCell is the cell of the ceiling of the call's run, when it has one.
	runCell *meterkeys.Cell
	// runUsed is what was counted in it when this call last heard of it.
	runUsed int64
	// failed is the error that was answered.
	failed *errs.Error
	// job is set for a job, whose body is read by the driver of its kind.
	asJob *jobCall
	// guarded is set in the call of a model guard: the name of the call it guards.
	guarded string
	// onTrial is a request of a try on past calls. under is the cap it takes from, capHeld what it holds of it,
	// over says that it did not fit.
	onTrial bool
	// wasSent is set once a request left for a provider.
	wasSent bool
	// pricing is a call that is never sent: only what it would cost is asked.
	pricing bool
	// mostInput is the most tokens that the text of a request of a try can be. It bounds money only: the limits a
	// minute count the estimate, as for any call.
	mostInput int64
	under     *guards.Cap
	capHeld   int64
	overCap   bool
	// What the calls of the model guards cost, and the tokens they used.
	guardCredits, judged int64
	// trial is set for a try: nothing is counted, held, logged or sent, and what was decided is kept in it.
	trial *trial
}

// Handle runs the steps of a call. Whatever happens once a hold is made, it is settled
// exactly once by the deferred end.
func (g *Gateway) Handle(w http.ResponseWriter, r *http.Request, door driver.Door) {
	c := &call{g: g, w: w, r: r, id: ids.New(domain.PrefixCall), start: g.Clock.Now(), status: "ok",
		caller: credential.From(r.Context()), req: driver.Request{Door: door}}
	if door == driver.DoorNative {
		c.req.Path = r.PathValue("path")
	}
	h := w.Header()
	h.Set("Odin-Call-Id", c.id)
	h.Set("Odin-Cache", "off")

	if !g.admit() {
		c.refuse(errs.New("queue_unavailable"))
		return
	}
	defer g.leave()
	// Runs after the settlement, and before the call leaves, so that a stopping service waits for it.
	defer c.trace()
	// The room of the body is given back on every way out.
	defer func() { g.free(c.taken) }()
	ctx, cancel := context.WithCancelCause(r.Context())
	defer cancel(nil)
	c.ctx = ctx
	defer context.AfterFunc(g.stopping, func() { cancel(errStopping) })()
	defer c.release()
	defer c.settle()

	switch err := c.decide(); {
	case errors.Is(err, errLeft):
		c.left(ctx, false)
		return
	case err != nil:
		c.refuse(err)
		return
	case c.cache.hit != nil:
		c.serveHit()
		return
	}
	c.watch()
	stopRenew := c.renew(ctx, cancel)
	defer stopRenew()
	c.run(ctx, cancel)
}

// decide takes the call through steps 2 to 10: all that is decided before a provider is asked. A call that the
// cache answers ends at step 8. A try goes the same way (try.go), so what it says is what a call would get.
func (c *call) decide() error {
	for _, step := range []struct {
		name string
		do   func() error
	}{
		{"read", c.read}, {"limits", c.limits}, {"rules", c.rules}, {"wishes", c.wish}, {"name", c.resolve},
		{"guards", c.guardInput}, {"cache", c.cached}, {"chain", c.candidates}, {"ceilings", func() error { return c.reserve(c.ctx) }},
	} {
		err := step.do()
		c.trial.did(step.name, err)
		if err != nil || c.cache.hit != nil {
			return err
		}
	}
	return nil
}

// limits is step 3: the limits a minute, and the ceiling of the run, so that every answer after it can tell it.
func (c *call) limits() error {
	if err := c.rate(); err != nil {
		return err
	}
	return c.ofRun()
}

// body reads the caller's body, taking room as the bytes arrive. It must arrive within the gateway's time: the
// deadline is taken away only when it did, so that the rest of a refused one is not waited for.
func (c *call) body(limit int64) ([]byte, error) {
	rc := http.NewResponseController(c.w)
	_ = rc.SetReadDeadline(time.Now().Add(c.g.bodyWait))
	var out bytes.Buffer
	chunk := make([]byte, 32<<10)
	for {
		n, err := c.r.Body.Read(chunk)
		if int64(out.Len()+n) > limit {
			return nil, errs.New("body_too_large")
		}
		if n > 0 {
			if !c.g.take(int64(n)) {
				return nil, errs.New("rate_limited", map[string]any{"retry_after": 1})
			}
			c.taken += int64(n)
			out.Write(chunk[:n])
		}
		switch {
		case errors.Is(err, io.EOF):
			_ = rc.SetReadDeadline(time.Time{})
			return out.Bytes(), nil
		case err != nil:
			c.again.retry = retryYes // it did not arrive whole or in time
			return nil, errs.New("invalid_request", map[string]any{"field": "body"})
		}
	}
}

// asks reads the members of a body and the name it asks for, which is empty when there is none.
func asks(body []byte) (doc driver.Document, top []driver.Member, name string, ok bool) {
	doc, err := driver.Parse(body)
	if err != nil {
		return doc, nil, "", false
	}
	if top, err = doc.Members(doc.Root(), nil); err != nil {
		return doc, nil, "", false
	}
	if s, found := driver.Find(top, "model"); found {
		name, _ = doc.String(s)
	}
	return doc, top, name, true
}

// read is step 2: the body,the door, the name, whether it streams and the estimate.
func (c *call) read() error {
	c.index = c.g.Catalogue()
	if c.index == nil {
		return errs.New("meter_unavailable")
	}
	limit := c.g.Settings.Int("huginn.call.max_body_mb") << 20
	if c.r.ContentLength > limit {
		return errs.New("body_too_large")
	}
	body, err := c.body(limit)
	if err != nil {
		return err
	}
	c.req.Body, c.req.Header = body, c.r.Header
	doc, top, name, ok := asks(body)
	if !ok {
		return errs.New("invalid_request", map[string]any{"field": "body"})
	}
	if c.name = name; name == "" {
		return errs.New("invalid_request", map[string]any{"field": "model"})
	}
	tags, bad := rules.ReadTags(c.r.Header)
	if bad != "" {
		return errs.New("invalid_request", map[string]any{"field": bad})
	}
	c.tags = tags
	if s, ok := driver.Find(top, "stream"); ok {
		c.req.Stream = doc.Raw(s) == "true"
	}

	return c.estimate()
}

// estimate is what the call may use, as the driver of the door sees its body.
func (c *call) estimate() error {
	estimator, ok := c.estimator()
	if !ok {
		return errs.New("name_not_found")
	}
	e, err := estimator.Estimate(c.req)
	if err != nil {
		return err
	}
	output := e.MaxOutputTokens
	if c.req.Door == driver.DoorNative {
		if !native(c.r.PathValue("driver"), c.req.Path) {
			return errs.New("invalid_request", map[string]any{"field": "path"})
		}
		if c.req.Stream {
			return errs.New("invalid_request", map[string]any{"field": "stream"})
		}
		e.InputTokens = driver.CharTokens(int64(utf8.RuneCount(c.req.Body)))
	}
	if output <= 0 {
		output = c.g.Settings.Int("huginn.meter.default_output_tokens")
	}
	if c.req.Door == driver.DoorEmbeddings || c.req.Path == "moderations" {
		output = 0
	}
	c.est, c.hasTools, c.hasImages = e.Other, e.HasTools, e.HasImages
	c.est.InputToken, c.est.OutputToken, c.answers = e.InputTokens, output, e.Answers
	return nil
}

// estimator is a driver that serves this door itself; for the native door, the one of the address.
func (c *call) estimator() (driver.Driver, bool) {
	if c.req.Door == driver.DoorNative {
		return c.g.Drivers.Get(c.r.PathValue("driver"))
	}
	return c.g.Drivers.ForDoor(c.req.Door)
}

// rules is step 4: the first rule that matches.
func (c *call) rules() error {
	if len(c.index.Rules) == 0 {
		return nil
	}
	in := c.facts()
	if err := c.owner(&in); err != nil {
		return err
	}
	names := rules.Holding(c.index.Catalogue, c.name, c.g.Settings.Bool("huginn.names.model_slugs"))
	r, checked := rules.Evaluate(c.index.Rules, rules.Facts(in), rules.Aliases(in, names)...)
	if c.trial != nil {
		c.trial.rule, c.trial.checked = r, checked
	}
	if r == nil {
		return nil
	}
	c.rule = r.ID
	c.w.Header().Set("Odin-Rule", r.ID)
	if r.Then.Refuse != "" {
		return errs.New("rule_refused", map[string]any{"reason": r.Then.Refuse})
	}
	c.useName, c.wishes.Policy = r.Then.UseName, r.Then.UsePolicy
	return nil
}

// owner adds what the credential does not say of its user and the published record does, when a rule reads it:
// for a user's own key the role and the attributes, and for a user's token without attributes the attributes, as
// a token goes without them when they would make it too long. They are for rules alone. Without the record the
// rules cannot be judged, and the call is refused: a restriction never falls away.
func (c *call) owner(in *rules.Input) error {
	key := in.Caller == "user_key" && rules.NeedsRecord(c.index.Rules)
	token := c.caller.Kind == credential.User && len(c.caller.Attrs) == 0 && rules.NeedsAttrs(c.index.Rules)
	if !key && !token {
		return nil
	}
	var rec credential.Published
	var found bool
	var err error
	switch {
	case c.trial != nil:
		rec, found = c.trial.record, true
	case c.g.Users != nil:
		rec, found, err = c.g.Users(c.ctx, c.caller.User)
	}
	switch {
	case err != nil:
		return errs.New("cache_unavailable")
	case !found:
		return errs.New("forbidden", map[string]any{"reason": "no_user_record"})
	}
	if key {
		in.User.Role = rec.Role
	}
	in.User.Attrs = rec.Attrs
	return nil
}

// facts is what a rule may look at. A token gives its user's role, groups and attributes (owner adds attributes
// that it left out). A key that names a user gives those of the published record. A user's own key gives the
// groups of its record (owner adds the rest).
func (c *call) facts() rules.Input {
	kind, role := c.callerKind(), c.caller.Role
	known := c.caller.Kind == credential.User || kind == "user_key"
	// For a rule, an installation key that names a user is still a key. A user's own key never holds this scope.
	if slices.Contains(c.caller.Scopes, credential.ActForUser) {
		kind, role, known = "key", c.caller.ActingRole, c.caller.User != ""
	}
	in := rules.Input{Name: c.name, Door: string(c.req.Door), Stream: c.req.Stream, HasTools: c.hasTools,
		HasImages: c.hasImages, InputTokens: c.est.InputToken, Caller: kind, Key: c.caller.Key, Tags: c.tags}
	if c.caller.User != "" {
		in.User = &rules.User{Role: role, Groups: c.caller.Groups, Attrs: c.caller.Attrs}
		if known && in.User.Groups == nil {
			in.User.Groups = []string{}
		}
	}
	return in
}

// wish is step 5: the headers about the route need the right to override, and an empty one counts as not sent.
// The narrow right to the same model opens odin-model alone, for a model of the chain. The tags were read with the
// body.
func (c *call) wish() error {
	h := c.r.Header
	c.noStore = noStore(h)
	policy, model, provider, only := h.Get("Odin-Policy"), h.Get("Odin-Model"), h.Get("Odin-Provider"), h.Get("Odin-No-Fallback")
	if policy == "" && model == "" && provider == "" && only == "" {
		return nil
	}
	c.wished = true
	if (authz.Rule{Permission: override}).Decide(c.caller) != nil {
		if policy != "" || provider != "" || only != "" || (authz.Rule{Permission: sameModel}).Decide(c.caller) != nil {
			return errs.New("override_not_allowed")
		}
		c.chainOnly = true
	}
	switch {
	case policy != "" && !slices.Contains(choose.Policies, policy):
		return errs.New("invalid_request", map[string]any{"field": "odin-policy"})
	case only != "" && only != "1":
		return errs.New("invalid_request", map[string]any{"field": "odin-no-fallback"})
	}
	// A wish of a policy goes over the rule's.
	c.wishes = choose.Wishes{Model: model, Provider: provider, NoFallback: only == "1",
		Policy: cmp.Or(policy, c.wishes.Policy)}
	return nil
}

// noStore tells whether the caller asked for the answer cache to be left alone.
func noStore(h http.Header) bool { return h.Get("Odin-Cache") == "no-store" }

// seesAll is true for an installation key that names no user.
func seesAll(c credential.Caller) bool { return c.Kind == credential.Key && c.User == "" }

// resolve is step 6. A name that is not visible answers exactly as one that does not exist. A name that a rule
// gave is not checked for who may see it: the rule is the decision of somebody who may write names.
func (c *call) resolve() error {
	name, ruled := c.name, c.useName != ""
	if ruled {
		name = c.useName
	}
	n, ok := choose.Find(c.index, name, c.g.Settings.Bool("huginn.names.model_slugs"), choose.Asker{
		Groups: c.caller.Groups, SeesAll: ruled || seesAll(c.caller),
		AnyModel: ruled || (authz.Rule{Permission: anyModel}).Decide(c.caller) == nil,
	})
	if !ok || !choose.Visible(n, c.caller.Groups, ruled || seesAll(c.caller)) {
		return errs.New("name_not_found")
	}
	c.found = n
	return nil
}

// candidates is step 9.
func (c *call) candidates() error {
	q := choose.Query{Door: c.req.Door, Drivers: c.g.Drivers, Est: c.est, Answers: c.answers, Wishes: c.wishes, Only: c.only}
	if c.req.Door == driver.DoorNative {
		q.Driver = c.r.PathValue("driver")
	}
	if c.asJob != nil {
		q.Kind, q.Requests = c.asJob.kind, c.asJob.requests
	}
	c.shared(c.r.Context(), &q)
	q.Room = c.room(c.r.Context())
	from, err := c.chain()
	if err != nil {
		return err
	}
	res := choose.Candidates(c.index, from, q)
	// A try under a ceiling holds what its request can cost at most, not what it is likely to.
	if c.onTrial {
		for i, x := range res.Candidates {
			res.Candidates[i].EstCredits = max(x.EstCredits,
				choose.Most(x.Route, max(c.est.InputToken, c.mostInput), choose.Output(c.est.OutputToken, x.Model.OutputTokens, c.answers)))
		}
	}
	for _, model := range res.NoPrice {
		c.priceMissing(model)
	}
	switch {
	case len(res.Candidates) > 0:
		c.list = res.Candidates
		return nil
	// A wished model that nothing serves is not the fault of the name.
	case !res.Serves && c.wishes.Model == "":
		return errs.New("name_not_found")
	case res.Busy:
		return c.noRoom()
	case res.Unpriced:
		return errs.New("price_missing")
	case res.Framed:
		c.again.retry = retryNo
		return errs.New("model_unavailable", map[string]any{"reason": "frame"})
	case res.Opens > 0:
		c.again.after = seconds(res.Opens)
	default:
		c.again.retry = retryNo // no route does what the call needs
	}
	return errs.New("model_unavailable")
}

// chain is where the candidates come from: the name, or, for a wished model that it does not hold, that model
// alone under the name. Only the rights to override and to any model open that, and without them nobody learns what
// there is.
func (c *call) chain() (*domain.DocName, error) {
	if c.wishes.Model == "" {
		return c.found, nil
	}
	m, ok := c.index.BySlug[c.wishes.Model]
	if ok && slices.ContainsFunc(c.found.Models, func(x domain.NameModel) bool { return x.Model == m.ID }) {
		return c.found, nil
	}
	if !c.mayLeaveChain() {
		return nil, errs.New("override_not_allowed")
	}
	if !ok || !m.Enabled {
		c.again.retry = retryNo
		return nil, errs.New("model_unavailable")
	}
	one := *c.found
	one.Policy, one.Models = "priority", []domain.NameModel{{Model: m.ID, Weight: 1}}
	return &one, nil
}

// refuse answers an error in the shape of the door.
func (c *call) refuse(err error) {
	var e *errs.Error
	if !errors.As(err, &e) {
		logx.Event(c.r.Context(), "call.failed", logx.ErrorKind("unexpected"))
		e = errs.New("internal_error")
	}
	c.errorCode = e.Code
	c.tellRefusal(e)
	if c.status == "ok" {
		c.status = "refused"
	}
	c.failed = e
	c.tellRetry(c.advise(e))
	c.w.Header().Set("Content-Type", "application/json")
	c.w.WriteHeader(e.Status)
	body := c.errorBody(e)
	n, _ := c.w.Write(body)
	c.sent(body[:n])
}

// errorBody is the error as the door's library reads it, with our own code in it.
func (c *call) errorBody(e *errs.Error) []byte {
	d, ok := c.estimator()
	if !ok {
		d, _ = c.g.Drivers.Get(c.g.Drivers.Names()[0])
	}
	body := d.ErrorBody(c.req.Door, e.Status, e.Code, e.Message)
	if len(e.Details) == 0 {
		return body
	}
	// The shape of a door may have members beside "error".
	var v map[string]any
	if json.Unmarshal(body, &v) != nil {
		return body
	}
	inner, ok := v["error"].(map[string]any)
	if !ok {
		return body
	}
	inner["details"] = e.Details
	out, err := json.Marshal(v)
	if err != nil {
		return body
	}
	return out
}

// callerKind is user (a token), user_key or key. A run that acts for a user counts as that user's key: it is a program, and
// a rule about such keys holds for it too.
func (c *call) callerKind() string {
	switch {
	case c.caller.Kind == credential.User:
		return "user"
	case strings.HasPrefix(c.caller.User, "usr_"):
		return "user_key"
	}
	return "key"
}

// secrets are the caller's credential and the keys of the providers that were tried.
func (c *call) secrets() (out []string) {
	if _, raw, ok := strings.Cut(c.r.Header.Get("Authorization"), " "); ok {
		out = append(out, raw)
	}
	for _, t := range c.tr.tries {
		if s, ok := c.index.Secret(t.Provider); ok {
			out = append(out, s)
		}
	}
	return out
}

// settle is step 14: the hold is replaced by the real cost and the record of the call is published.
func (c *call) settle() {
	if c.held == nil {
		return
	}
	hold := c.held.take()
	if hold == nil {
		return
	}
	c.tr.settled, c.tr.held = true, hold.Amount()
	// The estimate gives way, where it was counted, to what the call cost, at the one that served.
	c.split(c.estimated, -c.estimated.EstCredits)
	c.split(c.current, c.spent)
	c.took = c.g.Clock.Now().Sub(c.start)
	actor := c.actor()
	// A call that ends by a panic is not a success.
	if v := recover(); v != nil {
		c.status, c.errorCode = "error", "internal_error"
		c.g.keep(&pending{hold: hold, cost: c.spent, row: c.row(), actor: actor})
		panic(v)
	}
	c.g.keep(&pending{hold: hold, cost: c.spent, row: c.row(), actor: actor})
}

// actor is who the call's record names as having done it.
func (c *call) actor() queue.Actor {
	if c.caller.Key != "" {
		return queue.Actor{Kind: "key", ID: c.caller.Key}
	}
	return queue.Actor{Kind: "user", ID: c.caller.User}
}

// row is the record of the call, with the columns of the table of usage.
func (c *call) row() map[string]any {
	u := c.usage
	u.InputToken += c.lostInput
	estimated := 0
	if u.Estimated || c.lost > 0 {
		estimated = 1
	}
	groups := c.caller.Groups
	if groups == nil {
		groups = []string{}
	}
	row := map[string]any{
		"call": c.id, "at": c.start.UTC().Format("2006-01-02 15:04:05.000"), "tenant": c.g.Tenant,
		"user": c.caller.User, "groups": groups, "key": c.caller.Key, "client": c.caller.Client,
		"caller": c.callerKind(), "name": c.found.Name, "door": string(c.req.Door), "rule": c.rule,
		"policy": cmp.Or(c.wishes.Policy, c.found.Policy), "tries": min(len(c.tries), 255), "cached": 0, "estimated": estimated,
		"status": c.status, "error_code": c.errorCode, "retry": c.retry,
		"duration_ms": c.took.Milliseconds(), "first_byte_ms": c.firstByte.Milliseconds(),
		"input_token": u.InputToken, "cached_input_token": u.CachedInputToken, "cache_write_token": u.CacheWriteToken,
		"output_token": u.OutputToken, "reasoning_token": u.ReasoningToken, "image": u.Image,
		"audio_second": u.AudioSecond, "video_second": u.VideoSecond, "character": u.Character, "request": u.Request,
		"stands_for": 0, "credits": c.spent, "guard_credits": 0, "saved_credits": 0, "tags": tags(c.tags, c.secrets(), levelFacts), "job": "",
		"model": "", "provider": "", "route": "",
	}
	// A guard's call has a record of its own, under the name of the call it guards, and no credits of a call.
	if c.guarded != "" {
		row["door"], row["name"], row["credits"], row["guard_credits"] = "guard", c.guarded, 0, c.spent
	}
	if c.onTrial {
		row["policy"] = trialPolicy
	}
	row["run"], row["run_ceiling"] = c.runID, 0
	if c.runCell != nil {
		row["run_ceiling"] = c.runCell.Limit
	}
	row["refused_by"] = ""
	if c.full != nil && c.errorCode == "ceiling_reached" {
		row["refused_by"] = c.full.Kind + ":" + c.full.ID + ":" + c.full.Window
	}
	if c.current.Route != nil {
		row["model"], row["provider"], row["route"] = c.current.Model.Slug, c.current.Provider.ID, c.current.Route.ID
	}
	return row
}

// count prices what was used at the present candidate's prices and adds the tries that were lost. A usage with
// no price, or a cost that no counter can hold, costs what is held now: one odd answer of a provider must not
// fill a ceiling. It is never less than what the priced units cost, where that can be counted.
func (c *call) count() {
	cost, priced := choose.Cost(c.current.Route, c.usage)
	if priced && !choose.TooLarge(cost) && !choose.TooLarge(c.lost+cost) {
		c.spent = c.lost + cost
		return
	}
	if priced {
		logx.Event(context.WithoutCancel(c.r.Context()), "huginn.cost.implausible")
	} else {
		c.priceMissing(c.current.Model.ID)
	}
	c.usage.Estimated = true
	c.spent = c.lost
	if h := c.held.get(); h != nil {
		c.spent = max(c.spent, h.Amount())
	}
	if !choose.TooLarge(cost) && !choose.TooLarge(c.lost+cost) {
		c.spent = max(c.spent, c.lost+cost)
	}
}

// atLeastHeld makes the call cost no less than what is held now.
func (c *call) atLeastHeld() {
	if h := c.held.get(); h != nil {
		c.spent = max(c.spent, h.Amount())
	}
}

// lose counts a try that the provider received and did not answer: it may be billed. A try that timed out
// counts as what was held for it, any other as its input.
func (c *call) lose(cand choose.Candidate, timedOut bool) {
	cost, _ := choose.Cost(cand.Route, driver.Usage{InputToken: max(c.est.InputToken, c.mostInput)})
	if timedOut {
		cost = max(cost, cand.EstCredits)
	}
	if choose.TooLarge(cost) || choose.TooLarge(c.lost+cost) {
		return // the estimate was held, so this cannot be
	}
	c.lost += cost
	c.lostInput += c.est.InputToken
	c.spent = c.lost
}

// models lists the names the caller may see, each with its doors and the number of its models.
func (g *Gateway) models(w http.ResponseWriter, r *http.Request) error {
	i := g.Catalogue()
	if i == nil {
		return errs.New("meter_unavailable")
	}
	caller := credential.From(r.Context())
	names := []string{}
	for name, n := range i.ByName {
		if n.Enabled && choose.Visible(n, caller.Groups, seesAll(caller)) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	data := []map[string]any{}
	for _, name := range names {
		doors, models := served(i, i.ByName[name])
		data = append(data, map[string]any{"id": name, "object": "model", "created": 0, "owned_by": "huginn",
			"doors": doors, "models": models})
	}
	b, err := json.Marshal(map[string]any{"object": "list", "data": data})
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(b)
	return nil
}

// served gives the doors that the enabled models of a name serve, those of its first model first and in their order,
// and how many enabled models it has.
func served(i *catalog.Index, n *domain.DocName) (doors []string, models int) {
	chain := slices.Clone(n.Models)
	slices.SortStableFunc(chain, func(a, b domain.NameModel) int { return cmp.Compare(a.Priority, b.Priority) })
	doors = []string{}
	for _, x := range chain {
		at := slices.IndexFunc(i.Catalogue.Models, func(m domain.DocModel) bool { return m.ID == x.Model })
		if at < 0 || !i.Catalogue.Models[at].Enabled {
			continue
		}
		models++
		for _, door := range i.Catalogue.Models[at].Doors {
			if !slices.Contains(doors, door) {
				doors = append(doors, door)
			}
		}
	}
	return doors, models
}
