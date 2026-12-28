package gateway

// What a call would get. A try goes through decide, as a call does, and through the
// request to the first provider, which is made and thrown away. Here is only what is noted on the way and what
// can be said of it.

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"

	"github.com/iRavenIO/huginn/internal/choose"
	"github.com/iRavenIO/huginn/internal/guards"
	"github.com/iRavenIO/huginn/internal/meterkeys"
	"github.com/iRavenIO/huginn/internal/rules"
)

// trial is what a try notes of its call.
type trial struct {
	record credential.Published // of the user, or what stands in its place
	// refused is what the door says to the key. untold says that Heimdall did not tell of a named key.
	refused *errs.Error
	untold  bool

	steps    []stepSaid
	subjects []meterkeys.Subject
	rule     *rules.Rule
	checked  []rules.Checked
	asked    []string // the model guards that would have asked
	drew     bool
	list     []choose.Candidate
	full     []string // the routes left out for the budget of their provider
	cells    []meterkeys.Cell
	// noRequest says that no request can be made to the first candidate. What follows depends on the others.
	noRequest bool
	// noAddress says that the address of the first candidate may not be reached, or cannot be judged now.
	noAddress bool
	reached   map[string]bool // what is known of an address
}

// did notes a step. A call that is no try has nobody to tell.
func (t *trial) did(step string, err error) {
	if t == nil {
		return
	}
	result := "passed"
	if err != nil {
		result = "refused"
	}
	t.steps = append(t.steps, stepSaid{step, result})
}

func (t *trial) skipped(cand choose.Candidate) {
	if t != nil {
		t.full = append(t.full, cand.Route.ID)
	}
}

// draw never gives the tenth of the calls that goes by priority; sure looks at whether that matters.
func (t *trial) draw() float64 {
	t.drew = true
	return 1
}

// The answer of a try. It holds ids, counts and settings, and no text of the call.
type (
	stepSaid struct {
		Step   string `json:"step"`
		Result string `json:"result"`
	}
	errorSaid struct {
		Status  int            `json:"status"`
		Code    string         `json:"code"`
		Message string         `json:"message"`
		Details map[string]any `json:"details"`
	}
	estimateSaid struct {
		Input   int64 `json:"input_tokens"`
		Output  int64 `json:"output_tokens"`
		Answers int64 `json:"answers"`
	}
	limitSaid struct {
		SubjectKind string  `json:"subject_kind"`
		RPM         *int64  `json:"rpm"`
		TPM         *int64  `json:"tpm"`
		Concurrent  *int64  `json:"concurrent"`
		Stops       *string `json:"stops"`
	}
	ruleSaid struct {
		ID   string     `json:"id"`
		Then rules.Then `json:"then"`
	}
	nameSaid struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	}
	foundSaid struct {
		Action   string `json:"action"`
		Detector string `json:"detector,omitempty"`
		Reason   string `json:"reason,omitempty"`
	}
	inputSaid struct {
		Guard  string      `json:"guard"`
		Action string      `json:"action"`
		Result string      `json:"result"`
		Found  []foundSaid `json:"found"`
	}
	outputSaid struct {
		Guard  string `json:"guard"`
		Action string `json:"action"`
	}
	candidateSaid struct {
		Model      string `json:"model"`
		Provider   string `json:"provider"`
		Route      string `json:"route"`
		Credits    int64  `json:"estimated_credits"`
		First      bool   `json:"first"`
		BudgetFull bool   `json:"budget_full"`
	}
	ceilingSaid struct {
		SubjectKind string    `json:"subject_kind"`
		SubjectID   string    `json:"subject_id"`
		Window      string    `json:"window"`
		Limit       int64     `json:"limit_credits"`
		Settled     int64     `json:"settled"`
		Held        int64     `json:"held"`
		ResetsAt    time.Time `json:"resets_at"`
		Stops       bool      `json:"stops"`
	}
	triedCall struct {
		Version   int64           `json:"version"`
		Outcome   string          `json:"outcome"`
		Error     *errorSaid      `json:"error"`
		DependsOn []string        `json:"depends_on"`
		Steps     []stepSaid      `json:"steps"`
		Estimate  *estimateSaid   `json:"estimate"`
		Limits    []limitSaid     `json:"limits"`
		Rules     []rules.Checked `json:"rules"`
		Rule      *ruleSaid       `json:"rule"`
		Name      *nameSaid       `json:"name"`
		Guards    struct {
			Input  []inputSaid  `json:"input"`
			Output []outputSaid `json:"output"`
		} `json:"guards"`
		Changed    bool            `json:"question_changed"`
		Cache      string          `json:"cache"`
		Candidates []candidateSaid `json:"candidates"`
		Ceilings   []ceilingSaid   `json:"ceilings"`
	}
)

// try takes the call as far as the request to the first provider. The refusal is what the caller would get.
func (c *call) try() (*errs.Error, error) {
	err := doorRule.Decide(c.caller)
	// A key is judged by the reader of credentials before any route is.
	if c.trial.refused != nil {
		err = c.trial.refused
	}
	c.trial.did("access", err)
	if err == nil {
		err = c.decide()
	}
	if err == nil {
		var address string
		address, err = c.request(c.current)
		if err == nil {
			c.trial.did("request", nil)
			c.trial.noAddress = !c.reaches(address)
		} else if refused := (*errs.Error)(nil); errors.As(err, &refused) {
			c.trial.did("request", err)
		} else {
			c.trial.noRequest, err = true, nil
		}
	}
	if c.ctx.Err() != nil {
		return nil, errs.New("cache_unavailable")
	}
	var refused *errs.Error
	if err != nil && !errors.As(err, &refused) {
		return nil, err
	}
	return refused, nil
}

// request makes the request to a candidate, throws it away and tells where it would go.
func (c *call) request(cand choose.Candidate) (address string, err error) {
	d, _ := c.g.Drivers.Get(cand.Provider.Driver)
	r, err := c.build(c.ctx, d, cand)
	if err != nil {
		return "", err
	}
	return r.URL.Scheme + "://" + r.URL.Host, nil
}

// reaches tells whether the gateway would connect to an address, by the rule that its connections are made with.
// The name is looked up and nothing is connected.
func (c *call) reaches(address string) bool {
	known, ok := c.trial.reached[address]
	if !ok {
		known = c.g.reach(c.ctx, address, c.g.AllowPrivate != nil && c.g.AllowPrivate()) == nil
		if c.trial.reached == nil {
			c.trial.reached = map[string]bool{}
		}
		c.trial.reached[address] = known
	}
	return known
}

// The words of this program in which a refusal names a place in the question. A driver may name one by the
// caller's own word, which is text of the question, so any other is left out.
var placesSaid = strings.Fields(`
	arguments audio background best_of body cache_ttl candidateCount candidatecount content custom_id dimensions door
	duration encoding_format fallbacks frequency_penalty image_config image_source image_type image_url
	inference_geo input instructions logit_bias logprobs max_completion_tokens max_output_tokens max_tokens
	maxoutputtokens messages metadata modalities model n odin-no-fallback odin-policy odin-run-ceiling odin-tag-run parallel_tool_calls params
	path prediction presence_penalty prompt reasoning_effort requests resolution response_format
	response_modalities role seconds seed server_tool service_tier speech_config speed stop store stream
	stream_options system system_after_messages system_image temperature thinking token_input tool_call_id
	tool_calls tool_choice tool_result_after_content tool_result_image tools top_k top_logprobs top_p user
	verbosity web_search_options`)

// detailsSaid are the details of a refusal that a try repeats. The others come from settings and counters.
func detailsSaid(from map[string]any) map[string]any {
	out := map[string]any{}
	for _, name := range []string{"detector", "guard", "limit", "reason", "resets_at", "retry_after", "subject_kind", "window"} {
		if v, ok := from[name]; ok {
			out[name] = v
		}
	}
	for _, name := range []string{"feature", "field"} {
		if v, ok := from[name].(string); ok && slices.Contains(placesSaid, v) {
			out[name] = v
		}
	}
	return out
}

// outcome is what can be said for certain, and what the rest depends on.
func (c *call) outcome(refused *errs.Error) (outcome string, depends []string) {
	t := c.trial
	depends = []string{}
	add := func(what string, is bool) bool {
		if is {
			depends = append(depends, what)
		}
		return is
	}
	untold := add("key", t.untold)
	guard := add("model_guard", len(t.asked) > 0)
	cached := add("cache", c.cache.key != "")
	pinned := c.wishes.NoFallback || slices.ContainsFunc(t.list, func(x choose.Candidate) bool { return x.Probe })
	drawn := add("draw", t.drew && len(t.list) > 0 && (len(t.list) > 1 || pinned))
	provider := add("provider", t.noRequest)
	address := add("address", t.noAddress)
	unsure := provider || address || drawn && (pinned || !c.sameForAll())
	if untold {
		return "unknown", depends
	}
	if refused == nil {
		if guard || unsure {
			return "unknown", depends
		}
		return "allowed", depends
	}
	// An answer kept earlier is served before the chain is looked at, and what a guard's model costs and tells
	// of its routes changes the chain.
	if late := slices.Contains([]string{"chain", "ceilings", "request"}, t.steps[len(t.steps)-1].Step); late && (guard || cached || unsure) {
		return "unknown", depends
	}
	return "refused", depends
}

// sameForAll tells whether the call gets the same whichever candidate comes first. One whose provider has no
// budget left gives way to the next.
func (c *call) sameForAll() bool {
	results := map[string]bool{}
	cells, full := c.trial.cells, c.full
	defer func() { c.trial.cells, c.full = cells, full }()
	for _, cand := range c.trial.list {
		_, err := c.hold(c.ctx, cand)
		if budgetFull(err) {
			continue
		}
		address := ""
		if err == nil {
			address, err = c.request(cand)
		}
		var e *errs.Error
		switch {
		case err == nil && !c.reaches(address):
			return false
		case err == nil:
			results[""] = true
		case errors.As(err, &e):
			results[e.Code] = true
		default:
			return false
		}
	}
	return len(results) <= 1
}

// tell is the whole answer. body is the question as it came.
func (c *call) tell(ctx context.Context, refused *errs.Error, body []byte, named func(id string) string) (*triedCall, error) {
	t := c.trial
	out := &triedCall{Version: c.index.Catalogue.Version, Steps: t.steps, Limits: []limitSaid{}, Rules: t.checked, Cache: "off",
		Candidates: []candidateSaid{}, Ceilings: []ceilingSaid{}}
	out.Outcome, out.DependsOn = c.outcome(refused)
	last := t.steps[len(t.steps)-1].Step
	if refused != nil {
		out.Error = &errorSaid{refused.Status, refused.Code, refused.Message, detailsSaid(refused.Details)}
	}
	if slices.Contains(t.steps, stepSaid{"read", "passed"}) {
		out.Estimate = &estimateSaid{c.est.InputToken, c.est.OutputToken, max(c.answers, 1)}
	}
	for _, s := range t.subjects {
		l := limitSaid{SubjectKind: s.Kind, RPM: s.RPM, TPM: s.TPM, Concurrent: s.Concurrent}
		if refused != nil && last == "limits" && refused.Details["subject_kind"] == s.Kind {
			which, _ := refused.Details["limit"].(string)
			l.Stops = &which
		}
		if l.RPM != nil || l.TPM != nil || l.Concurrent != nil {
			out.Limits = append(out.Limits, l)
		}
	}
	if out.Rules == nil {
		out.Rules = []rules.Checked{}
	}
	if t.rule != nil {
		out.Rule = &ruleSaid{t.rule.ID, t.rule.Then}
	}
	if c.found != nil {
		out.Name = &nameSaid{c.found.ID, c.found.Name}
		out.Changed = !bytes.Equal(body, c.req.Body)
	}
	out.Guards.Input, out.Guards.Output = c.guardsSaid(refused)
	if c.cache.key != "" {
		out.Cache = "possible"
	}
	for _, x := range t.list {
		full := slices.Contains(t.full, x.Route.ID)
		out.Candidates = append(out.Candidates, candidateSaid{Model: x.Model.Slug, Provider: x.Provider.ID, Route: x.Route.ID,
			Credits: x.EstCredits, First: refused == nil && c.current.Route != nil && c.current.Route.ID == x.Route.ID, BudgetFull: full})
	}
	return out, c.ceilingsSaid(ctx, last == "ceilings" && refused != nil, named, out)
}

// guardsSaid is what each guard did, or did not come to.
func (c *call) guardsSaid(refused *errs.Error) (input []inputSaid, output []outputSaid) {
	input, output = []inputSaid{}, []outputSaid{}
	if c.found == nil {
		return input, output
	}
	by, over := "", false // the guard that refused, and whether the list is past it
	if refused != nil && refused.Code == "guard_refused" {
		by, _ = refused.Details["guard"].(string)
	}
	set := c.index.Guards.For(c.guardNames()...)
	// One that refuses because nobody can read it does so before any other looks.
	over = by != "" && !slices.ContainsFunc(set.Stage(guards.Input), func(g guards.Guard) bool { return g.ID == by })
	for _, g := range set {
		if g.Stage != guards.Input {
			continue
		}
		one := inputSaid{Guard: g.ID, Action: g.Action, Result: "passed", Found: []foundSaid{}}
		for _, f := range c.tr.guards {
			if f.Guard != g.ID || f.Verdict == "allow" {
				continue
			}
			if f.Verdict == "error" {
				f.Reason = guards.Failed
			} else if f.Action == guards.Mask {
				one.Result = "masked"
			} else if f.Action == guards.Flag && one.Result == "passed" {
				one.Result = "flagged"
			}
			one.Found = append(one.Found, foundSaid{f.Action, f.Detector, f.Reason})
		}
		switch {
		case g.ID == by:
			one.Result, over = "refused", true
		case slices.Contains(c.trial.asked, g.ID):
			one.Result = "not_run"
		case over && len(one.Found) == 0:
			one.Result = "not_reached"
		}
		input = append(input, one)
	}
	for _, g := range c.outputGuards {
		output = append(output, outputSaid{g.ID, g.Action})
	}
	return input, output
}

// ceilingsSaid adds the cells that the call would be held in, with what is used of them. named gives an id that
// the answer may show.
func (c *call) ceilingsSaid(ctx context.Context, stopped bool, named func(string) string, out *triedCall) error {
	cells := c.trial.cells
	if len(cells) == 0 {
		return nil
	}
	amounts, err := c.g.Meter.State(ctx, cells)
	if err != nil {
		return errs.New("cache_unavailable")
	}
	for i, x := range cells {
		one := ceilingSaid{SubjectKind: x.Kind, Window: x.Window, Limit: x.Limit, Settled: amounts[i].Settled, Held: amounts[i].Held,
			ResetsAt: x.ResetsAt.UTC(), Stops: stopped && c.full != nil && c.full.Kind == x.Kind && c.full.ID == x.ID && c.full.Window == x.Window}
		if x.Kind == meterkeys.KindUser || x.Kind == meterkeys.KindKey || x.Kind == meterkeys.KindProvider {
			one.SubjectID = named(x.ID)
		}
		out.Ceilings = append(out.Ceilings, one)
	}
	return nil
}
