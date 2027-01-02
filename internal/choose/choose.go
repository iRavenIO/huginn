// Package choose lists the candidates of a call and prices them.
package choose

import (
	"cmp"
	"encoding/json"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/health"
	"github.com/iRavenIO/huginn/internal/meterkeys"
)

// Candidate is one (model, route) pair that could serve a call.
type Candidate struct {
	Model      *domain.DocModel
	Route      *domain.DocRoute
	Provider   *domain.Provider
	EstCredits int64
	// Probe says that the breaker is open and this call is the one let through: one try.
	Probe bool
	// Shares are the split counters that this candidate's cost belongs to.
	Shares []Share
}

// Share is one member of one epoch of a split.
type Share struct {
	ID      string // of the model or the name that splits
	Version int64  // of its weights
	Member  string // the route or the model
}

// Wishes are what the caller asked about the route. The caller's right to ask is checked before.
type Wishes struct {
	Model, Provider string // a model's slug and a provider's name
	NoFallback      bool
	Policy          string // replaces the policy at both levels
}

// Query is what Candidates looks for.
type Query struct {
	Door    driver.Door
	Driver  string // for the door native: only providers of this driver
	Drivers *driver.Registry
	Est     driver.Usage // the estimate, with the output of one answer
	Answers int64        // how many answers are asked for; 0 is one
	// Kind and Requests are set for a job: only a driver that runs this kind serves it, and every request of
	// the job is priced by itself.
	Kind     string
	Requests []driver.Usage
	Wishes   Wishes
	Stream   bool
	// Only are patterns of <provider>/<model>, with * for any text. Without one every route may serve.
	Only []string

	// What is shared between the copies. Each may be nil: every route is then healthy, nothing is served yet
	// and nothing is drawn.
	State  func(route string) health.State
	Served func(id string, version int64) map[string]int64
	Draw   func() float64 // in [0,1)
	Probe  func(route string) bool
	// Room tells whether a provider's limits a minute have room for the call. It counts nothing.
	Room func(*domain.Provider) bool
	Now  time.Time // of this copy
}

// Result is the ordered list. Serves is false when no model of the name can serve the door at all. Unpriced
// says that a route was left out only for a missing price, NoPrice names the models of such routes, and Busy
// that one was left out only for its provider's limits. Framed says that one was left out because no pattern of Only names it.
type Result struct {
	Candidates []Candidate
	Serves     bool
	Unpriced   bool
	NoPrice    []string
	Busy       bool
	Framed     bool
	Opens      time.Duration // until the first of the open routes that were left out may be asked; 0 when there is none
}

// Asker is what of a caller decides whether a model's slug may be asked for.
type Asker struct {
	Groups   []string
	SeesAll  bool // an installation key that names no user
	AnyModel bool // holds huginn.route.any_model
}

// Find looks a name up: a name first, then, when slugs is on, a model's slug. A slug is found only for a caller
// who may ask for any model or sees an enabled name that has the model. The caller still checks a name it was
// given with Visible.
func Find(i *catalog.Index, name string, slugs bool, a Asker) (*domain.DocName, bool) {
	if n, ok := i.ByName[name]; ok {
		return n, n.Enabled
	}
	if !slugs {
		return nil, false
	}
	m, ok := i.BySlug[name]
	if !ok || !m.Enabled {
		return nil, false
	}
	shown := a.AnyModel
	for _, n := range i.ByName {
		shown = shown || n.Enabled && Visible(n, a.Groups, a.SeesAll) &&
			slices.ContainsFunc(n.Models, func(x domain.NameModel) bool { return x.Model == m.ID })
	}
	if !shown {
		return nil, false
	}
	// A slug is a name of one model, and the right to it was just checked.
	return &domain.DocName{ID: m.ID, Name: m.Slug, Policy: "priority", VisibleTo: json.RawMessage(`"all"`),
		Enabled: true, Models: []domain.NameModel{{Model: m.ID, Weight: 1}}}, true
}

// Visible tells whether a name may be seen: by everybody, or by a group of the caller. seesAll is true for an
// installation key that names no user.
func Visible(n *domain.DocName, groups []string, seesAll bool) bool {
	if seesAll {
		return true
	}
	var all string
	if json.Unmarshal(n.VisibleTo, &all) == nil {
		return all == "all"
	}
	var to []string
	if json.Unmarshal(n.VisibleTo, &to) != nil {
		return false
	}
	return slices.ContainsFunc(to, func(g string) bool { return slices.Contains(groups, g) })
}

// Policies are the ways of ordering.
var Policies = []string{"priority", "split", "cheapest", "fastest", "stable"}

// ranked is what a policy orders: a route, or a model by its best route.
type ranked struct {
	id               string
	priority, weight int64
	cost             int64
	state            health.State
	list             []Candidate
}

// order sorts in place by a policy. id and version name the epoch of a split.
func order(policy string, id string, version int64, list []ranked, q Query) {
	byPriority := func(a, b ranked) int {
		return cmp.Or(cmp.Compare(a.priority, b.priority), cmp.Compare(a.id, b.id))
	}
	by := func(value func(ranked) float64) {
		slices.SortStableFunc(list, func(a, b ranked) int {
			return cmp.Or(cmp.Compare(value(a), value(b)), byPriority(a, b))
		})
	}
	slices.SortStableFunc(list, byPriority)
	switch policy {
	case "split":
		var served map[string]int64
		if q.Served != nil {
			served = q.Served(id, version)
		}
		least, at := math.Inf(1), -1
		for n, x := range list {
			if v := float64(served[x.id]) / float64(x.weight); v < least {
				least, at = v, n
			}
		}
		if at > 0 {
			first := list[at]
			copy(list[1:at+1], list[:at])
			list[0] = first
		}
	case "cheapest":
		by(func(x ranked) float64 { return float64(x.cost) })
	case "fastest":
		// Now and then by priority, so that a slow one is measured again.
		if q.Draw != nil && q.Draw() < 0.1 {
			return
		}
		by(func(x ranked) float64 {
			if q.Stream {
				return float64(x.state.FirstByteMs) // 0 is not measured, and so first
			}
			return float64(x.state.TotalMs)
		})
	case "stable":
		by(func(x ranked) float64 {
			if x.state.Calls < 20 {
				return 0
			}
			return float64(x.state.Failed) / float64(x.state.Calls)
		})
	}
}

// Candidates lists the name's models in the order of its policy, and inside each its routes in the order of
// the model's.
func Candidates(i *catalog.Index, name *domain.DocName, q Query) Result {
	var out Result
	namePolicy := cmp.Or(q.Wishes.Policy, name.Policy)
	var models []ranked
	for _, nm := range name.Models {
		var m *domain.DocModel
		for n := range i.Catalogue.Models {
			if i.Catalogue.Models[n].ID == nm.Model {
				m = &i.Catalogue.Models[n]
			}
		}
		if m == nil || !m.Enabled || !slices.Contains(m.Doors, string(q.Door)) {
			continue
		}
		policy := cmp.Or(q.Wishes.Policy, m.Policy)
		routes := usable(i, m, policy, q, &out)
		if len(routes) == 0 || namePolicy == "split" && nm.Weight <= 0 {
			continue
		}
		order(policy, m.ID, m.WeightsVersion, routes, q)
		model := ranked{id: m.ID, priority: nm.Priority, weight: nm.Weight, cost: routes[0].cost, state: routes[0].state}
		for _, r := range routes {
			c := r.list[0]
			if policy == "split" {
				c.Shares = append(c.Shares, Share{m.ID, m.WeightsVersion, c.Route.ID})
			}
			if namePolicy == "split" {
				c.Shares = append(c.Shares, Share{name.ID, name.WeightsVersion, m.ID})
			}
			model.list = append(model.list, c)
		}
		models = append(models, model)
	}
	order(namePolicy, name.ID, name.WeightsVersion, models, q)
	// A call pinned to a model or a provider was not chosen by a split, so its cost counts in none.
	pinned := q.Wishes.Model != "" || q.Wishes.Provider != ""
	for _, m := range models {
		for i := range m.list {
			if pinned {
				m.list[i].Shares = nil
			}
		}
		out.Candidates = append(out.Candidates, m.list...)
	}
	out.Candidates = probe(out.Candidates, q)
	if q.Wishes.NoFallback && len(out.Candidates) > 1 {
		out.Candidates = out.Candidates[:1]
	}
	return out
}

// Names says whether a pattern of the list names the route, or whether there is no pattern. * stands for any text, also an
// empty one.
func Names(only []string, route string) bool {
	return len(only) == 0 || slices.ContainsFunc(only, func(p string) bool {
		parts := strings.Split(p, "*")
		rest, ok := strings.CutPrefix(route, parts[0])
		if len(parts) == 1 {
			return ok && rest == ""
		}
		for _, part := range parts[1 : len(parts)-1] {
			if !ok {
				return false
			}
			_, rest, ok = strings.Cut(rest, part)
		}
		return ok && strings.HasSuffix(rest, parts[len(parts)-1])
	})
}

// usable are the routes of a model that could serve the call now, each with its one candidate.
func usable(i *catalog.Index, m *domain.DocModel, policy string, q Query, out *Result) []ranked {
	var routes []ranked
	for n := range m.Routes {
		r := &m.Routes[n]
		p := i.ProviderByID[r.Provider]
		if !r.Enabled || p == nil || !p.Enabled {
			continue
		}
		d, ok := q.Drivers.Get(p.Driver)
		if !ok || !slices.Contains(d.Doors(), q.Door) || q.Driver != "" && p.Driver != q.Driver {
			continue
		}
		if _, ok := i.Secret(p.ID); !ok {
			continue
		}
		if q.Kind != "" && !runs(d, q.Kind) {
			continue
		}
		out.Serves = true
		if q.Wishes.Model != "" && m.Slug != q.Wishes.Model || q.Wishes.Provider != "" && p.Name != q.Wishes.Provider {
			continue
		}
		if !Names(q.Only, p.Name+"/"+m.Slug) {
			out.Framed = true
			continue
		}
		var state health.State
		if q.State != nil {
			state = q.State(r.ID)
		}
		if policy == "split" && r.Weight <= 0 {
			continue
		}
		if wait := state.Wait(q.Now); wait > 0 {
			if out.Opens == 0 || wait < out.Opens {
				out.Opens = wait
			}
			continue
		}
		cost, ok := price(r, m, q)
		if !ok {
			out.Unpriced = true
			if !slices.Contains(out.NoPrice, m.ID) {
				out.NoPrice = append(out.NoPrice, m.ID)
			}
			continue
		}
		if q.Room != nil && !q.Room(p) {
			out.Busy = true
			continue
		}
		routes = append(routes, ranked{id: r.ID, priority: r.Priority, weight: r.Weight, cost: cost, state: state,
			list: []Candidate{{Model: m, Route: r, Provider: p, EstCredits: cost, Probe: state.Open}}})
	}
	return routes
}

func runs(d driver.Driver, kind string) bool {
	j, ok := driver.Jobs(d)
	return ok && slices.Contains(j.JobKinds(), kind)
}

// price is what a call or a job may cost on this route.
func price(r *domain.DocRoute, m *domain.DocModel, q Query) (int64, bool) {
	if q.Kind == "" {
		u := q.Est
		u.OutputToken = Output(u.OutputToken, m.OutputTokens, q.Answers)
		return Cost(r, u)
	}
	var sum int64
	complete := true
	for _, u := range q.Requests {
		u.OutputToken = Output(u.OutputToken, m.OutputTokens, 1)
		cost, ok := Cost(r, u)
		sum, complete = add(sum, cost), complete && ok
	}
	return sum, complete
}

// probe takes at most one open route that is due, puts it first, since it is this call that is let
// through, and leaves the other open ones out.
func probe(list []Candidate, q Query) []Candidate {
	var turn []Candidate
	rest := list[:0]
	for _, c := range list {
		switch {
		case !c.Probe:
			rest = append(rest, c)
		case turn == nil && q.Probe != nil && q.Probe(c.Route.ID):
			turn = []Candidate{c}
		}
	}
	return append(turn, rest...)
}

// Output is the output a call may produce: the limit of one answer, held to what the model can give, times the
// number of answers. It never wraps.
func Output(one, model, answers int64) int64 {
	if model > 0 {
		one = min(one, model)
	}
	answers = max(answers, 1)
	if one > math.MaxInt64/answers {
		return math.MaxInt64
	}
	return one * answers
}

// Cost prices a usage at a route's prices, each unit at the tier of the call's input tokens. It answers
// false when a unit that the call uses has no price, so that nothing is counted as free. Cached and
// cache-write tokens without a price of their own cost what input costs, reasoning what output costs.
// Pictures, seconds and characters cannot be counted by the gateway yet, so a route that prices them is
// refused. A sum too large is math.MaxInt64. With false, the sum is that of the units that do have a price.
func Cost(r *domain.DocRoute, u driver.Usage) (int64, bool) {
	// A video is counted by its seconds and nothing else; only a job makes one.
	if u.VideoSecond > 0 {
		return videoCost(r, u)
	}
	complete := u.Image == 0 && u.AudioSecond == 0 && u.VideoSecond == 0 && u.Character == 0
	for _, unit := range []string{"image", "audio_second", "video_second", "character"} {
		complete = complete && len(r.Prices[unit]) == 0
	}
	input := add(add(u.InputToken, u.CachedInputToken), u.CacheWriteToken)
	tier := func(unit string) (domain.Tier, bool) {
		var found domain.Tier
		ok := false
		for _, t := range r.Prices[unit] {
			if t.TierFrom <= input && (!ok || t.TierFrom >= found.TierFrom) {
				found, ok = t, true
			}
		}
		return found, ok
	}
	// A route must price input, and output when the call may produce any.
	if _, ok := tier("input_token"); !ok {
		complete = false
	}
	if _, ok := tier("output_token"); !ok && (u.OutputToken > 0 || u.ReasoningToken > 0) {
		complete = false
	}
	var sum int64
	for _, part := range []struct {
		n             int64
		unit, instead string
	}{
		{u.InputToken, "input_token", ""},
		{u.CachedInputToken, "cached_input_token", "input_token"},
		{u.CacheWriteToken, "cache_write_token", "input_token"},
		{u.OutputToken, "output_token", ""},
		{u.ReasoningToken, "reasoning_token", "output_token"},
	} {
		if part.n == 0 {
			continue
		}
		t, ok := tier(part.unit)
		if !ok && part.instead != "" {
			t, ok = tier(part.instead)
		}
		if !ok {
			complete = false
			continue
		}
		sum = add(sum, domain.Cost(part.n, t.Credits, t.Per))
	}
	if t, ok := tier("request"); ok {
		sum = add(sum, domain.Cost(1, t.Credits, t.Per))
	}
	return sum, complete
}

func videoCost(r *domain.DocRoute, u driver.Usage) (int64, bool) {
	var found domain.Tier
	ok := false
	for _, t := range r.Prices["video_second"] {
		if t.TierFrom <= 0 {
			found, ok = t, true
		}
	}
	if !ok {
		return 0, false
	}
	if u.VideoSecond > 1<<40 {
		return math.MaxInt64, true
	}
	return domain.Cost(int64(math.Ceil(u.VideoSecond)), found.Credits, found.Per), true
}

// Priced tells whether a route prices what every call of its model uses: input, and output unless the model
// only embeds.
func Priced(m *domain.DocModel, r *domain.DocRoute) bool {
	u := driver.Usage{InputToken: 1, OutputToken: 1}
	if len(m.Doors) == 1 && m.Doors[0] == string(driver.DoorEmbeddings) {
		u.OutputToken = 0
	}
	_, ok := Cost(r, u)
	return ok
}

// add never wraps.
func add(a, b int64) int64 {
	if a < 0 || b < 0 || a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

// TooLarge tells whether an amount is more than a counter can hold.
func TooLarge(n int64) bool { return n < 0 || n > meterkeys.MaxAmount }
