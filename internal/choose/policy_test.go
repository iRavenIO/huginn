package choose

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/iRavenIO/odin/pkg/testkit"

	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/driver/fake"
	"github.com/iRavenIO/huginn/internal/health"
)

type sealer struct{}

func (sealer) Seal(_ context.Context, _ string, plain []byte, _ string) (string, error) {
	return string(plain), nil
}

func (sealer) Open(_ context.Context, _, sealed, _ string) ([]byte, error) {
	return []byte(sealed), nil
}

// world is three routes of one model (rte_a, rte_b, rte_c at providers of their own) under the name one,
// and three models of one route each (mdl_a, mdl_b, mdl_c) under the name many. Route a has priority 1 and
// is the dearest, c has 3 and is the cheapest; weights are 70, 20 and 10.
func world(t *testing.T, policy string, version int64) *catalog.Index {
	t.Helper()
	rows := domain.Rows{Version: 1}
	doors := []string{"openai_chat"}
	rows.Models = []domain.Model{{ID: "mdl_one", Slug: "one", Doors: doors, ContextTokens: 1 << 30, OutputTokens: 1 << 20,
		Policy: policy, WeightsVersion: version, Enabled: true}}
	var many []domain.NameModel
	for n, id := range []string{"a", "b", "c"} {
		priority, weight := int64(n+1), []int64{70, 20, 10}[n]
		rows.Providers = append(rows.Providers, domain.Provider{ID: "prv_" + id, Driver: "fake", Name: id, BaseURL: "https://" + id + ".test",
			SecretSealed: "s", Enabled: true})
		rows.Models = append(rows.Models, domain.Model{ID: "mdl_" + id, Slug: id, Doors: doors, ContextTokens: 1 << 30,
			OutputTokens: 1 << 20, Policy: "priority", Enabled: true})
		rows.Routes = append(rows.Routes,
			domain.Route{ID: "rte_" + id, ModelID: "mdl_one", ProviderID: "prv_" + id, UpstreamModel: id, Priority: priority, Weight: weight, Enabled: true},
			domain.Route{ID: "rte_m" + id, ModelID: "mdl_" + id, ProviderID: "prv_" + id, UpstreamModel: id, Priority: 1, Weight: 1, Enabled: true})
		many = append(many, domain.NameModel{Model: "mdl_" + id, Priority: priority, Weight: weight})
		price := []int64{3, 2, 1}[n]
		for _, unit := range []string{"input_token", "output_token"} {
			rows.Prices = append(rows.Prices, domain.Price{ID: "prc_" + id + unit, ProviderID: "prv_" + id, UpstreamModel: id, Unit: unit, Credits: price, Per: 1})
		}
	}
	name := func(id, policy string, models []domain.NameModel) domain.Name {
		return domain.Name{ID: "nam_" + id, Name: id, Policy: policy, VisibleTo: json.RawMessage(`"all"`), CacheScope: "user",
			WeightsVersion: version, Enabled: true, Models: models}
	}
	rows.Names = []domain.Name{name("one", "priority", []domain.NameModel{{Model: "mdl_one", Priority: 1, Weight: 1}}),
		name("many", policy, many)}
	doc, err := domain.Build(rows, time.Unix(0, 0)).Encode()
	assert.NoError(t, err)
	published := testkit.Cache(testkit.Clock(time.Unix(0, 0)))
	assert.NoError(t, published.Set(t.Context(), catalog.Key, string(doc), 0))
	follower := &catalog.Follower{Cache: published, Sealer: sealer{}, Drivers: driver.NewRegistry(fake.NewDriver())}
	assert.NoError(t, follower.Load(t.Context()))
	return follower.Current()
}

type shared struct {
	states map[string]health.State
	served map[string]map[string]int64
}

func (s shared) query() Query {
	return Query{Door: driver.DoorOpenAIChat, Drivers: driver.NewRegistry(fake.NewDriver()),
		Est:    driver.Usage{InputToken: 10, OutputToken: 10},
		State:  func(route string) health.State { return s.states[route] },
		Served: func(id string, version int64) map[string]int64 { return s.served[splitName(id, version)] },
		Draw:   func() float64 { return 1 },
		Probe:  func(string) bool { return true },
		Now:    time.Unix(100, 0),
	}
}

func splitName(id string, version int64) string { return id + ":" + strconv.FormatInt(version, 10) }

// ordered is the routes of the candidates, of a model's routes or of the name's models.
func ordered(t *testing.T, i *catalog.Index, name string, q Query) string {
	t.Helper()
	var out []string
	for _, c := range Candidates(i, i.ByName[name], q).Candidates {
		out = append(out, strings.TrimPrefix(strings.TrimPrefix(c.Route.ID, "rte_"), "m"))
	}
	return strings.Join(out, "")
}

// levels runs a case at the level of a model's routes and at that of a name's models. state and served
// are keyed by the letter.
func levels(t *testing.T, policy string, states map[string]health.State, served map[string]int64, edit func(*Query), want string) {
	t.Helper()
	i := world(t, policy, 1)
	for name, prefix := range map[string][2]string{"one": {"rte_", "rte_"}, "many": {"rte_m", "mdl_"}} {
		s := shared{states: map[string]health.State{}, served: map[string]map[string]int64{}}
		for k, v := range states {
			s.states[prefix[0]+k] = v
		}
		by := map[string]int64{}
		for k, v := range served {
			by[prefix[1]+k] = v
		}
		s.served[splitName(map[string]string{"one": "mdl_one", "many": "nam_many"}[name], 1)] = by
		q := s.query()
		if edit != nil {
			edit(&q)
		}
		assert.Equal(t, want, ordered(t, i, name, q), "%s at %s", policy, name)
	}
}

func TestPolicy_priority_Order(t *testing.T) { levels(t, "priority", nil, nil, nil, "abc") }

func TestPolicy_split_Order(t *testing.T) {
	// served / weight: a 2, b 1, c 3. The rest follow by priority.
	levels(t, "split", nil, map[string]int64{"a": 140, "b": 20, "c": 30}, nil, "bac")
}

func TestPolicy_cheapest_Order(t *testing.T) { levels(t, "cheapest", nil, nil, nil, "cba") }

func TestPolicy_fastest_Order(t *testing.T) {
	states := map[string]health.State{"a": {TotalMs: 300, FirstByteMs: 10}, "b": {TotalMs: 100, FirstByteMs: 30}, "c": {TotalMs: 200, FirstByteMs: 20}}
	levels(t, "fastest", states, nil, nil, "bca")
	levels(t, "fastest", states, nil, func(q *Query) { q.Stream = true }, "acb")
}

func TestPolicy_stable_Order(t *testing.T) {
	states := map[string]health.State{"a": {Calls: 40, Failed: 8}, "b": {Calls: 100, Failed: 5}, "c": {Calls: 20, Failed: 1}}
	levels(t, "stable", states, nil, nil, "bca")
}

// The wish of a call replaces the policy at both levels.
func TestPolicy_WishReplaces(t *testing.T) {
	levels(t, "priority", nil, nil, func(q *Query) { q.Wishes.Policy = "cheapest" }, "cba")
}

func TestStable_Under20CallsIsZero(t *testing.T) {
	states := map[string]health.State{"a": {Calls: 19, Failed: 19}, "b": {Calls: 20, Failed: 1}, "c": {Calls: 3, Failed: 3}}
	levels(t, "stable", states, nil, nil, "acb")
}

func TestFastest_UnmeasuredFirst_OneInTenByPriority(t *testing.T) {
	states := map[string]health.State{"a": {TotalMs: 300}, "b": {TotalMs: 100}}
	levels(t, "fastest", states, nil, nil, "cba")

	draw := rand.New(rand.NewPCG(1, 2)).Float64
	i := world(t, "fastest", 1)
	s := shared{states: map[string]health.State{"rte_a": {TotalMs: 300}, "rte_b": {TotalMs: 100}, "rte_c": {TotalMs: 200}}}
	q := s.query()
	q.Draw = draw
	byPriority := 0
	for range 10_000 {
		switch got := ordered(t, i, "one", q); got {
		case "abc":
			byPriority++
		default:
			assert.Equal(t, "bca", got)
		}
	}
	assert.InDelta(t, 1000, byPriority, 100)
}

// No route ever gets more than one largest call above its share. What the others got too much is what one
// is short of, so with three routes a shortfall is at most two such calls.
func TestSplit_ShareWithinBound(t *testing.T) {
	const largest = 1000
	i := world(t, "split", 1)
	random := rand.New(rand.NewPCG(7, 11))
	served := map[string]int64{}
	s := shared{served: map[string]map[string]int64{"mdl_one:1": served}}
	total := int64(0)
	for range 10_000 {
		cost := 1 + random.Int64N(largest)
		first := Candidates(i, i.ByName["one"], s.query()).Candidates[0]
		served[first.Route.ID] += cost
		total += cost
		for route, weight := range map[string]int64{"rte_a": 70, "rte_b": 20, "rte_c": 10} {
			if diff := served[route] - total*weight/100; diff > largest || diff < -2*largest {
				t.Fatalf("%s is %d away from its share after %d", route, diff, total)
			}
		}
	}
}

func TestSplit_NewEpochOnWeightChange(t *testing.T) {
	s := shared{served: map[string]map[string]int64{"mdl_one:1": {"rte_a": 1 << 40}}}
	assert.Equal(t, "bac", ordered(t, world(t, "split", 1), "one", s.query()))
	// Another version of the weights starts from nothing: all are level, and priority decides.
	i := world(t, "split", 2)
	assert.Equal(t, "abc", ordered(t, i, "one", s.query()))
	first := Candidates(i, i.ByName["one"], s.query()).Candidates[0]
	assert.Equal(t, []Share{{ID: "mdl_one", Version: 2, Member: "rte_a"}}, first.Shares)
}

func TestSplit_WeightZeroIsNotServed(t *testing.T) {
	i := world(t, "split", 1)
	for n := range i.Catalogue.Models {
		if i.Catalogue.Models[n].ID == "mdl_one" {
			i.Catalogue.Models[n].Routes[0].Weight = 0
		}
	}
	s := shared{}
	assert.Len(t, ordered(t, i, "one", s.query()), 2)
}

func TestCandidates_OpenRoutes(t *testing.T) {
	later, past := health.State{Open: true}, health.State{Open: true}
	i := world(t, "priority", 1)
	s := shared{states: map[string]health.State{"rte_a": past}}
	q := s.query()
	q.Now = time.Time{}.Add(-time.Hour) // before its turn
	assert.Equal(t, "bc", ordered(t, i, "one", q))

	// Due: one call of this copy goes to it first, where its policy would not.
	s.states = map[string]health.State{"rte_c": later}
	q = s.query()
	assert.Equal(t, "cab", ordered(t, i, "one", q))
	list := Candidates(i, i.ByName["one"], q).Candidates
	assert.True(t, list[0].Probe)
	q.Probe = func(string) bool { return false }
	assert.Equal(t, "ab", ordered(t, i, "one", q), "another copy has the turn")
	q.Wishes.NoFallback = true
	q.Probe = func(string) bool { return true }
	assert.Equal(t, "c", ordered(t, i, "one", q))
}

func TestNames(t *testing.T) {
	for pattern, yes := range map[string][]string{
		"*/*": {"a/b", "a/b/c"}, "a/b": {"a/b"}, "a/*": {"a/b", "a/b/c"}, "*/b": {"a/b"}, "a*/b*c": {"a/b/c"}, "a/*b*": {"a/b", "a/b/c"},
	} {
		for _, route := range []string{"a/b", "a/b/c", "c/a"} {
			want := slices.Contains(yes, route) || pattern == "*/*"
			assert.Equal(t, want, Names([]string{pattern}, route), "%s and %s", pattern, route)
		}
	}
	assert.False(t, Names([]string{"ab*ba/x"}, "aba/x"), "a part is not used twice")
	assert.True(t, Names([]string{"x/y", "a/*"}, "a/b"))
	assert.True(t, Names(nil, "a/b"))
}

func TestCandidates_Only(t *testing.T) {
	i := world(t, "priority", 1)
	s := shared{}
	q := s.query()
	q.Only = []string{"c/one", "a/o*"}
	assert.Equal(t, "ac", ordered(t, i, "one", q))
	q.Only = []string{"a/two"}
	none := Candidates(i, i.ByName["one"], q)
	assert.Empty(t, none.Candidates)
	assert.True(t, none.Framed)
	assert.True(t, none.Serves)
}
