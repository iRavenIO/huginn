package catalog

import (
	"encoding/json"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/store"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
)

const (
	maxTokens  = 1 << 40
	maxMembers = 200
)

var (
	nameForm  = regexp.MustCompile(`^[a-z0-9][a-z0-9._:-]{0,62}$`)
	groupForm = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	allDoors  = []string{string(driver.DoorOpenAIChat), string(driver.DoorOpenAIResponses),
		string(driver.DoorAnthropicMessages), string(driver.DoorEmbeddings), string(driver.DoorNative)}
)

// word is a name at a provider, or a slug: printable, without spaces.
func word(s string) bool { return plain(s, 200) && !strings.ContainsFunc(s, unicode.IsSpace) }

func set[T any](to *T, from *T) {
	if from != nil {
		*to = *from
	}
}

// read answers the whole list, or one row of it.
func list[T any](s *Service, w http.ResponseWriter, r *http.Request, key string, of func(domain.Rows) []T) error {
	rows, err := s.Store.Load(r.Context())
	if err != nil {
		return unavailable(err)
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{key: of(rows)})
}

func one[T any](s *Service, w http.ResponseWriter, r *http.Request, prefix string, of func(domain.Rows) []T, id func(T) string) error {
	want, err := pathID(r, prefix)
	if err != nil {
		return err
	}
	rows, err := s.Store.Load(r.Context())
	if err != nil {
		return unavailable(err)
	}
	v, ok := find(of(rows), want, id)
	if !ok {
		return errs.New("not_found")
	}
	return httpx.JSON(w, http.StatusOK, v)
}

// create writes a new row, once: a repeat that finds its id does nothing.
func create[T any](s *Service, w http.ResponseWriter, r *http.Request, kind, table, id string, row T,
	of func(domain.Rows) []T, key func(T) string, check func(domain.Rows) error) error {
	err := s.write(r.Context(), kind, id, func(rows domain.Rows) ([]store.Change, error) {
		if _, made := find(of(rows), id, key); made {
			return nil, nil
		}
		return []store.Change{{Table: table, ID: id, Row: row}}, check(rows)
	})
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusCreated, row)
}

// patch changes the row of the path as merge says.
func patch[T any](s *Service, w http.ResponseWriter, r *http.Request, kind, table, prefix string,
	of func(domain.Rows) []T, key func(T) string, merge func(domain.Rows, T) (T, error)) error {
	id, err := pathID(r, prefix)
	if err != nil {
		return err
	}
	var out T
	err = s.write(r.Context(), kind, id, func(rows domain.Rows) ([]store.Change, error) {
		v, ok := find(of(rows), id, key)
		if !ok {
			return nil, errs.New("not_found")
		}
		v, err := merge(rows, v)
		out = v
		return []store.Change{{Table: table, ID: id, Row: v}}, err
	})
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, out)
}

// remove deletes the row of the path; more says what else goes with it, or why it stays.
func remove[T any](s *Service, w http.ResponseWriter, r *http.Request, kind, table, prefix string,
	of func(domain.Rows) []T, key func(T) string, more func(domain.Rows, T) ([]store.Change, error)) error {
	id, err := pathID(r, prefix)
	if err != nil {
		return err
	}
	err = s.write(r.Context(), kind, id, func(rows domain.Rows) ([]store.Change, error) {
		v, ok := find(of(rows), id, key)
		if !ok {
			return nil, errs.New("not_found")
		}
		changes, err := more(rows, v)
		return append(changes, store.Change{Table: table, ID: id}), err
	})
	if err != nil {
		return err
	}
	return httpx.NoContent(w)
}

func modelsOf(r domain.Rows) []domain.Model { return r.Models }
func routesOf(r domain.Rows) []domain.Route { return r.Routes }
func pricesOf(r domain.Rows) []domain.Price { return r.Prices }
func namesOf(r domain.Rows) []domain.Name   { return r.Names }
func modelID(x domain.Model) string         { return x.ID }
func routeID(x domain.Route) string         { return x.ID }
func priceID(x domain.Price) string         { return x.ID }
func nameID(x domain.Name) string           { return x.ID }

// Models.

type modelBody struct {
	Version       *int64    `json:"version"`
	Slug          *string   `json:"slug"`
	Doors         *[]string `json:"doors"`
	ContextTokens *int64    `json:"context_tokens"`
	OutputTokens  *int64    `json:"output_tokens"`
	Policy        *string   `json:"policy"`
	Retries       *int64    `json:"retries"`
	Enabled       *bool     `json:"enabled"`
}

func newModel() domain.Model {
	return domain.Model{ID: ids.New(domain.PrefixModel), Policy: "priority", Retries: 1, WeightsVersion: 1, Enabled: true, Version: 1}
}

func mergeModel(rows domain.Rows, m domain.Model, b modelBody) (domain.Model, error) {
	set(&m.Slug, b.Slug)
	set(&m.Doors, b.Doors)
	set(&m.ContextTokens, b.ContextTokens)
	set(&m.OutputTokens, b.OutputTokens)
	set(&m.Policy, b.Policy)
	set(&m.Retries, b.Retries)
	set(&m.Enabled, b.Enabled)
	if !word(m.Slug) || slices.ContainsFunc(rows.Models, func(x domain.Model) bool { return x.Slug == m.Slug && x.ID != m.ID }) {
		return m, httpx.Invalid("slug")
	}
	seen := map[string]bool{}
	for _, d := range m.Doors {
		if !slices.Contains(allDoors, d) || seen[d] {
			return m, httpx.Invalid("doors")
		}
		seen[d] = true
	}
	if len(m.Doors) == 0 {
		return m, httpx.Invalid("doors")
	}
	if !slices.Contains(domain.Policies, m.Policy) {
		return m, httpx.Invalid("policy")
	}
	if err := number("context_tokens", m.ContextTokens, 1, maxTokens); err != nil {
		return m, err
	}
	if err := number("output_tokens", m.OutputTokens, 0, maxTokens); err != nil {
		return m, err
	}
	return m, number("retries", m.Retries, 0, 5)
}

func (s *Service) listModels(w http.ResponseWriter, r *http.Request) error {
	return list(s, w, r, "models", modelsOf)
}

func (s *Service) getModel(w http.ResponseWriter, r *http.Request) error {
	return one(s, w, r, domain.PrefixModel, modelsOf, modelID)
}

func (s *Service) createModel(w http.ResponseWriter, r *http.Request) error {
	var b modelBody
	if err := decode(r, &b); err != nil {
		return err
	}
	if b.Version != nil {
		return httpx.Invalid("version")
	}
	// The slug and the doors are judged against the rows at the time of the write.
	m := newModel()
	m, err := mergeModel(domain.Rows{}, m, b)
	if err != nil {
		return err
	}
	return create(s, w, r, "model", store.Model, m.ID, m, modelsOf, modelID, func(rows domain.Rows) error {
		_, err := mergeModel(rows, m, modelBody{})
		return err
	})
}

func (s *Service) patchModel(w http.ResponseWriter, r *http.Request) error {
	var b modelBody
	if err := decode(r, &b); err != nil {
		return err
	}
	return patch(s, w, r, "model", store.Model, domain.PrefixModel, modelsOf, modelID,
		func(rows domain.Rows, m domain.Model) (domain.Model, error) {
			if err := same(b.Version, m.Version); err != nil {
				return m, err
			}
			m.Version++
			return mergeModel(rows, m, b)
		})
}

func (s *Service) deleteModel(w http.ResponseWriter, r *http.Request) error {
	return remove(s, w, r, "model", store.Model, domain.PrefixModel, modelsOf, modelID,
		func(rows domain.Rows, m domain.Model) ([]store.Change, error) {
			var uses []use
			for _, x := range rows.Routes {
				if x.ModelID == m.ID {
					uses = append(uses, use{"route", x.ID})
				}
			}
			for _, n := range rows.Names {
				if slices.ContainsFunc(n.Models, func(x domain.NameModel) bool { return x.Model == m.ID }) {
					uses = append(uses, use{"name", n.ID})
				}
			}
			return nil, inUse(uses)
		})
}

// Routes.

type routeBody struct {
	Version       *int64  `json:"version"`
	ModelID       *string `json:"model_id"`
	ProviderID    *string `json:"provider_id"`
	UpstreamModel *string `json:"upstream_model"`
	Priority      *int64  `json:"priority"`
	Weight        *int64  `json:"weight"`
	Enabled       *bool   `json:"enabled"`
}

func newRoute() domain.Route {
	return domain.Route{ID: ids.New(domain.PrefixRoute), Priority: 100, Weight: 100, Enabled: true, Version: 1}
}

func mergeRoute(x domain.Route, b routeBody) (domain.Route, error) {
	set(&x.ModelID, b.ModelID)
	set(&x.ProviderID, b.ProviderID)
	set(&x.UpstreamModel, b.UpstreamModel)
	set(&x.Priority, b.Priority)
	set(&x.Weight, b.Weight)
	set(&x.Enabled, b.Enabled)
	switch {
	case !ids.Valid(x.ModelID, domain.PrefixModel):
		return x, httpx.Invalid("model_id")
	case !ids.Valid(x.ProviderID, domain.PrefixProvider):
		return x, httpx.Invalid("provider_id")
	case !word(x.UpstreamModel):
		return x, httpx.Invalid("upstream_model")
	}
	if err := number("priority", x.Priority, 0, 1_000_000); err != nil {
		return x, err
	}
	return x, number("weight", x.Weight, 0, 100)
}

func routeTaken(rows domain.Rows, x domain.Route) error {
	if slices.ContainsFunc(rows.Routes, func(o domain.Route) bool {
		return o.ID != x.ID && o.ModelID == x.ModelID && o.ProviderID == x.ProviderID && o.UpstreamModel == x.UpstreamModel
	}) {
		return httpx.Invalid("upstream_model")
	}
	return nil
}

// reweigh raises the weights version of a model, so that the split counters start again.
func reweigh(rows domain.Rows, model string) []store.Change {
	m, ok := find(rows.Models, model, modelID)
	if !ok {
		return nil
	}
	m.WeightsVersion++
	return []store.Change{{Table: store.Model, ID: m.ID, Row: m}}
}

func (s *Service) listRoutes(w http.ResponseWriter, r *http.Request) error {
	rows, err := s.Store.Load(r.Context())
	if err != nil {
		return unavailable(err)
	}
	return page(w, r, "routes", rows.Routes, routeID)
}

func (s *Service) getRoute(w http.ResponseWriter, r *http.Request) error {
	return one(s, w, r, domain.PrefixRoute, routesOf, routeID)
}

func (s *Service) createRoute(w http.ResponseWriter, r *http.Request) error {
	var b routeBody
	if err := decode(r, &b); err != nil {
		return err
	}
	if b.Version != nil {
		return httpx.Invalid("version")
	}
	x, err := mergeRoute(newRoute(), b)
	if err != nil {
		return err
	}
	err = s.write(r.Context(), "route", x.ID, func(rows domain.Rows) ([]store.Change, error) {
		if _, made := find(rows.Routes, x.ID, routeID); made {
			return nil, nil
		}
		return append(reweigh(rows, x.ModelID), store.Change{Table: store.Route, ID: x.ID, Row: x}), routeTaken(rows, x)
	})
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusCreated, x)
}

func (s *Service) patchRoute(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r, domain.PrefixRoute)
	if err != nil {
		return err
	}
	var b routeBody
	if err := decode(r, &b); err != nil {
		return err
	}
	var out domain.Route
	err = s.write(r.Context(), "route", id, func(rows domain.Rows) ([]store.Change, error) {
		was, ok := find(rows.Routes, id, routeID)
		if !ok {
			return nil, errs.New("not_found")
		}
		if err := same(b.Version, was.Version); err != nil {
			return nil, err
		}
		x, err := mergeRoute(was, b)
		if err != nil {
			return nil, err
		}
		x.Version++
		out = x
		changes := []store.Change{{Table: store.Route, ID: id, Row: x}}
		if x.Weight != was.Weight || x.ModelID != was.ModelID {
			changes = append(changes, reweigh(rows, x.ModelID)...)
		}
		return changes, routeTaken(rows, x)
	})
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, out)
}

func (s *Service) deleteRoute(w http.ResponseWriter, r *http.Request) error {
	return remove(s, w, r, "route", store.Route, domain.PrefixRoute, routesOf, routeID,
		func(rows domain.Rows, x domain.Route) ([]store.Change, error) { return reweigh(rows, x.ModelID), nil })
}

// Prices. A price is never changed: a new row holds from its time on.

type priceBody struct {
	ProviderID    *string    `json:"provider_id"`
	UpstreamModel *string    `json:"upstream_model"`
	Unit          *string    `json:"unit"`
	Credits       *int64     `json:"credits"`
	Per           *int64     `json:"per"`
	TierFrom      *int64     `json:"tier_from"`
	ValidFrom     *time.Time `json:"valid_from"`
}

type priceView struct {
	domain.Price
	ValidFrom string `json:"valid_from"`
}

func showPrice(p domain.Price) priceView {
	return priceView{p, time.UnixMilli(p.ValidFrom).UTC().Format("2006-01-02T15:04:05.000Z07:00")}
}

func (s *Service) listPrices(w http.ResponseWriter, r *http.Request) error {
	rows, err := s.Store.Load(r.Context())
	if err != nil {
		return unavailable(err)
	}
	out := []priceView{}
	for _, p := range rows.Prices {
		out = append(out, showPrice(p))
	}
	return page(w, r, "prices", out, func(x priceView) string { return x.ID })
}

func (s *Service) getPrice(w http.ResponseWriter, r *http.Request) error {
	return one(s, w, r, domain.PrefixPrice, func(rows domain.Rows) (out []priceView) {
		for _, p := range rows.Prices {
			out = append(out, showPrice(p))
		}
		return out
	}, func(x priceView) string { return x.ID })
}

func priceTaken(rows domain.Rows, p domain.Price) error {
	if !slices.ContainsFunc(rows.Providers, func(x domain.Provider) bool { return x.ID == p.ProviderID }) {
		return httpx.Invalid("provider_id")
	}
	if slices.ContainsFunc(rows.Prices, func(o domain.Price) bool {
		return o.ID != p.ID && o.ProviderID == p.ProviderID && o.UpstreamModel == p.UpstreamModel && o.Unit == p.Unit &&
			o.TierFrom == p.TierFrom && o.ValidFrom == p.ValidFrom
	}) {
		return httpx.Invalid("valid_from")
	}
	return nil
}

func (s *Service) createPrice(w http.ResponseWriter, r *http.Request) error {
	var b priceBody
	if err := decode(r, &b); err != nil {
		return err
	}
	p := domain.Price{ID: ids.New(domain.PrefixPrice), ValidFrom: s.Clock.Now().UnixMilli()}
	set(&p.ProviderID, b.ProviderID)
	set(&p.UpstreamModel, b.UpstreamModel)
	set(&p.Unit, b.Unit)
	set(&p.TierFrom, b.TierFrom)
	if b.ValidFrom != nil {
		p.ValidFrom = b.ValidFrom.UnixMilli()
	}
	switch {
	case !ids.Valid(p.ProviderID, domain.PrefixProvider):
		return httpx.Invalid("provider_id")
	case !word(p.UpstreamModel):
		return httpx.Invalid("upstream_model")
	case !slices.Contains(domain.Units, p.Unit):
		return httpx.Invalid("unit")
	case b.Credits == nil || *b.Credits < 0:
		return httpx.Invalid("credits")
	case b.Per == nil || *b.Per <= 0:
		return httpx.Invalid("per")
	case p.TierFrom < 0:
		return httpx.Invalid("tier_from")
	}
	p.Credits, p.Per = *b.Credits, *b.Per
	err := s.write(r.Context(), "price", p.ID, func(rows domain.Rows) ([]store.Change, error) {
		if _, made := find(rows.Prices, p.ID, priceID); made {
			return nil, nil
		}
		return []store.Change{{Table: store.Price, ID: p.ID, Row: p}}, priceTaken(rows, p)
	})
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusCreated, showPrice(p))
}

func (s *Service) deletePrice(w http.ResponseWriter, r *http.Request) error {
	return remove(s, w, r, "price", store.Price, domain.PrefixPrice, pricesOf, priceID,
		func(_ domain.Rows, p domain.Price) ([]store.Change, error) {
			if p.ValidFrom <= s.Clock.Now().UnixMilli() {
				return nil, httpx.Invalid("valid_from")
			}
			return nil, nil
		})
}

// Names.

type nameBody struct {
	Version      *int64           `json:"version"`
	Name         *string          `json:"name"`
	Policy       *string          `json:"policy"`
	VisibleTo    *json.RawMessage `json:"visible_to"`
	CacheEnabled *bool            `json:"cache_enabled"`
	CacheTTL     *int64           `json:"cache_ttl_seconds"`
	CacheScope   *string          `json:"cache_scope"`
	Enabled      *bool            `json:"enabled"`
	Models       *[]struct {
		Model    string `json:"model"`
		Priority *int64 `json:"priority"`
		Weight   *int64 `json:"weight"`
	} `json:"models"`
}

func visible(raw json.RawMessage) bool {
	var all string
	if json.Unmarshal(raw, &all) == nil {
		return all == "all"
	}
	var groups []string
	return json.Unmarshal(raw, &groups) == nil && groups != nil && len(groups) <= maxMembers &&
		!slices.ContainsFunc(groups, func(g string) bool { return !groupForm.MatchString(g) })
}

func mergeName(n domain.Name, b nameBody) (domain.Name, error) {
	was := slices.Clone(n.Models)
	set(&n.Name, b.Name)
	set(&n.Policy, b.Policy)
	set(&n.VisibleTo, b.VisibleTo)
	set(&n.CacheEnabled, b.CacheEnabled)
	set(&n.CacheTTL, b.CacheTTL)
	set(&n.CacheScope, b.CacheScope)
	set(&n.Enabled, b.Enabled)
	if b.Models != nil {
		if len(*b.Models) > maxMembers {
			return n, httpx.Invalid("models")
		}
		n.Models = []domain.NameModel{}
		seen := map[string]bool{}
		for _, m := range *b.Models {
			x := domain.NameModel{Model: m.Model, Priority: 100, Weight: 100}
			set(&x.Priority, m.Priority)
			set(&x.Weight, m.Weight)
			if !ids.Valid(x.Model, domain.PrefixModel) || seen[x.Model] || x.Priority < 0 || x.Priority > 1_000_000 ||
				x.Weight < 0 || x.Weight > 100 {
				return n, httpx.Invalid("models")
			}
			seen[x.Model] = true
			n.Models = append(n.Models, x)
		}
		order := func(a, b domain.NameModel) int { return cmpString(a.Model, b.Model) }
		slices.SortFunc(was, order)
		now := slices.Clone(n.Models)
		slices.SortFunc(now, order)
		if n.Version > 1 && !slices.Equal(was, now) {
			n.WeightsVersion++
		}
	}
	switch {
	case !nameForm.MatchString(n.Name):
		return n, httpx.Invalid("name")
	case !slices.Contains(domain.Policies, n.Policy):
		return n, httpx.Invalid("policy")
	case !visible(n.VisibleTo):
		return n, httpx.Invalid("visible_to")
	case n.CacheScope != "user" && n.CacheScope != "shared":
		return n, httpx.Invalid("cache_scope")
	}
	return n, number("cache_ttl_seconds", n.CacheTTL, 1, 31_536_000)
}

func nameTaken(rows domain.Rows, n domain.Name) error {
	if slices.ContainsFunc(rows.Names, func(x domain.Name) bool { return x.Name == n.Name && x.ID != n.ID }) {
		return httpx.Invalid("name")
	}
	return nil
}

func (s *Service) listNames(w http.ResponseWriter, r *http.Request) error {
	return list(s, w, r, "names", namesOf)
}

func (s *Service) getName(w http.ResponseWriter, r *http.Request) error {
	return one(s, w, r, domain.PrefixName, namesOf, nameID)
}

func (s *Service) createName(w http.ResponseWriter, r *http.Request) error {
	var b nameBody
	if err := decode(r, &b); err != nil {
		return err
	}
	if b.Version != nil {
		return httpx.Invalid("version")
	}
	n, err := mergeName(domain.Name{ID: ids.New(domain.PrefixName), Policy: "priority", VisibleTo: json.RawMessage(`"all"`),
		CacheTTL: 3600, CacheScope: "user", WeightsVersion: 1, Enabled: true, Version: 1, Models: []domain.NameModel{}}, b)
	if err != nil {
		return err
	}
	return create(s, w, r, "name", store.Name, n.ID, n, namesOf, nameID,
		func(rows domain.Rows) error { return nameTaken(rows, n) })
}

func (s *Service) patchName(w http.ResponseWriter, r *http.Request) error {
	var b nameBody
	if err := decode(r, &b); err != nil {
		return err
	}
	return patch(s, w, r, "name", store.Name, domain.PrefixName, namesOf, nameID,
		func(rows domain.Rows, n domain.Name) (domain.Name, error) {
			if err := same(b.Version, n.Version); err != nil {
				return n, err
			}
			n.Version++
			n, err := mergeName(n, b)
			if err != nil {
				return n, err
			}
			if err := nameTaken(rows, n); err != nil {
				return n, err
			}
			return n, nameOfGuards(rows, n)
		})
}

func (s *Service) deleteName(w http.ResponseWriter, r *http.Request) error {
	return remove(s, w, r, "name", store.Name, domain.PrefixName, namesOf, nameID,
		func(rows domain.Rows, n domain.Name) ([]store.Change, error) {
			var uses []use
			for _, x := range rows.Rules {
				var then struct {
					UseName string `json:"use_name"`
				}
				if json.Unmarshal(x.Then, &then) == nil && then.UseName == n.Name {
					uses = append(uses, use{"rule", x.ID})
				}
			}
			for _, g := range rows.Guards {
				var config struct {
					Name string `json:"name"`
				}
				if slices.Contains(g.Names, n.ID) || g.Kind == "model" && json.Unmarshal(g.Config, &config) == nil && config.Name == n.Name {
					uses = append(uses, use{"guard", g.ID})
				}
			}
			return nil, inUse(uses)
		})
}

// nameOfGuards keeps what a model guard's name must do: a change that renames it, switches it off or takes
// openai_chat from it is refused while a guard uses it.
func nameOfGuards(rows domain.Rows, n domain.Name) error {
	was, _ := find(rows.Names, n.ID, nameID)
	after := rows
	after.Names = []domain.Name{n}
	if was.Name == n.Name && (!judges(rows, was.Name) || judges(after, n.Name)) {
		return nil
	}
	var uses []use
	for _, g := range rows.Guards {
		if guardName(g) == was.Name {
			uses = append(uses, use{"guard", g.ID})
		}
	}
	return inUse(uses)
}

// The help of the panel: a model, a route and the list prices for each known upstream model, in one write.
func (s *Service) providerModels(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r, domain.PrefixProvider)
	if err != nil {
		return err
	}
	var b struct {
		Models []string `json:"models"`
	}
	if err := decode(r, &b); err != nil {
		return err
	}
	if len(b.Models) == 0 || len(b.Models) > maxMembers {
		return httpx.Invalid("models")
	}
	now := s.Clock.Now().UnixMilli()
	var made []domain.Model
	var routes []domain.Route
	err = s.write(r.Context(), "provider", id, func(rows domain.Rows) ([]store.Change, error) {
		made, routes = []domain.Model{}, []domain.Route{}
		p, ok := find(rows.Providers, id, providerID)
		if !ok {
			return nil, errs.New("not_found")
		}
		d, ok := s.Drivers.Get(p.Driver)
		if !ok {
			return nil, httpx.Invalid("models")
		}
		known := d.Describe().Models
		var changes []store.Change
		for _, upstream := range b.Models {
			i := slices.IndexFunc(known, func(m driver.Model) bool { return m.UpstreamModel == upstream })
			if i < 0 {
				return nil, httpx.Invalid("models")
			}
			m := newModel()
			m.Slug, m.ContextTokens, m.OutputTokens = upstream, known[i].ContextTokens, known[i].OutputTokens
			for _, door := range known[i].Doors {
				if slices.Contains(d.Doors(), door) {
					m.Doors = append(m.Doors, string(door))
				}
			}
			m, err := mergeModel(apply(rows, changes), m, modelBody{})
			if err != nil {
				return nil, httpx.Invalid("models")
			}
			x := newRoute()
			x.ModelID, x.ProviderID, x.UpstreamModel = m.ID, id, upstream
			changes = append(changes, store.Change{Table: store.Model, ID: m.ID, Row: m},
				store.Change{Table: store.Route, ID: x.ID, Row: x})
			for unit, tiers := range known[i].Prices {
				for _, t := range tiers {
					price := domain.Price{ID: ids.New(domain.PrefixPrice), ProviderID: id, UpstreamModel: upstream, Unit: unit,
						Credits: t.Credits, Per: t.Per, TierFrom: t.TierFrom, ValidFrom: now}
					// A price already set for this moment stays.
					if priceTaken(rows, price) == nil {
						changes = append(changes, store.Change{Table: store.Price, ID: price.ID, Row: price})
					}
				}
			}
			made, routes = append(made, m), append(routes, x)
		}
		return changes, nil
	})
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusCreated, map[string]any{"models": made, "routes": routes})
}
