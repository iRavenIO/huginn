package domain

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"time"
)

// The rows of the catalogue's tables. Times are milliseconds.
type (
	Provider struct {
		ID           string            `json:"id"`
		Driver       string            `json:"driver"`
		Name         string            `json:"name"`
		BaseURL      string            `json:"base_url"`
		SecretSealed string            `json:"secret_sealed"`
		Options      map[string]string `json:"options"`
		RPM          *int64            `json:"rpm"`
		TPM          *int64            `json:"tpm"`
		BudgetCredit *int64            `json:"budget_credits"`
		BudgetWindow *string           `json:"budget_window"`
		Enabled      bool              `json:"enabled"`
		Version      int64             `json:"version,omitempty"`
	}
	Model struct {
		ID             string   `json:"id"`
		Slug           string   `json:"slug"`
		Doors          []string `json:"doors"`
		ContextTokens  int64    `json:"context_tokens"`
		OutputTokens   int64    `json:"output_tokens"`
		Policy         string   `json:"policy"`
		Retries        int64    `json:"retries"`
		WeightsVersion int64    `json:"weights_version"`
		Enabled        bool     `json:"enabled"`
		Version        int64    `json:"version,omitempty"`
	}
	Route struct {
		ID            string `json:"id"`
		ModelID       string `json:"model_id"`
		ProviderID    string `json:"provider_id"`
		UpstreamModel string `json:"upstream_model"`
		Priority      int64  `json:"priority"`
		Weight        int64  `json:"weight"`
		Enabled       bool   `json:"enabled"`
		Version       int64  `json:"version,omitempty"`
	}
	Name struct {
		ID             string          `json:"id"`
		Name           string          `json:"name"`
		Policy         string          `json:"policy"`
		VisibleTo      json.RawMessage `json:"visible_to"`
		CacheEnabled   bool            `json:"cache_enabled"`
		CacheTTL       int64           `json:"cache_ttl_seconds"`
		CacheScope     string          `json:"cache_scope"`
		WeightsVersion int64           `json:"weights_version"`
		Enabled        bool            `json:"enabled"`
		Version        int64           `json:"version,omitempty"`
		Models         []NameModel     `json:"models"`
	}
	NameModel struct {
		Model    string `json:"model"`
		Priority int64  `json:"priority"`
		Weight   int64  `json:"weight"`
	}
	Rule struct {
		ID       string          `json:"id"`
		Position int64           `json:"position"`
		Title    string          `json:"title"`
		When     json.RawMessage `json:"when"`
		Then     json.RawMessage `json:"then"`
		Enabled  bool            `json:"enabled"`
		Version  int64           `json:"version,omitempty"`
	}
	Guard struct {
		ID         string          `json:"id"`
		Position   int64           `json:"position"`
		Title      string          `json:"title"`
		Kind       string          `json:"kind"`
		Stage      string          `json:"stage"`
		Action     string          `json:"action"`
		Config     json.RawMessage `json:"config"`
		StreamMode string          `json:"stream_mode"`
		Names      []string        `json:"names"`
		OnError    string          `json:"on_error"`
		Enabled    bool            `json:"enabled"`
		Version    int64           `json:"version,omitempty"`
	}
	Ceiling struct {
		ID          string `json:"id"`
		SubjectKind string `json:"subject_kind"`
		SubjectID   string `json:"subject_id"`
		Window      string `json:"window"`
		Limit       int64  `json:"limit_credits"`
		WarnPercent int64  `json:"warn_percent"`
		Enabled     bool   `json:"enabled,omitempty"`
		Version     int64  `json:"version,omitempty"`
		// A raise of the limit until a time. A reader of before knows neither field and holds to the limit.
		RaisedCredit *int64     `json:"raised_credits,omitempty"`
		RaisedUntil  *time.Time `json:"raised_until,omitempty"`
	}
	Limit struct {
		ID          string `json:"id,omitempty"`
		SubjectKind string `json:"subject_kind"`
		SubjectID   string `json:"subject_id"`
		RPM         *int64 `json:"rpm"`
		TPM         *int64 `json:"tpm"`
		Concurrent  *int64 `json:"concurrent"`
		Version     int64  `json:"version,omitempty"`
	}
)

// Rows are all the rows of the catalogue at one version.
type Rows struct {
	Version   int64
	Providers []Provider
	Models    []Model
	Routes    []Route
	Prices    []Price
	Names     []Name
	Rules     []Rule
	Guards    []Guard
	Ceilings  []Ceiling
	Limits    []Limit
}

// CatalogueForm is the number of the form of the published catalogue (forms.txt).
const CatalogueForm = 1

// Catalogue is the published document.
type Catalogue struct {
	V         int        `json:"v"`
	Version   int64      `json:"version"`
	BuiltAt   time.Time  `json:"built_at"`
	Providers []Provider `json:"providers"`
	Models    []DocModel `json:"models"`
	Names     []DocName  `json:"names"`
	Rules     []Rule     `json:"rules"`
	Guards    []Guard    `json:"guards"`
	Ceilings  []Ceiling  `json:"ceilings"`
	Limits    []Limit    `json:"limits"`
}

// DocModel is a model with its routes.
type DocModel struct {
	Model
	Routes []DocRoute `json:"routes"`
}

// DocRoute is a route with the prices that hold when the document is built.
type DocRoute struct {
	ID            string            `json:"id"`
	Provider      string            `json:"provider"`
	UpstreamModel string            `json:"upstream_model"`
	Priority      int64             `json:"priority"`
	Weight        int64             `json:"weight"`
	Enabled       bool              `json:"enabled"`
	Prices        map[string][]Tier `json:"prices"`
}

// Cache is how a name keeps answers.
type Cache struct {
	Enabled bool   `json:"enabled"`
	TTL     int64  `json:"ttl_seconds"`
	Scope   string `json:"scope"`
}

// DocName is a name as published.
type DocName struct {
	ID             string          `json:"id"`
	Name           string          `json:"name"`
	Policy         string          `json:"policy"`
	VisibleTo      json.RawMessage `json:"visible_to"`
	Cache          Cache           `json:"cache"`
	WeightsVersion int64           `json:"weights_version"`
	Enabled        bool            `json:"enabled"`
	Models         []NameModel     `json:"models"`
}

// Build makes the document of the rows as they hold at now. A route whose model does not exist stays visible
// to Validate, under a model with no id.
func Build(r Rows, now time.Time) Catalogue {
	c := Catalogue{V: CatalogueForm, Version: r.Version, BuiltAt: now.UTC(), Providers: []Provider{}, Models: []DocModel{},
		Names: []DocName{}, Rules: []Rule{}, Guards: []Guard{}, Ceilings: []Ceiling{}, Limits: []Limit{}}
	for _, p := range r.Providers {
		p.Version = 0
		c.Providers = append(c.Providers, p)
	}

	// For each provider, upstream model, unit and tier, the newest row that is not in the future.
	type key struct {
		provider, model, unit string
		tier                  int64
	}
	newest := map[key]Price{}
	for _, p := range r.Prices {
		k := key{p.ProviderID, p.UpstreamModel, p.Unit, p.TierFrom}
		if p.ValidFrom > now.UnixMilli() {
			continue
		}
		if was, ok := newest[k]; !ok || p.ValidFrom > was.ValidFrom {
			newest[k] = p
		}
	}
	prices := map[[2]string]map[string][]Tier{}
	for k, p := range newest {
		at := [2]string{k.provider, k.model}
		if prices[at] == nil {
			prices[at] = map[string][]Tier{}
		}
		prices[at][k.unit] = append(prices[at][k.unit], Tier{p.TierFrom, p.Credits, p.Per})
	}
	for _, units := range prices {
		for _, tiers := range units {
			slices.SortFunc(tiers, func(a, b Tier) int { return cmp.Compare(a.TierFrom, b.TierFrom) })
		}
	}

	at := map[string]int{}
	for _, m := range r.Models {
		m.Version = 0
		at[m.ID] = len(c.Models)
		c.Models = append(c.Models, DocModel{Model: m, Routes: []DocRoute{}})
	}
	for _, rt := range r.Routes {
		i, ok := at[rt.ModelID]
		if !ok {
			i = len(c.Models)
			at[rt.ModelID] = i
			c.Models = append(c.Models, DocModel{Routes: []DocRoute{}})
		}
		p := prices[[2]string{rt.ProviderID, rt.UpstreamModel}]
		if p == nil {
			p = map[string][]Tier{}
		}
		c.Models[i].Routes = append(c.Models[i].Routes,
			DocRoute{rt.ID, rt.ProviderID, rt.UpstreamModel, rt.Priority, rt.Weight, rt.Enabled, p})
	}
	for _, n := range r.Names {
		models := n.Models
		if models == nil {
			models = []NameModel{}
		}
		c.Names = append(c.Names, DocName{n.ID, n.Name, n.Policy, n.VisibleTo,
			Cache{n.CacheEnabled, n.CacheTTL, n.CacheScope}, n.WeightsVersion, n.Enabled, models})
	}
	for _, x := range r.Rules {
		if x.Enabled {
			x.Version = 0
			c.Rules = append(c.Rules, x)
		}
	}
	slices.SortStableFunc(c.Rules, func(a, b Rule) int { return cmp.Compare(a.Position, b.Position) })
	for _, x := range r.Guards {
		if x.Enabled {
			x.Version = 0
			c.Guards = append(c.Guards, x)
		}
	}
	slices.SortStableFunc(c.Guards, func(a, b Guard) int { return cmp.Compare(a.Position, b.Position) })
	for _, x := range r.Ceilings {
		if x.Enabled {
			x.Enabled = false // the document holds only enabled ones and does not say so
			c.Ceilings = append(c.Ceilings, x)
		}
	}
	for _, x := range r.Limits {
		x.ID = ""
		c.Limits = append(c.Limits, x)
	}
	return c
}

const (
	compressOver = 64 << 10
	// LargeDocument is the size at which the owner is warned.
	LargeDocument = 8 << 20
	maxDocument   = 64 << 20
)

// Encode writes the document: JSON, compressed with gzip when larger than 64 KB. The first byte tells which.
func (c Catalogue) Encode() ([]byte, error) {
	b, err := json.Marshal(c)
	if err != nil || len(b) <= compressOver {
		return b, err
	}
	var out bytes.Buffer
	w := gzip.NewWriter(&out)
	if _, err := w.Write(b); err != nil {
		return nil, err
	}
	err = w.Close()
	return out.Bytes(), err
}

// ErrDocument says that a document cannot be read. It holds nothing of the document.
var ErrDocument = errors.New("domain: the catalogue document cannot be read")

// Decode reads what Encode wrote.
func Decode(b []byte) (Catalogue, error) {
	var c Catalogue
	if len(b) > 0 && b[0] == 0x1f {
		r, err := gzip.NewReader(bytes.NewReader(b))
		if err != nil {
			return c, ErrDocument
		}
		if b, err = io.ReadAll(io.LimitReader(r, maxDocument)); err != nil {
			return c, ErrDocument
		}
	}
	if json.Unmarshal(b, &c) != nil || c.V != 1 {
		return Catalogue{}, ErrDocument
	}
	return c, nil
}

// LimitAt is the limit that holds at now, and whether a raise gives it.
func (c Ceiling) LimitAt(now time.Time) (int64, bool) {
	// A raise holds up to its moment and not at it, and never lowers.
	if c.RaisedCredit != nil && c.RaisedUntil != nil && now.Before(*c.RaisedUntil) && *c.RaisedCredit > c.Limit {
		return *c.RaisedCredit, true
	}
	return c.Limit, false
}
