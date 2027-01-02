package catalog

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"unicode"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/store"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/netguard"
)

// opt is a field that may be left out, set to null, or set.
type opt[T any] struct {
	set   bool
	value *T
}

// UnmarshalJSON implements json.Unmarshaler.
func (o *opt[T]) UnmarshalJSON(b []byte) error {
	o.set = true
	return json.Unmarshal(b, &o.value)
}

type providerBody struct {
	Version      *int64             `json:"version"`
	Driver       *string            `json:"driver"`
	Name         *string            `json:"name"`
	BaseURL      *string            `json:"base_url"`
	Secret       *string            `json:"secret"`
	Options      *map[string]string `json:"options"`
	RPM          opt[int64]         `json:"rpm"`
	TPM          opt[int64]         `json:"tpm"`
	BudgetCredit opt[int64]         `json:"budget_credits"`
	BudgetWindow opt[string]        `json:"budget_window"`
	Enabled      *bool              `json:"enabled"`
}

// providerView is what a route answers: never the secret, sealed or not.
type providerView struct {
	ID           string            `json:"id"`
	Driver       string            `json:"driver"`
	Name         string            `json:"name"`
	BaseURL      string            `json:"base_url"`
	HasSecret    bool              `json:"has_secret"`
	Options      map[string]string `json:"options"`
	RPM          *int64            `json:"rpm"`
	TPM          *int64            `json:"tpm"`
	BudgetCredit *int64            `json:"budget_credits"`
	BudgetWindow *string           `json:"budget_window"`
	Enabled      bool              `json:"enabled"`
	Version      int64             `json:"version"`
}

func view(p domain.Provider) providerView {
	options := p.Options
	if options == nil {
		options = map[string]string{}
	}
	return providerView{p.ID, p.Driver, p.Name, p.BaseURL, p.SecretSealed != "", options, p.RPM, p.TPM,
		p.BudgetCredit, p.BudgetWindow, p.Enabled, p.Version}
}

// plain tells whether s is 1 to max characters with no control character.
func plain(s string, max int) bool {
	return s != "" && len(s) <= max && !strings.ContainsFunc(s, unicode.IsControl)
}

// baseURL checks an address a member typed. It holds no user, query or fragment, any of which could hide a
// secret in a list, and it passes netguard.
func (s *Service) baseURL(ctx context.Context, raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || len(raw) > 2048 || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" ||
		strings.Contains(raw, "#") {
		return "", httpx.Invalid("base_url")
	}
	if netguard.Check(ctx, raw, s.AllowPrivate != nil && s.AllowPrivate()) != nil {
		return "", httpx.Invalid("base_url")
	}
	return strings.TrimRight(raw, "/"), nil
}

// merge puts the body over p, which is empty for a new provider.
func (s *Service) merge(ctx context.Context, p domain.Provider, b providerBody) (domain.Provider, error) {
	d, ok := s.Drivers.Get(p.Driver)
	if !ok {
		return p, httpx.Invalid("driver")
	}
	about := d.Describe()
	if b.Name != nil {
		p.Name = *b.Name
	}
	if !plain(p.Name, 100) {
		return p, httpx.Invalid("name")
	}
	switch {
	case about.BaseURL.Fixed != "":
		if b.BaseURL != nil && *b.BaseURL != about.BaseURL.Fixed {
			return p, httpx.Invalid("base_url")
		}
		p.BaseURL = about.BaseURL.Fixed
	case b.BaseURL != nil:
		was := p.BaseURL
		to, err := s.baseURL(ctx, *b.BaseURL)
		if err != nil {
			return p, err
		}
		p.BaseURL = to
		// The stored secret never follows an address to another one, another path on the same host included.
		if was != "" && was != to && b.Secret == nil {
			return p, httpx.Invalid("secret")
		}
	}
	if p.BaseURL == "" {
		return p, httpx.Invalid("base_url")
	}
	if b.Options != nil {
		p.Options = *b.Options
		for name, value := range p.Options {
			if !slices.ContainsFunc(about.Options, func(o driver.Option) bool { return o.Name == name }) ||
				!plain(value, 200) {
				return p, httpx.Invalid("options")
			}
		}
	}
	if p.Options == nil {
		p.Options = map[string]string{}
	}
	for _, o := range about.Options {
		if o.Required && p.Options[o.Name] == "" {
			return p, httpx.Invalid("options")
		}
	}
	for _, x := range []struct {
		field string
		from  opt[int64]
		to    **int64
	}{{"rpm", b.RPM, &p.RPM}, {"tpm", b.TPM, &p.TPM}, {"budget_credits", b.BudgetCredit, &p.BudgetCredit}} {
		if x.from.set {
			*x.to = x.from.value
		}
		if *x.to != nil && **x.to < 0 {
			return p, httpx.Invalid(x.field)
		}
	}
	if b.BudgetWindow.set {
		p.BudgetWindow = b.BudgetWindow.value
	}
	if p.BudgetWindow != nil && !slices.Contains([]string{"day", "week", "month"}, *p.BudgetWindow) ||
		(p.BudgetWindow == nil) != (p.BudgetCredit == nil) {
		return p, httpx.Invalid("budget_window")
	}
	if b.Enabled != nil {
		p.Enabled = *b.Enabled
	}
	return p, nil
}

func (s *Service) seal(ctx context.Context, id string, secret *string) (string, error) {
	if !plain(*secret, 4096) {
		return "", httpx.Invalid("secret")
	}
	sealed, err := s.Sealer.Seal(ctx, sealKey, []byte(*secret), secretPlace(id))
	if err != nil {
		return "", errs.New("key_service_unavailable")
	}
	return sealed, nil
}

func providerID(x domain.Provider) string { return x.ID }

func taken(rows domain.Rows, p domain.Provider) error {
	if slices.ContainsFunc(rows.Providers, func(x domain.Provider) bool { return x.Name == p.Name && x.ID != p.ID }) {
		return httpx.Invalid("name")
	}
	return nil
}

func (s *Service) listProviders(w http.ResponseWriter, r *http.Request) error {
	rows, err := s.Store.Load(r.Context())
	if err != nil {
		return unavailable(err)
	}
	out := []providerView{}
	for _, p := range rows.Providers {
		out = append(out, view(p))
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"providers": out})
}

func (s *Service) oneProvider(r *http.Request) (domain.Provider, error) {
	id, err := pathID(r, domain.PrefixProvider)
	if err != nil {
		return domain.Provider{}, err
	}
	rows, err := s.Store.Load(r.Context())
	if err != nil {
		return domain.Provider{}, unavailable(err)
	}
	p, ok := find(rows.Providers, id, providerID)
	if !ok {
		return p, errs.New("not_found")
	}
	return p, nil
}

func (s *Service) getProvider(w http.ResponseWriter, r *http.Request) error {
	p, err := s.oneProvider(r)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, view(p))
}

func (s *Service) createProvider(w http.ResponseWriter, r *http.Request) error {
	var b providerBody
	if err := decode(r, &b); err != nil {
		return err
	}
	if b.Version != nil {
		return httpx.Invalid("version")
	}
	if b.Driver == nil {
		return httpx.Invalid("driver")
	}
	if b.Secret == nil {
		return httpx.Invalid("secret")
	}
	p, err := s.merge(r.Context(), domain.Provider{ID: ids.New(domain.PrefixProvider), Driver: *b.Driver,
		Enabled: true, Version: 1}, b)
	if err != nil {
		return err
	}
	if p.SecretSealed, err = s.seal(r.Context(), p.ID, b.Secret); err != nil {
		return err
	}
	err = s.Ledger.KeyChanged(r.Context(), p.ID, p.Name, p.Driver, "stored", func() error {
		return s.write(r.Context(), "provider", p.ID, func(rows domain.Rows) ([]store.Change, error) {
			if _, made := find(rows.Providers, p.ID, providerID); made {
				return nil, nil
			}
			return []store.Change{{Table: store.Provider, ID: p.ID, Row: p}}, taken(rows, p)
		})
	})
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusCreated, view(p))
}

func (s *Service) patchProvider(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r, domain.PrefixProvider)
	if err != nil {
		return err
	}
	var b providerBody
	if err := decode(r, &b); err != nil {
		return err
	}
	if b.Driver != nil {
		return httpx.Invalid("driver")
	}
	var sealed string
	if b.Secret != nil {
		if sealed, err = s.seal(r.Context(), id, b.Secret); err != nil {
			return err
		}
	}
	var out domain.Provider
	change := func(rows domain.Rows) ([]store.Change, error) {
		p, ok := find(rows.Providers, id, providerID)
		if !ok {
			return nil, errs.New("not_found")
		}
		if err := same(b.Version, p.Version); err != nil {
			return nil, err
		}
		p, err := s.merge(r.Context(), p, b)
		if err != nil {
			return nil, err
		}
		if sealed != "" {
			p.SecretSealed = sealed
		}
		p.Version++
		out = p
		return []store.Change{{Table: store.Provider, ID: id, Row: p}}, taken(rows, p)
	}
	if b.Secret == nil {
		err = s.write(r.Context(), "provider", id, change)
	} else {
		var was domain.Provider
		if was, err = s.oneProvider(r); err != nil {
			return err
		}
		err = s.Ledger.KeyChanged(r.Context(), id, was.Name, was.Driver, "changed", func() error { return s.write(r.Context(), "provider", id, change) })
	}
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, view(out))
}

func (s *Service) deleteProvider(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r, domain.PrefixProvider)
	if err != nil {
		return err
	}
	was, err := s.oneProvider(r)
	if err != nil {
		return err
	}
	remove := func(rows domain.Rows) ([]store.Change, error) {
		if _, ok := find(rows.Providers, id, providerID); !ok {
			return nil, errs.New("not_found")
		}
		var uses []use
		for _, x := range rows.Routes {
			if x.ProviderID == id {
				uses = append(uses, use{"route", x.ID})
			}
		}
		out := []store.Change{{Table: store.Provider, ID: id}}
		for _, x := range rows.Prices {
			if x.ProviderID == id {
				out = append(out, store.Change{Table: store.Price, ID: x.ID})
			}
		}
		return out, inUse(uses)
	}
	err = s.Ledger.KeyChanged(r.Context(), id, was.Name, was.Driver, "removed", func() error { return s.write(r.Context(), "provider", id, remove) })
	if err != nil {
		return err
	}
	return httpx.NoContent(w)
}

func (s *Service) drivers(w http.ResponseWriter, _ *http.Request) error {
	out := []driver.Description{}
	for _, name := range s.Drivers.Names() {
		d, _ := s.Drivers.Get(name)
		out = append(out, d.Describe())
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"drivers": out})
}
