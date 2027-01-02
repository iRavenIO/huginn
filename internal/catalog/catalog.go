// Package catalog is the service `catalog`: the admin routes of the catalogue, its publication, and how a
// gateway follows it.
package catalog

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/guards"
	"github.com/iRavenIO/huginn/internal/ledger"
	"github.com/iRavenIO/huginn/internal/store"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
)

// Changed is the subject that says the catalogue changed. It is also the record of who changed what.
const Changed = "odin.huginn.catalogue.changed"

const (
	sealKey = "odin-huginn-providers"
	maxBody = 1 << 20
	tries   = 20

	read      = "huginn.catalog.read"
	providers = "huginn.providers.write"
	models    = "huginn.models.write"
	names     = "huginn.names.write"
	guarding  = "huginn.guards.write"
)

// secretPlace binds a sealed secret to its provider.
func secretPlace(provider string) string { return "huginn/provider/" + provider }

// Sealer seals and opens secrets; *sealer.Sealer is one.
type Sealer interface {
	Seal(ctx context.Context, key string, plaintext []byte, aad string) (string, error)
	Open(ctx context.Context, key string, sealed string, aad string) ([]byte, error)
}

// OpenSecret opens the sealed secret of a provider.
func OpenSecret(ctx context.Context, s Sealer, p domain.Provider) ([]byte, error) {
	return s.Open(ctx, sealKey, p.SecretSealed, secretPlace(p.ID))
}

// Service holds what the routes need.
type Service struct {
	Store   store.Store
	Drivers *driver.Registry
	Sealer  Sealer
	Queue   queue.Publisher
	Publish *Publisher
	Clock   clock.Clock
	// Ledger is told of each key of a provider before and after it changes.
	Ledger ledger.Ledger
	// ModelSlugs is the setting huginn.names.model_slugs.
	ModelSlugs func() bool
	// AllowPrivate tells whether a provider may stand at a private address. Nil means that it may not.
	AllowPrivate func() bool
	// TryModel is the try of a model guard, which the gateway's way of asking answers. Nil refuses it.
	TryModel func(r *http.Request, m guards.ModelConfig, text string) (allow bool, reason string, credits int64, err error)
}

// Register adds the routes, each with its permission.
func (s *Service) Register(rt *authz.Router) {
	const base = "/huginn/v1/admin/"
	rule := func(p string) authz.Rule { return authz.Rule{Permission: p} }
	rt.Handle("POST "+base+"rules/order", s.orderRules, rule(names))
	rt.Handle("POST "+base+"rules/try", s.tryRules, rule(read))
	rt.Handle("POST "+base+"guards/order", s.orderGuards, rule(guarding))
	rt.Handle("POST "+base+"guards/{id}/try", s.tryGuard, rule(read))
	rt.Handle("GET "+base+"drivers", s.drivers, rule(read))
	for _, x := range []struct {
		path, write   string
		list, one     httpx.HandlerFunc
		create, patch httpx.HandlerFunc
		remove        httpx.HandlerFunc
	}{
		{"providers", providers, s.listProviders, s.getProvider, s.createProvider, s.patchProvider, s.deleteProvider},
		{"models", models, s.listModels, s.getModel, s.createModel, s.patchModel, s.deleteModel},
		{"routes", models, s.listRoutes, s.getRoute, s.createRoute, s.patchRoute, s.deleteRoute},
		{"prices", models, s.listPrices, s.getPrice, s.createPrice, nil, s.deletePrice},
		{"rules", names, s.listRules, s.getRule, s.createRule, s.patchRule, s.deleteRule},
		{"guards", guarding, s.listGuards, s.getGuard, s.createGuard, s.patchGuard, s.deleteGuard},
		{"names", names, s.listNames, s.getName, s.createName, s.patchName, s.deleteName},
	} {
		rt.Handle("GET "+base+x.path, x.list, rule(read))
		rt.Handle("GET "+base+x.path+"/{id}", x.one, rule(read))
		rt.Handle("POST "+base+x.path, x.create, rule(x.write), httpx.Idempotent())
		if x.patch != nil {
			rt.Handle("PATCH "+base+x.path+"/{id}", x.patch, rule(x.write))
		}
		rt.Handle("DELETE "+base+x.path+"/{id}", x.remove, rule(x.write))
	}
	// The help makes models, routes and prices, so it asks for the permission of those.
	rt.Handle("POST "+base+"providers/{id}/models", s.providerModels, rule(models), httpx.Idempotent())
}

func (s *Service) known() domain.Known {
	return Known(s.Drivers, s.ModelSlugs != nil && s.ModelSlugs())
}

// Known is what validation takes from the drivers and the settings.
func Known(drivers *driver.Registry, modelSlugs bool) domain.Known {
	return domain.Known{ModelSlugs: modelSlugs, Doors: func(name string) (out []string) {
		if d, ok := drivers.Get(name); ok {
			for _, door := range d.Doors() {
				out = append(out, string(door))
			}
		}
		return out
	}}
}

// change makes the changes of one write from the rows as they are. It must not alter the rows.
type change func(domain.Rows) ([]store.Change, error)

// write validates the catalogue as it would be, writes it only if nobody else wrote meanwhile (and starts over
// if somebody did), publishes it and records who did it.
func (s *Service) write(ctx context.Context, kind, id string, op change) error {
	c := credential.From(ctx)
	by := c.User
	if by == "" {
		by = c.Key
	}
	for range tries {
		rows, err := s.Store.Load(ctx)
		if err != nil {
			return unavailable(err)
		}
		changes, err := op(rows)
		if err != nil || len(changes) == 0 {
			return err
		}
		now := s.Clock.Now()
		if err := s.check(rows, apply(rows, changes)); err != nil {
			return err
		}
		done, err := s.Store.Commit(ctx, rows.Version, store.Meta{At: now.UnixMilli(), By: by}, changes)
		if err != nil {
			return unavailable(err)
		}
		if !done {
			continue
		}
		// The write is done: what follows must not turn it into a failure.
		ctx := context.WithoutCancel(ctx)
		if err := s.Publish.Publish(ctx); err != nil {
			logx.Event(ctx, "catalogue.not_published", logx.ErrorKind("publish"))
		}
		err = s.Queue.Publish(ctx, Changed, queue.Actor{Kind: c.Kind, ID: by},
			map[string]any{"version": rows.Version + 1, "kind": kind, "id": id, "by": by})
		if err != nil {
			logx.Event(ctx, "event.not_published", logx.ErrorKind("queue"))
		}
		return nil
	}
	return errs.New("version_conflict")
}

func unavailable(err error) error {
	return errors.Join(errs.New("store_unavailable", map[string]any{"store": "small"}), err)
}

// check refuses a change that breaks a rule which held before.
func (s *Service) check(before, after domain.Rows) error {
	k, now := s.known(), s.Clock.Now()
	old := map[string]bool{}
	for _, v := range domain.Build(before, now).Validate(k) {
		old[v.Key()] = true
	}
	for _, v := range domain.Build(after, now).Validate(k) {
		if !old[v.Key()] {
			return errs.New("catalogue_invalid", map[string]any{"rule": v.Rule, "ids": v.IDs})
		}
	}
	return nil
}

func apply(r domain.Rows, changes []store.Change) domain.Rows {
	for _, c := range changes {
		switch c.Table {
		case store.Provider:
			r.Providers = put(r.Providers, c, func(x domain.Provider) string { return x.ID })
		case store.Model:
			r.Models = put(r.Models, c, func(x domain.Model) string { return x.ID })
		case store.Route:
			r.Routes = put(r.Routes, c, func(x domain.Route) string { return x.ID })
		case store.Price:
			r.Prices = put(r.Prices, c, func(x domain.Price) string { return x.ID })
		case store.Name:
			r.Names = put(r.Names, c, func(x domain.Name) string { return x.ID })
		case store.Rule:
			r.Rules = put(r.Rules, c, func(x domain.Rule) string { return x.ID })
		case store.Guard:
			r.Guards = put(r.Guards, c, func(x domain.Guard) string { return x.ID })
		case store.Ceiling:
			r.Ceilings = put(r.Ceilings, c, func(x domain.Ceiling) string { return x.ID })
		case store.Limit:
			r.Limits = put(r.Limits, c, func(x domain.Limit) string { return x.ID })
		}
	}
	return r
}

func put[T any](list []T, c store.Change, id func(T) string) []T {
	out := slices.DeleteFunc(slices.Clone(list), func(x T) bool { return id(x) == c.ID })
	if v, ok := c.Row.(T); ok {
		out = append(out, v)
	}
	return out
}

func find[T any](list []T, id string, of func(T) string) (T, bool) {
	i := slices.IndexFunc(list, func(x T) bool { return of(x) == id })
	if i < 0 {
		var none T
		return none, false
	}
	return list[i], true
}

// pathID is the id in the path. One that is not of this kind names nothing.
func pathID(r *http.Request, prefix string) (string, error) {
	id := r.PathValue("id")
	if !ids.Valid(id, prefix) {
		return "", errs.New("not_found")
	}
	return id, nil
}

func decode(r *http.Request, v any) error { return httpx.Decode(r, v, maxBody) }

// same tells whether the caller read the present version.
func same(sent *int64, present int64) error {
	if sent == nil {
		return httpx.Invalid("version")
	}
	if *sent != present {
		return errs.New("version_conflict", map[string]any{"version": present})
	}
	return nil
}

type use struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
}

func inUse(uses []use) error {
	if len(uses) == 0 {
		return nil
	}
	return errs.New("in_use", map[string]any{"used_by": uses})
}

// page answers one page of rows ordered by id.
func page[T any](w http.ResponseWriter, r *http.Request, key string, list []T, id func(T) string) error {
	p, err := httpx.ReadPage(r)
	if err != nil {
		return err
	}
	after := ""
	if p.Cursor != "" {
		if err := httpx.DecodeCursor(p.Cursor, &after); err != nil {
			return err
		}
	}
	slices.SortFunc(list, func(a, b T) int { return cmpString(id(a), id(b)) })
	out, next := []T{}, (*string)(nil)
	for _, x := range list {
		if id(x) <= after {
			continue
		}
		if len(out) == p.Limit {
			c := httpx.EncodeCursor(id(out[len(out)-1]))
			next = &c
			break
		}
		out = append(out, x)
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{key: out, "next_cursor": next})
}

func cmpString(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func number(field string, v, low, high int64) error {
	if v < low || v > high {
		return httpx.Invalid(field + "(" + strconv.FormatInt(low, 10) + ".." + strconv.FormatInt(high, 10) + ")")
	}
	return nil
}
