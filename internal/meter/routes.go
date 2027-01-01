package meter

import (
	"encoding/json"
	"errors"
	"math"
	"math/bits"
	"net/http"
	"slices"
	"time"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/meterkeys"
	"github.com/iRavenIO/huginn/internal/store"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
)

const (
	usageRead     = "huginn.usage.read"
	ceilingsRead  = "huginn.ceilings.read"
	ceilingsWrite = "huginn.ceilings.write"
	maxBody       = 1 << 16
)

// Register adds the routes, each with its permission.
func (s *Service) Register(rt *authz.Router) {
	const base = "/huginn/v1/"
	need := func(p string) authz.Rule { return authz.Rule{Permission: p} }
	rt.Handle("GET "+base+"usage", s.usage, need(usageRead))
	rt.Handle("GET "+base+"usage/calls", s.calls, need(usageRead))
	// A signed-in user, or a user's own key. An installation key has no own usage.
	rt.Handle("GET "+base+"usage/me", s.me, authz.Rule{AllowUser: true, UserScope: "huginn.call"})
	rt.Handle("GET "+base+"ceilings/state", s.state, need(ceilingsRead))
	rt.Handle("POST "+base+"ceilings/{id}/raise", s.raiseCeiling, need(ceilingsWrite))
	rt.Handle("DELETE "+base+"ceilings/{id}/raise", s.endRaise, need(ceilingsWrite))
	rt.Handle("GET "+base+"ceilings/{id}/spending", s.spending, need(ceilingsRead))
	rt.Handle("PUT "+base+"runs/{run}/frame", s.putFrame, need(frameRight))
	rt.Handle("GET "+base+"runs/{run}/frame", s.getFrame, authz.Rule{Permission: frameRight, AllowUser: true})
	for _, x := range []struct {
		path                                  string
		list, one, create, patch, removeRoute httpx.HandlerFunc
	}{
		{"ceilings", s.listCeilings, s.getCeiling, s.createCeiling, s.patchCeiling, s.deleteCeiling},
		{"limits", s.listLimits, s.getLimit, s.createLimit, s.patchLimit, s.deleteLimit},
	} {
		rt.Handle("GET "+base+x.path, x.list, need(ceilingsRead))
		rt.Handle("GET "+base+x.path+"/{id}", x.one, need(ceilingsRead))
		rt.Handle("POST "+base+x.path, x.create, need(ceilingsWrite), httpx.Idempotent())
		rt.Handle("PATCH "+base+x.path+"/{id}", x.patch, need(ceilingsWrite))
		rt.Handle("DELETE "+base+x.path+"/{id}", x.removeRoute, need(ceilingsWrite))
	}
}

func (s *Service) load(r *http.Request) (domain.Rows, error) {
	rows, err := s.Catalog.Store.Load(r.Context())
	if err != nil {
		return rows, errors.Join(errs.New("store_unavailable", map[string]any{"store": "small"}), err)
	}
	return rows, nil
}

func ceilingID(c domain.Ceiling) string { return c.ID }
func limitID(l domain.Limit) string     { return l.ID }

func listOf[T any](s *Service, w http.ResponseWriter, r *http.Request, key string, of func(domain.Rows) []T) error {
	rows, err := s.load(r)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{key: append([]T{}, of(rows)...)})
}

func find[T any](list []T, id string, of func(T) string) (T, error) {
	i := slices.IndexFunc(list, func(x T) bool { return of(x) == id })
	if i < 0 {
		var none T
		return none, errs.New("not_found")
	}
	return list[i], nil
}

func oneOf[T any](s *Service, w http.ResponseWriter, r *http.Request, of func(domain.Rows) []T, id func(T) string) error {
	rows, err := s.load(r)
	if err != nil {
		return err
	}
	v, err := find(of(rows), r.PathValue("id"), id)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, v)
}

// ceilingView is a ceiling as the routes answer it: enabled is said also when it is false, and the raise is
// said while it is in force and is null else.
type ceilingView struct {
	domain.Ceiling
	Enabled      bool       `json:"enabled"`
	RaisedCredit *int64     `json:"raised_credits"`
	RaisedUntil  *time.Time `json:"raised_until"`
}

func (s *Service) showCeiling(c domain.Ceiling) ceilingView {
	v := ceilingView{Ceiling: c, Enabled: c.Enabled}
	if _, raised := c.LimitAt(s.Clock.Now()); raised {
		v.RaisedCredit, v.RaisedUntil = c.RaisedCredit, c.RaisedUntil
	}
	return v
}

func ceilingsOf(r domain.Rows) []domain.Ceiling { return r.Ceilings }
func limitsOf(r domain.Rows) []domain.Limit     { return r.Limits }

func (s *Service) listCeilings(w http.ResponseWriter, r *http.Request) error {
	return listOf(s, w, r, "ceilings", func(rows domain.Rows) []ceilingView {
		out := []ceilingView{}
		for _, c := range rows.Ceilings {
			out = append(out, s.showCeiling(c))
		}
		return out
	})
}
func (s *Service) getCeiling(w http.ResponseWriter, r *http.Request) error {
	rows, err := s.load(r)
	if err != nil {
		return err
	}
	c, err := find(rows.Ceilings, r.PathValue("id"), ceilingID)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, s.showCeiling(c))
}
func (s *Service) listLimits(w http.ResponseWriter, r *http.Request) error {
	return listOf(s, w, r, "limits", limitsOf)
}
func (s *Service) getLimit(w http.ResponseWriter, r *http.Request) error {
	return oneOf(s, w, r, limitsOf, limitID)
}

// subjectAllowed refuses a subject id that is missing, present where none belongs, or not an id.
func subjectAllowed(kind, id string) error {
	none := kind == "installation" || kind == "user_default" || kind == "key_default"
	if none != (id == "") || id != "" && !callForm.MatchString(id) {
		return httpx.Invalid("subject_id")
	}
	return nil
}

type ceilingBody struct {
	SubjectKind *string `json:"subject_kind"`
	SubjectID   *string `json:"subject_id"`
	Window      *string `json:"window"`
	Limit       *int64  `json:"limit_credits"`
	WarnPercent *int64  `json:"warn_percent"`
	Enabled     *bool   `json:"enabled"`
	Version     *int64  `json:"version"`
}

func (b ceilingBody) numbers(c *domain.Ceiling) error {
	if b.Limit != nil {
		c.Limit = *b.Limit
	}
	if b.WarnPercent != nil {
		c.WarnPercent = *b.WarnPercent
	}
	if b.Enabled != nil {
		c.Enabled = *b.Enabled
	}
	if c.Limit < 0 || c.Limit > meterkeys.MaxAmount {
		return httpx.Invalid("limit_credits")
	}
	if c.WarnPercent < 1 || c.WarnPercent > 100 {
		return httpx.Invalid("warn_percent")
	}
	return nil
}

func (s *Service) createCeiling(w http.ResponseWriter, r *http.Request) error {
	var b ceilingBody
	if err := httpx.Decode(r, &b, maxBody); err != nil {
		return err
	}
	c := domain.Ceiling{ID: ids.New(domain.PrefixCeiling), WarnPercent: 80, Enabled: true, Version: 1}
	if b.SubjectKind == nil || !slices.Contains([]string{"installation", "group", "user", "user_default", "key", "key_default"}, *b.SubjectKind) {
		return httpx.Invalid("subject_kind")
	}
	c.SubjectKind = *b.SubjectKind
	if b.SubjectID != nil {
		c.SubjectID = *b.SubjectID
	}
	if err := subjectAllowed(c.SubjectKind, c.SubjectID); err != nil {
		return err
	}
	if b.Window == nil || !slices.Contains([]string{domain.WindowDay, domain.WindowWeek, domain.WindowMonth}, *b.Window) {
		return httpx.Invalid("window")
	}
	c.Window = *b.Window
	if b.Limit == nil {
		return httpx.Invalid("limit_credits")
	}
	if err := b.numbers(&c); err != nil {
		return err
	}
	err := s.Catalog.Write(r.Context(), "ceiling", c.ID, func(rows domain.Rows) ([]store.Change, error) {
		for _, o := range rows.Ceilings {
			if o.SubjectKind == c.SubjectKind && o.SubjectID == c.SubjectID && o.Window == c.Window {
				if o.ID == c.ID {
					return nil, nil
				}
				return nil, httpx.Invalid("window")
			}
		}
		return []store.Change{{Table: store.Ceiling, ID: c.ID, Row: c}}, nil
	})
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusCreated, s.showCeiling(c))
}

func (s *Service) patchCeiling(w http.ResponseWriter, r *http.Request) error {
	var b ceilingBody
	if err := httpx.Decode(r, &b, maxBody); err != nil {
		return err
	}
	if b.SubjectKind != nil || b.SubjectID != nil || b.Window != nil {
		return httpx.Invalid("subject_kind")
	}
	id := r.PathValue("id")
	var out domain.Ceiling
	err := s.Catalog.Write(r.Context(), "ceiling", id, func(rows domain.Rows) ([]store.Change, error) {
		c, err := find(rows.Ceilings, id, ceilingID)
		if err != nil {
			return nil, err
		}
		if err := version(b.Version, c.Version); err != nil {
			return nil, err
		}
		if err := b.numbers(&c); err != nil {
			return nil, err
		}
		// A raise that the new limit reaches is gone; any other stays.
		if c.RaisedCredit != nil && c.Limit >= *c.RaisedCredit {
			c.RaisedCredit, c.RaisedUntil = nil, nil
		}
		c.Version++
		out = c
		return []store.Change{{Table: store.Ceiling, ID: id, Row: c}}, nil
	})
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, s.showCeiling(out))
}

// longestRaise is how far ahead a raise may end.
const longestRaise = 31 * 24 * time.Hour

func (s *Service) raiseCeiling(w http.ResponseWriter, r *http.Request) error {
	var b struct {
		Credits *int64     `json:"raised_credits"`
		Until   *time.Time `json:"raised_until"`
		Version *int64     `json:"version"`
	}
	if err := httpx.Decode(r, &b, maxBody); err != nil {
		return err
	}
	return s.setRaise(w, r, func(c *domain.Ceiling) error {
		if err := version(b.Version, c.Version); err != nil {
			return err
		}
		if b.Credits == nil || *b.Credits <= c.Limit || *b.Credits > meterkeys.MaxAmount {
			return httpx.Invalid("raised_credits")
		}
		now := s.Clock.Now()
		if b.Until == nil || !b.Until.After(now) || b.Until.After(now.Add(longestRaise)) {
			return httpx.Invalid("raised_until")
		}
		until := b.Until.UTC().Truncate(time.Millisecond)
		c.RaisedCredit, c.RaisedUntil = b.Credits, &until
		return nil
	})
}

// endRaise ends a raise before its time: its end becomes now, so that the meter's pass still sees that a raise
// ended in this window. A ceiling with no raise in force stays as it is.
func (s *Service) endRaise(w http.ResponseWriter, r *http.Request) error {
	return s.setRaise(w, r, func(c *domain.Ceiling) error {
		if now := s.Clock.Now(); c.RaisedUntil != nil && now.Before(*c.RaisedUntil) {
			until := now.UTC().Truncate(time.Millisecond)
			c.RaisedUntil = &until
		}
		return nil
	})
}

func (s *Service) setRaise(w http.ResponseWriter, r *http.Request, set func(*domain.Ceiling) error) error {
	id := r.PathValue("id")
	var out domain.Ceiling
	err := s.Catalog.Write(r.Context(), "ceiling", id, func(rows domain.Rows) ([]store.Change, error) {
		c, err := find(rows.Ceilings, id, ceilingID)
		if err != nil {
			return nil, err
		}
		before := c.RaisedUntil
		if err := set(&c); err != nil {
			return nil, err
		}
		out = c
		if c.RaisedUntil == before {
			return nil, nil
		}
		c.Version++
		out = c
		return []store.Change{{Table: store.Ceiling, ID: id, Row: c}}, nil
	})
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, s.showCeiling(out))
}

func version(sent *int64, present int64) error {
	if sent == nil {
		return httpx.Invalid("version")
	}
	if *sent != present {
		return errs.New("version_conflict", map[string]any{"version": present})
	}
	return nil
}

func remove[T any](s *Service, w http.ResponseWriter, r *http.Request, kind, table string, of func(domain.Rows) []T, key func(T) string) error {
	id := r.PathValue("id")
	err := s.Catalog.Write(r.Context(), kind, id, func(rows domain.Rows) ([]store.Change, error) {
		if _, err := find(of(rows), id, key); err != nil {
			return nil, err
		}
		return []store.Change{{Table: table, ID: id}}, nil
	})
	if err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *Service) deleteCeiling(w http.ResponseWriter, r *http.Request) error {
	return remove(s, w, r, "ceiling", store.Ceiling, ceilingsOf, ceilingID)
}

func (s *Service) deleteLimit(w http.ResponseWriter, r *http.Request) error {
	return remove(s, w, r, "limit", store.Limit, limitsOf, limitID)
}

// A limit's numbers may be set to null, which means that there is none; a number that is left out stays.
type limitBody struct {
	SubjectKind *string         `json:"subject_kind"`
	SubjectID   *string         `json:"subject_id"`
	RPM         json.RawMessage `json:"rpm"`
	TPM         json.RawMessage `json:"tpm"`
	Concurrent  json.RawMessage `json:"concurrent"`
	Version     *int64          `json:"version"`
}

func (b limitBody) numbers(l *domain.Limit) error {
	for _, x := range []struct {
		name string
		raw  json.RawMessage
		to   **int64
	}{{"rpm", b.RPM, &l.RPM}, {"tpm", b.TPM, &l.TPM}, {"concurrent", b.Concurrent, &l.Concurrent}} {
		if x.raw == nil {
			continue
		}
		var n *int64
		if json.Unmarshal(x.raw, &n) != nil || n != nil && (*n < 0 || *n > 1_000_000_000_000) {
			return httpx.Invalid(x.name)
		}
		*x.to = n
	}
	return nil
}

func (s *Service) createLimit(w http.ResponseWriter, r *http.Request) error {
	var b limitBody
	if err := httpx.Decode(r, &b, maxBody); err != nil {
		return err
	}
	l := domain.Limit{ID: ids.New(domain.PrefixLimit), Version: 1}
	if b.SubjectKind == nil || !slices.Contains([]string{"installation", "user", "user_default", "key", "key_default"}, *b.SubjectKind) {
		return httpx.Invalid("subject_kind")
	}
	l.SubjectKind = *b.SubjectKind
	if b.SubjectID != nil {
		l.SubjectID = *b.SubjectID
	}
	if err := subjectAllowed(l.SubjectKind, l.SubjectID); err != nil {
		return err
	}
	if err := b.numbers(&l); err != nil {
		return err
	}
	err := s.Catalog.Write(r.Context(), "limit", l.ID, func(rows domain.Rows) ([]store.Change, error) {
		for _, o := range rows.Limits {
			if o.SubjectKind == l.SubjectKind && o.SubjectID == l.SubjectID {
				if o.ID == l.ID {
					return nil, nil
				}
				return nil, httpx.Invalid("subject_id")
			}
		}
		return []store.Change{{Table: store.Limit, ID: l.ID, Row: l}}, nil
	})
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusCreated, l)
}

func (s *Service) patchLimit(w http.ResponseWriter, r *http.Request) error {
	var b limitBody
	if err := httpx.Decode(r, &b, maxBody); err != nil {
		return err
	}
	if b.SubjectKind != nil || b.SubjectID != nil {
		return httpx.Invalid("subject_kind")
	}
	id := r.PathValue("id")
	var out domain.Limit
	err := s.Catalog.Write(r.Context(), "limit", id, func(rows domain.Rows) ([]store.Change, error) {
		l, err := find(rows.Limits, id, limitID)
		if err != nil {
			return nil, err
		}
		if err := version(b.Version, l.Version); err != nil {
			return nil, err
		}
		if err := b.numbers(&l); err != nil {
			return nil, err
		}
		l.Version++
		out = l
		return []store.Change{{Table: store.Limit, ID: id, Row: l}}, nil
	})
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, out)
}

// cellsReady refuses to say what is used while the cells may be empty.
func (s *Service) cellsReady(r *http.Request) error {
	if ready, err := s.Meter.Ready(r.Context()); err != nil || !ready {
		return errors.Join(errs.New("meter_unavailable"), err)
	}
	return nil
}

func (s *Service) state(w http.ResponseWriter, r *http.Request) error {
	q := r.URL.Query()
	for name, v := range q {
		if name != "subject_kind" && name != "subject_id" || len(v) != 1 {
			return httpx.Invalid(name)
		}
	}
	if err := s.cellsReady(r); err != nil {
		return err
	}
	rows, err := s.load(r)
	if err != nil {
		return err
	}
	zone, err := s.Zone()
	if err != nil {
		return err
	}
	var cells []meterkeys.Cell
	var of []domain.Ceiling
	var starts []time.Time
	for _, c := range rows.Ceilings {
		if k := q.Get("subject_kind"); k != "" && k != c.SubjectKind {
			continue
		}
		subject := c.SubjectID
		switch c.SubjectKind {
		case "user_default", "key_default":
			// A default has a cell for each subject, so one is asked for by its id.
			if subject = q.Get("subject_id"); subject == "" || q.Get("subject_kind") == "" {
				continue
			}
		case "installation":
			subject = "-"
		}
		if id := q.Get("subject_id"); id != "" && id != subject || !c.Enabled {
			continue
		}
		window, err := domain.WindowAt(c.Window, s.Clock.Now(), zone)
		if err != nil {
			return err
		}
		kind := c.SubjectKind
		switch kind {
		case "user_default":
			kind = "user"
		case "key_default":
			kind = "key"
		}
		if !callForm.MatchString(subject) {
			return httpx.Invalid("subject_id")
		}
		limit, _ := c.LimitAt(s.Clock.Now())
		cells = append(cells, meterkeys.Cell{Kind: kind, ID: subject, Window: c.Window, Stamp: window.Stamp, Limit: limit, ResetsAt: window.End})
		starts = append(starts, window.Start)
		of = append(of, c)
	}
	amounts, err := s.Meter.State(r.Context(), cells)
	if err != nil {
		return errors.Join(errs.New("meter_unavailable"), err)
	}
	out := []map[string]any{}
	for i, a := range amounts {
		out = append(out, map[string]any{"ceiling": of[i].ID, "window": cells[i].Window, "start": cells[i].Stamp,
			"starts_at": starts[i].UTC(), "resets_at": cells[i].ResetsAt.UTC(), "raised_until": s.showCeiling(of[i]).RaisedUntil,
			"settled": a.Settled, "held": a.Held, "limit_credits": cells[i].Limit})
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"cells": out})
}

// percent is the part of limit that used is, in whole percent and rounded down. It may be over 100. A limit
// of 0 has no part: the answer is 0 when nothing is used and 100 when something is.
func percent(used, limit int64) int64 {
	if used <= 0 {
		return 0
	}
	if limit <= 0 {
		return 100
	}
	hi, lo := bits.Mul64(uint64(used), 100)
	if hi >= uint64(limit) {
		return math.MaxInt64
	}
	q, _ := bits.Div64(hi, lo, uint64(limit))
	return int64(min(q, uint64(math.MaxInt64)))
}

// me answers the caller's own usage. The user is taken from the credential and never from the request.
// A ceiling of the installation or of a group counts the spending of others, so its amounts are answered only
// to a caller who may read the usage of all; every other caller gets the part used in percent.
func (s *Service) me(w http.ResponseWriter, r *http.Request) error {
	caller := credential.From(r.Context())
	if caller.User == "" {
		return errs.New("forbidden")
	}
	q := r.URL.Query()
	asked, err := s.ask(q, allowed("group_by"), allowed("day", "name"), false)
	if err != nil {
		return err
	}
	zone, err := s.Zone()
	if err != nil {
		return err
	}
	now := s.Clock.Now()
	out := map[string]any{}
	for key, window := range map[string]string{"today": domain.WindowDay, "month": domain.WindowMonth} {
		win, err := domain.WindowAt(window, now, zone)
		if err != nil {
			return err
		}
		own := &question{}
		own.and("tenant = ?", s.Tenant)
		own.and("user = ?", caller.User)
		own.and("at >= toDateTime64(?, 3, 'UTC')", utc(win.Start))
		own.and("at < toDateTime64(?, 3, 'UTC')", utc(win.End))
		sums, err := s.sums(r.Context(), own, nil)
		if err != nil {
			return err
		}
		out[key] = map[string]any{"credits": sums[0]["credits"], "calls": sums[0]["calls"]}
	}
	if len(asked.groups) > 0 {
		asked.and("user = ?", caller.User)
		if out["rows"], err = s.sums(r.Context(), asked, asked.groups); err != nil {
			return err
		}
	}
	if err := s.cellsReady(r); err != nil {
		return err
	}
	rows, err := s.load(r)
	if err != nil {
		return err
	}
	cat := meterkeys.Catalogue{Zone: zone, Providers: map[string]*meterkeys.Budget{"none": nil}}
	for _, c := range rows.Ceilings {
		if c.Enabled {
			cat.Ceilings = append(cat.Ceilings, meterkeys.Of(c))
		}
	}
	cells, err := meterkeys.Cells(cat, meterkeys.Caller{User: caller.User, Key: caller.Key, Groups: caller.Groups}, "none", now)
	if err != nil {
		return err
	}
	amounts, err := s.Meter.State(r.Context(), cells)
	if err != nil {
		return errors.Join(errs.New("meter_unavailable"), err)
	}
	readsAll := authz.Rule{Permission: usageRead}.Decide(caller) == nil
	ceilings := []map[string]any{}
	for i, a := range amounts {
		used := a.Settled + a.Held
		view := map[string]any{"subject_kind": cells[i].Kind, "window": cells[i].Window,
			"used_percent": percent(used, cells[i].Limit), "resets_at": cells[i].ResetsAt}
		// Named are the kinds that are the caller's own: a kind that comes later stays closed.
		if readsAll || cells[i].Kind == meterkeys.KindUser || cells[i].Kind == meterkeys.KindKey {
			view["limit_credits"], view["used_credits"] = cells[i].Limit, used
		}
		ceilings = append(ceilings, view)
	}
	out["ceilings"] = ceilings
	return httpx.JSON(w, http.StatusOK, out)
}
