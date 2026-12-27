package catalog

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/guards"
	"github.com/iRavenIO/huginn/internal/store"
)

const (
	maxGuards = 50
	maxNames  = 200 // that one guard may list
)

type guardBody struct {
	Version    *int64          `json:"version"`
	Title      *string         `json:"title"`
	Kind       *string         `json:"kind"`
	Stage      *string         `json:"stage"`
	Action     *string         `json:"action"`
	Config     json.RawMessage `json:"config"`
	StreamMode *string         `json:"stream_mode"`
	Names      *[]string       `json:"names"`
	OnError    *string         `json:"on_error"`
	Enabled    *bool           `json:"enabled"`
}

func guardID(x domain.Guard) string         { return x.ID }
func guardsOf(r domain.Rows) []domain.Guard { return r.Guards }
func guardPosition(x *domain.Guard) *int64  { return &x.Position }
func orderedGuards(list []domain.Guard) []domain.Guard {
	out := append([]domain.Guard{}, list...)
	slices.SortFunc(out, func(a, b domain.Guard) int { return cmp.Compare(a.Position, b.Position) })
	return out
}

// The list is whole and in the order of the positions: there are at most 50.
func (s *Service) listGuards(w http.ResponseWriter, r *http.Request) error {
	rows, err := s.Store.Load(r.Context())
	if err != nil {
		return unavailable(err)
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"guards": orderedGuards(rows.Guards), "next_cursor": nil})
}

func (s *Service) getGuard(w http.ResponseWriter, r *http.Request) error {
	return one(s, w, r, domain.PrefixGuard, guardsOf, guardID)
}

// keptUnread says that a stored guard is one this program cannot read, a newer version's, and that the change
// leaves alone all that makes it so. Its config is then not read again.
func keptUnread(was, x domain.Guard) bool {
	_, err := guards.Parse(was)
	return err != nil && was.Kind == x.Kind && was.Stage == x.Stage && was.Action == x.Action && bytes.Equal(was.Config, x.Config)
}

// mergeGuard takes over what was sent and checks the guard, so that no guard is written that a gateway cannot
// read. What a newer version wrote can still be switched off, renamed and given other names.
func mergeGuard(x domain.Guard, b guardBody) (domain.Guard, error) {
	was := x
	set(&x.Title, b.Title)
	set(&x.Kind, b.Kind)
	set(&x.Stage, b.Stage)
	set(&x.Action, b.Action)
	set(&x.StreamMode, b.StreamMode)
	set(&x.OnError, b.OnError)
	set(&x.Enabled, b.Enabled)
	set(&x.Names, b.Names)
	if b.Config != nil {
		x.Config = b.Config
	}
	switch {
	case strings.TrimSpace(x.Title) == "" || utf8.RuneCountInString(x.Title) > maxTitle:
		return x, httpx.Invalid("title")
	case x.StreamMode == "":
		return x, httpx.Invalid("stream_mode")
	case x.OnError == "":
		return x, httpx.Invalid("on_error")
	case x.Names == nil || len(x.Names) > maxNames || len(slices.Compact(slices.Sorted(slices.Values(x.Names)))) != len(x.Names):
		return x, httpx.Invalid("names")
	}
	if was.Kind != "" && keptUnread(was, x) {
		switch {
		case b.StreamMode != nil && x.StreamMode != guards.Hold && x.StreamMode != guards.Chunk:
			return x, httpx.Invalid("stream_mode")
		case b.OnError != nil && x.OnError != "allow" && x.OnError != guards.Refuse:
			return x, httpx.Invalid("on_error")
		}
		return x, nil
	}
	_, err := guards.Parse(x)
	var wrong guards.Invalid
	if errors.As(err, &wrong) {
		return x, httpx.Invalid(wrong.Field)
	}
	return x, err
}

func (s *Service) createGuard(w http.ResponseWriter, r *http.Request) error {
	var b guardBody
	if err := decode(r, &b); err != nil {
		return err
	}
	if b.Version != nil {
		return httpx.Invalid("version")
	}
	x, err := mergeGuard(domain.Guard{ID: ids.New(domain.PrefixGuard), StreamMode: guards.Hold, OnError: guards.Refuse,
		Names: []string{}, Enabled: true, Version: 1}, b)
	if err != nil {
		return err
	}
	err = s.write(r.Context(), "guard", x.ID, func(rows domain.Rows) ([]store.Change, error) {
		if was, made := find(rows.Guards, x.ID, guardID); made {
			x = was
			return nil, nil
		}
		if len(rows.Guards) >= maxGuards {
			return nil, errs.New("catalogue_invalid", map[string]any{"rule": "guards_max", "ids": []string{}})
		}
		if err := nameJudges(rows, x); err != nil {
			return nil, err
		}
		x.Position = step
		if list := orderedGuards(rows.Guards); len(list) > 0 {
			x.Position = list[len(list)-1].Position + step
		}
		return []store.Change{{Table: store.Guard, ID: x.ID, Row: x}}, nil
	})
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusCreated, x)
}

func (s *Service) patchGuard(w http.ResponseWriter, r *http.Request) error {
	var b guardBody
	if err := decode(r, &b); err != nil {
		return err
	}
	return patch(s, w, r, "guard", store.Guard, domain.PrefixGuard, guardsOf, guardID,
		func(rows domain.Rows, was domain.Guard) (domain.Guard, error) {
			if err := same(b.Version, was.Version); err != nil {
				return was, err
			}
			x, err := mergeGuard(was, b)
			x.Version++
			if err != nil || keptUnread(was, x) {
				return x, err
			}
			return x, nameJudges(rows, x)
		})
}

// deleteGuard writes the delete first, so that the positions of those left are free.
func (s *Service) deleteGuard(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r, domain.PrefixGuard)
	if err != nil {
		return err
	}
	err = s.write(r.Context(), "guard", id, func(rows domain.Rows) ([]store.Change, error) {
		if _, ok := find(rows.Guards, id, guardID); !ok {
			return nil, errs.New("not_found")
		}
		left := slices.DeleteFunc(orderedGuards(rows.Guards), func(o domain.Guard) bool { return o.ID == id })
		return append([]store.Change{{Table: store.Guard, ID: id}}, place(store.Guard, left, guardID, guardPosition)...), nil
	})
	if err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// orderGuards takes every guard once, in the new order.
func (s *Service) orderGuards(w http.ResponseWriter, r *http.Request) error {
	var b orderBody
	if err := decode(r, &b); err != nil {
		return err
	}
	var out []domain.Guard
	err := s.write(r.Context(), "guard", "", func(rows domain.Rows) (changes []store.Change, err error) {
		out, changes, err = reorder(b.IDs, rows.Guards, store.Guard, guardID, guardPosition)
		return changes, err
	})
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"guards": out, "next_cursor": nil})
}

// tryGuard shows what a guard says of a text. It runs what the gateway runs, and stores and logs
// nothing. The try of a model guard is that of package inspect.
func (s *Service) tryGuard(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r, domain.PrefixGuard)
	if err != nil {
		return err
	}
	var b struct {
		Text string `json:"text"`
	}
	if err := decode(r, &b); err != nil {
		return err
	}
	rows, err := s.Store.Load(r.Context())
	if err != nil {
		return unavailable(err)
	}
	x, ok := find(rows.Guards, id, guardID)
	if !ok {
		return errs.New("not_found")
	}
	g, err := guards.Parse(x)
	if err != nil {
		return httpx.Invalid("kind")
	}
	if g.Model != nil {
		return s.tryModel(w, r, *g.Model, b.Text)
	}
	finds, masked := g.Until(r.Context()).Try(b.Text)
	if r.Context().Err() != nil {
		return nil // the member left: nobody reads an answer, and half a look says nothing
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"fired": len(finds) > 0, "finds": finds, "masked": masked})
}

// tryModel asks a model guard's model, which costs: it takes the right to change guards.
func (s *Service) tryModel(w http.ResponseWriter, r *http.Request, m guards.ModelConfig, text string) error {
	if err := (authz.Rule{Permission: guarding}).Decide(credential.From(r.Context())); err != nil {
		return err
	}
	if s.TryModel == nil {
		return errs.New("model_unavailable")
	}
	allow, reason, credits, err := s.TryModel(r, m, text)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"allow": allow, "reason": reason, "credits": credits})
}

// judges says whether a name is there, on and serves openai_chat: what the name of a model guard must do.
func judges(rows domain.Rows, name string) bool {
	return slices.ContainsFunc(rows.Names, func(n domain.Name) bool {
		return n.Name == name && n.Enabled && slices.ContainsFunc(n.Models, func(m domain.NameModel) bool {
			return slices.ContainsFunc(rows.Models, func(x domain.Model) bool {
				return x.ID == m.Model && x.Enabled && slices.Contains(x.Doors, "openai_chat")
			})
		})
	})
}

// guardName is the name a model guard asks, empty for any other guard.
func guardName(g domain.Guard) string {
	var config struct {
		Name string `json:"name"`
	}
	if g.Kind != guards.Model || json.Unmarshal(g.Config, &config) != nil {
		return ""
	}
	return config.Name
}

// nameJudges refuses the write of a guard that is on and whose name cannot judge.
func nameJudges(rows domain.Rows, g domain.Guard) error {
	if name := guardName(g); name != "" && g.Enabled && !judges(rows, name) {
		return errs.New("catalogue_invalid", map[string]any{"rule": "guard_refs", "ids": []string{g.ID}})
	}
	return nil
}
