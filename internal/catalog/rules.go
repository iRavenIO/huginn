package catalog

import (
	"bytes"
	"cmp"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/rules"
	"github.com/iRavenIO/huginn/internal/store"
)

const (
	maxRules    = 200
	maxTitle    = 200
	maxAnyInput = 1 << 40
	step        = 10 // between two positions
)

type ruleBody struct {
	Version *int64          `json:"version"`
	Title   *string         `json:"title"`
	When    json.RawMessage `json:"when"`
	Then    json.RawMessage `json:"then"`
	Enabled *bool           `json:"enabled"`
}

func ruleID(x domain.Rule) string         { return x.ID }
func rulesOf(r domain.Rows) []domain.Rule { return r.Rules }

func ordered(list []domain.Rule) []domain.Rule {
	out := append([]domain.Rule{}, list...)
	slices.SortFunc(out, func(a, b domain.Rule) int { return cmp.Compare(a.Position, b.Position) })
	return out
}

// place writes the positions 10, 20, 30 in the order of the list. A position is unique, so those that change
// first move out of the way.
func place[T any](table string, list []T, id func(T) string, at func(*T) *int64) []store.Change {
	var away, to []store.Change
	for i, x := range list {
		position := int64(i+1) * step
		if *at(&x) == position {
			continue
		}
		*at(&x) = -position
		away = append(away, store.Change{Table: table, ID: id(x), Row: x})
		*at(&x) = position
		to = append(to, store.Change{Table: table, ID: id(x), Row: x})
	}
	return append(away, to...)
}

func rulePosition(x *domain.Rule) *int64 { return &x.Position }

// reorder takes every row once, in the new order, and writes their positions.
func reorder[T any](want []string, rows []T, table string, id func(T) string, at func(*T) *int64) ([]T, []store.Change, error) {
	left := map[string]T{}
	for _, x := range rows {
		left[id(x)] = x
	}
	out := []T{}
	for _, one := range want {
		x, ok := left[one]
		if !ok {
			return nil, nil, httpx.Invalid("ids")
		}
		delete(left, one)
		out = append(out, x)
	}
	if len(left) > 0 {
		return nil, nil, httpx.Invalid("ids")
	}
	changes := place(table, out, id, at)
	for i := range out {
		*at(&out[i]) = int64(i+1) * step
	}
	return out, changes, nil
}

// The list is whole and in the order of the positions: there are at most 200.
func (s *Service) listRules(w http.ResponseWriter, r *http.Request) error {
	rows, err := s.Store.Load(r.Context())
	if err != nil {
		return unavailable(err)
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"rules": ordered(rows.Rules), "next_cursor": nil})
}

func (s *Service) getRule(w http.ResponseWriter, r *http.Request) error {
	return one(s, w, r, domain.PrefixRule, rulesOf, ruleID)
}

func mergeRule(x domain.Rule, b ruleBody) (domain.Rule, error) {
	set(&x.Title, b.Title)
	set(&x.Enabled, b.Enabled)
	if b.When != nil {
		x.When = b.When
	}
	if b.Then != nil {
		x.Then = b.Then
	}
	if strings.TrimSpace(x.Title) == "" || utf8.RuneCountInString(x.Title) > maxTitle {
		return x, httpx.Invalid("title")
	}
	return x, nil
}

// checkRule reads the rule as the gateway does and checks the name it gives: it must exist, and be on when the
// rule is.
func (s *Service) checkRule(rows domain.Rows, x domain.Rule) error {
	read, err := rules.Parse(x)
	switch err {
	case nil:
	case rules.ErrThen:
		return httpx.Invalid("then")
	default:
		return httpx.Invalid("when")
	}
	name := read.Then.UseName
	if name == "" {
		return nil
	}
	found, on := false, false
	if i := slices.IndexFunc(rows.Names, func(n domain.Name) bool { return n.Name == name }); i >= 0 {
		found, on = true, rows.Names[i].Enabled
	} else if i := slices.IndexFunc(rows.Models, func(m domain.Model) bool { return m.Slug == name }); i >= 0 && s.ModelSlugs() {
		found, on = true, rows.Models[i].Enabled
	}
	if !found || x.Enabled && !on {
		return httpx.Invalid("then.use_name")
	}
	return nil
}

// noListOnBoolean refuses in and not_in on a field that is true or false, naming the condition. A rule that was
// written with one before goes on as it did.
func noListOnBoolean(when json.RawMessage) error {
	var conditions []struct {
		Field string `json:"field"`
		Op    string `json:"op"`
	}
	if json.Unmarshal(when, &conditions) != nil {
		return nil // checkRule refuses it
	}
	for i, c := range conditions {
		if (c.Field == "stream" || c.Field == "has_tools" || c.Field == "has_images") && (c.Op == "in" || c.Op == "not_in") {
			return httpx.Invalid("when." + strconv.Itoa(i))
		}
	}
	return nil
}

func (s *Service) createRule(w http.ResponseWriter, r *http.Request) error {
	var b ruleBody
	if err := decode(r, &b); err != nil {
		return err
	}
	if b.Version != nil {
		return httpx.Invalid("version")
	}
	x, err := mergeRule(domain.Rule{ID: ids.New(domain.PrefixRule), Enabled: true, Version: 1}, b)
	if err != nil {
		return err
	}
	err = s.write(r.Context(), "rule", x.ID, func(rows domain.Rows) ([]store.Change, error) {
		if was, made := find(rows.Rules, x.ID, ruleID); made {
			x = was
			return nil, nil
		}
		if len(rows.Rules) >= maxRules {
			return nil, errs.New("catalogue_invalid", map[string]any{"rule": "rules_max", "ids": []string{}})
		}
		x.Position = step
		if list := ordered(rows.Rules); len(list) > 0 {
			x.Position = list[len(list)-1].Position + step
		}
		if err := noListOnBoolean(x.When); err != nil {
			return nil, err
		}
		return []store.Change{{Table: store.Rule, ID: x.ID, Row: x}}, s.checkRule(rows, x)
	})
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusCreated, x)
}

func (s *Service) patchRule(w http.ResponseWriter, r *http.Request) error {
	var b ruleBody
	if err := decode(r, &b); err != nil {
		return err
	}
	return patch(s, w, r, "rule", store.Rule, domain.PrefixRule, rulesOf, ruleID,
		func(rows domain.Rows, was domain.Rule) (domain.Rule, error) {
			if err := same(b.Version, was.Version); err != nil {
				return was, err
			}
			x, err := mergeRule(was, b)
			if err != nil {
				return was, err
			}
			x.Version++
			// A rule of a newer version can still be switched off and renamed.
			if _, err := rules.Parse(was); err != nil && bytes.Equal(was.When, x.When) && bytes.Equal(was.Then, x.Then) {
				return x, nil
			}
			if !bytes.Equal(was.When, x.When) {
				if err := noListOnBoolean(x.When); err != nil {
					return x, err
				}
			}
			return x, s.checkRule(rows, x)
		})
}

// deleteRule writes the delete first, so that the positions of those left are free.
func (s *Service) deleteRule(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r, domain.PrefixRule)
	if err != nil {
		return err
	}
	err = s.write(r.Context(), "rule", id, func(rows domain.Rows) ([]store.Change, error) {
		if _, ok := find(rows.Rules, id, ruleID); !ok {
			return nil, errs.New("not_found")
		}
		left := slices.DeleteFunc(ordered(rows.Rules), func(o domain.Rule) bool { return o.ID == id })
		return append([]store.Change{{Table: store.Rule, ID: id}}, place(store.Rule, left, ruleID, rulePosition)...), nil
	})
	if err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

type orderBody struct {
	IDs []string `json:"ids"`
}

// orderRules takes every rule once, in the new order.
func (s *Service) orderRules(w http.ResponseWriter, r *http.Request) error {
	var b orderBody
	if err := decode(r, &b); err != nil {
		return err
	}
	var out []domain.Rule
	err := s.write(r.Context(), "rule", "", func(rows domain.Rows) (changes []store.Change, err error) {
		out, changes, err = reorder(b.IDs, rows.Rules, store.Rule, ruleID, rulePosition)
		return changes, err
	})
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"rules": out, "next_cursor": nil})
}

type tryBody struct {
	Name        string `json:"name"`
	Door        string `json:"door"`
	Stream      bool   `json:"stream"`
	HasTools    bool   `json:"has_tools"`
	HasImages   bool   `json:"has_images"`
	InputTokens int64  `json:"input_tokens"`
	Caller      string `json:"caller"`
	User        *struct {
		Role   string            `json:"role"`
		Groups []string          `json:"groups"`
		Attrs  map[string]string `json:"attrs"`
	} `json:"user"`
	Key  string            `json:"key"`
	Tags map[string]string `json:"tags"`
}

func (b tryBody) check() error {
	switch {
	case b.Name == "":
		return httpx.Invalid("name")
	case !slices.Contains([]string{"openai_chat", "openai_responses", "embeddings", "native", "anthropic_messages"}, b.Door):
		return httpx.Invalid("door")
	case !slices.Contains([]string{"user", "user_key", "key"}, b.Caller):
		return httpx.Invalid("caller")
	case len(b.Tags) > rules.MaxTags:
		return httpx.Invalid("tags")
	}
	if err := number("input_tokens", b.InputTokens, 0, maxAnyInput); err != nil {
		return err
	}
	for name, value := range b.Tags {
		if !rules.ValidTag(name, value) {
			return httpx.Invalid("tags")
		}
	}
	return nil
}

// tryRules says what the rules that are on would do with a call. It runs what the gateway runs and writes
// nothing.
func (s *Service) tryRules(w http.ResponseWriter, r *http.Request) error {
	var b tryBody
	if err := decode(r, &b); err != nil {
		return err
	}
	if err := b.check(); err != nil {
		return err
	}
	rows, err := s.Store.Load(r.Context())
	if err != nil {
		return unavailable(err)
	}
	in := rules.Input{Name: b.Name, Door: b.Door, Stream: b.Stream, HasTools: b.HasTools, HasImages: b.HasImages,
		InputTokens: b.InputTokens, Caller: b.Caller, Key: b.Key, Tags: b.Tags}
	if u := b.User; u != nil {
		in.User = &rules.User{Role: u.Role, Groups: u.Groups, Attrs: u.Attrs}
	}
	doc := domain.Build(rows, s.Clock.Now())
	list, _ := rules.Compile(doc.Rules)
	names := rules.Holding(doc, in.Name, s.ModelSlugs != nil && s.ModelSlugs())
	matched, checked := rules.Evaluate(list, rules.Facts(in), rules.Aliases(in, names)...)
	out := map[string]any{"matched": nil, "then": nil, "checked": checked}
	if matched != nil {
		out["matched"], out["then"] = matched.ID, matched.Then
	}
	return httpx.JSON(w, http.StatusOK, out)
}
