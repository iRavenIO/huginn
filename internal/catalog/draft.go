package catalog

import (
	"bytes"
	"cmp"
	"encoding/json"
	"io"
	"slices"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/guards"
	"github.com/iRavenIO/huginn/internal/rules"
)

// A draft is a guard or a rule as a form holds it before it is saved. It is read and checked as a write would,
// and nothing is written.

// noTitle stands for the title a draft does not have yet.
const noTitle = "-"

// readDraft reads one strictly. The version belongs to a write.
func readDraft(raw json.RawMessage, into any, field string) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if len(raw) == 0 || raw[0] != '{' || d.Decode(into) != nil {
		return httpx.Invalid(field)
	}
	if _, err := d.Token(); err != io.EOF {
		return httpx.Invalid(field)
	}
	return nil
}

// DraftGuard is the guard as it would be saved: a new one with an empty id, else the saved one of that id with
// the changes of raw.
func (s *Service) DraftGuard(rows domain.Rows, id string, raw json.RawMessage) (domain.Guard, guards.Guard, error) {
	x := domain.Guard{StreamMode: guards.Hold, OnError: guards.Refuse, Names: []string{}, Enabled: true, Title: noTitle}
	if id != "" {
		var ok bool
		if x, ok = find(rows.Guards, id, guardID); !ok {
			return x, guards.Guard{}, errs.New("not_found")
		}
	}
	var b guardBody
	if err := readDraft(raw, &b, "guard"); err != nil {
		return x, guards.Guard{}, err
	}
	if b.Version != nil {
		return x, guards.Guard{}, httpx.Invalid("version")
	}
	x, err := mergeGuard(x, b)
	if err != nil {
		return x, guards.Guard{}, err
	}
	for _, name := range x.Names {
		if !slices.ContainsFunc(rows.Names, func(n domain.Name) bool { return n.ID == name }) {
			return x, guards.Guard{}, httpx.Invalid("names")
		}
	}
	read, err := guards.Parse(x)
	if err != nil {
		// A newer version wrote it.
		return x, read, httpx.Invalid("kind")
	}
	return x, read, nil
}

// DraftRules are the rules that are on now, and the same with the draft in its place: a new one, or the saved
// one of that id with the changes of raw. Without a position a new rule stands last, as a write puts it. moved
// are the draft and the saved rule it stands for, as far as they are on: a call that neither matches has the
// same result in both lists.
func (s *Service) DraftRules(rows domain.Rows, id string, raw json.RawMessage, position *int64) (now, then, moved []rules.Rule, err error) {
	present := ordered(rows.Rules)
	x := domain.Rule{Enabled: true, Title: noTitle, Position: step}
	if len(present) > 0 {
		x.Position = present[len(present)-1].Position + step
	}
	var was []domain.Rule
	if id != "" {
		saved, ok := find(rows.Rules, id, ruleID)
		if !ok {
			return nil, nil, nil, errs.New("not_found")
		}
		x, was = saved, []domain.Rule{saved}
	}
	var b ruleBody
	if err := readDraft(raw, &b, "rule"); err != nil {
		return nil, nil, nil, err
	}
	if b.Version != nil {
		return nil, nil, nil, httpx.Invalid("version")
	}
	if position != nil {
		if *position < 0 || *position > maxAnyInput {
			return nil, nil, nil, httpx.Invalid("position")
		}
		x.Position = *position
	}
	if x, err = mergeRule(x, b); err != nil {
		return nil, nil, nil, err
	}
	if err := noListOnBoolean(x.When); err != nil && b.When != nil {
		return nil, nil, nil, err
	}
	if err := s.checkRule(rows, x); err != nil {
		return nil, nil, nil, err
	}
	// At its position the draft goes before the rule that has it now.
	list := append([]domain.Rule{x}, slices.DeleteFunc(slices.Clone(present), func(o domain.Rule) bool { return o.ID == id })...)
	slices.SortStableFunc(list, func(a, b domain.Rule) int { return cmp.Compare(a.Position, b.Position) })
	return compiled(present), compiled(list), compiled(append(was, x)), nil
}

// compiled reads those that are on. One that this program cannot read matches nothing, as in the gateway.
func compiled(list []domain.Rule) []rules.Rule {
	out, _ := rules.Compile(slices.DeleteFunc(slices.Clone(list), func(r domain.Rule) bool { return !r.Enabled }))
	return out
}
