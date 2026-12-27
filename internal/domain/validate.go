package domain

import (
	"encoding/json"
	"slices"
	"strings"
)

// Policies are the five ways of choosing.
var Policies = []string{"priority", "split", "cheapest", "fastest", "stable"}

var ruleFields = []string{"name", "door", "stream", "has_tools", "has_images", "input_tokens", "caller", "user.role",
	"user.groups", "key.id"}

var ruleOps = []string{"eq", "ne", "in", "not_in", "gt", "lt", "exists"}

// Violation is one broken rule of the catalogue, with the ids it is about.
type Violation struct {
	Rule string
	IDs  []string
}

// Key tells two violations apart.
func (v Violation) Key() string { return v.Rule + " " + strings.Join(v.IDs, " ") }

// Known is what validation needs from outside the document.
type Known struct {
	// Doors returns the doors of a driver.
	Doors      func(driver string) []string
	ModelSlugs bool
}

// Validate returns every broken rule.
func (c Catalogue) Validate(k Known) []Violation {
	var out []Violation
	bad := func(rule string, ids ...string) { out = append(out, Violation{rule, ids}) }
	policy := func(p, id string) {
		if !slices.Contains(Policies, p) {
			bad("policy_known", id)
		}
	}
	providers := map[string]Provider{}
	for _, p := range c.Providers {
		providers[p.ID] = p
	}
	models, slugs := map[string]bool{}, map[string]bool{}
	for _, m := range c.Models {
		if m.ID != "" {
			models[m.ID], slugs[m.Slug] = true, true
			policy(m.Policy, m.ID)
		}
		for _, r := range m.Routes {
			p, ok := providers[r.Provider]
			if !ok || m.ID == "" {
				bad("route_refs", r.ID)
				continue
			}
			for _, door := range m.Doors {
				if !slices.Contains(k.Doors(p.Driver), door) {
					bad("door_supported", m.ID, r.ID)
					break
				}
			}
		}
	}
	names, ids := map[string]string{}, map[string]string{}
	for _, n := range c.Names {
		names[n.Name], ids[n.ID] = n.ID, n.Name
		policy(n.Policy, n.ID)
		if len(n.Models) == 0 {
			bad("name_refs", n.ID)
		}
		for _, m := range n.Models {
			if !models[m.Model] {
				bad("name_refs", n.ID, m.Model)
			}
		}
		if k.ModelSlugs && slugs[n.Name] {
			bad("name_shadow", n.ID)
		}
	}
	usable := func(name string) bool { _, ok := names[name]; return ok || k.ModelSlugs && slugs[name] }
	for _, r := range c.Rules {
		var when []struct {
			Field string `json:"field"`
			Op    string `json:"op"`
		}
		var then struct {
			UseName   *string `json:"use_name"`
			UsePolicy *string `json:"use_policy"`
			Refuse    *string `json:"refuse"`
		}
		if json.Unmarshal(r.When, &when) != nil || json.Unmarshal(r.Then, &then) != nil {
			bad("rule_refs", r.ID)
			continue
		}
		for _, w := range when {
			known := slices.Contains(ruleFields, w.Field) || strings.HasPrefix(w.Field, "user.attr.") ||
				strings.HasPrefix(w.Field, "tag.")
			if !known || !slices.Contains(ruleOps, w.Op) {
				bad("rule_refs", r.ID)
				break
			}
		}
		if then.UseName != nil && !usable(*then.UseName) {
			bad("rule_refs", r.ID)
		}
		if then.UsePolicy != nil {
			policy(*then.UsePolicy, r.ID)
		}
	}
	for _, g := range c.Guards {
		for _, id := range g.Names {
			if _, ok := ids[id]; !ok {
				bad("guard_refs", g.ID, id)
			}
		}
		if g.Action == "mask" && g.Kind != "pattern" {
			bad("guard_refs", g.ID)
		}
		if g.Kind == "model" {
			var config struct {
				Name string `json:"name"`
			}
			// An empty list of names means every name; the gateway never guards a guard's own call.
			if json.Unmarshal(g.Config, &config) != nil || !usable(config.Name) || slices.Contains(g.Names, names[config.Name]) && names[config.Name] != "" {
				bad("guard_refs", g.ID)
			}
		}
	}
	for _, x := range c.Ceilings {
		whole := x.SubjectKind == "installation" || x.SubjectKind == "user_default" || x.SubjectKind == "key_default"
		if whole != (x.SubjectID == "") {
			bad("ceiling_subject", x.ID)
		}
	}
	return out
}
