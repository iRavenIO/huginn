package domain

import (
	"encoding/json"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func sound() Rows {
	return Rows{Version: 3,
		Providers: []Provider{{ID: "p", Driver: "openai"}},
		Models:    []Model{{ID: "m", Slug: "small", Doors: []string{"openai_chat"}, Policy: "priority"}},
		Routes:    []Route{{ID: "r", ModelID: "m", ProviderID: "p", UpstreamModel: "u"}},
		Names:     []Name{{ID: "n", Name: "chat", Policy: "split", Models: []NameModel{{Model: "m"}}}},
	}
}

func broken(t *testing.T, edit func(*Rows)) []string {
	t.Helper()
	r := sound()
	edit(&r)
	var out []string
	known := Known{ModelSlugs: true, Doors: func(string) []string { return []string{"openai_chat"} }}
	for _, v := range Build(r, time.Now()).Validate(known) {
		out = append(out, v.Rule)
	}
	return out
}

func rule(then, field string) Rule {
	return Rule{ID: "l", Enabled: true, Then: json.RawMessage(then),
		When: json.RawMessage(`[{"field":"` + field + `","op":"eq","value":1}]`)}
}

func TestValidate_sound(t *testing.T) { require.Empty(t, broken(t, func(*Rows) {})) }

func TestValidate_route_refs(t *testing.T) {
	require.Contains(t, broken(t, func(r *Rows) { r.Routes[0].ProviderID = "gone" }), "route_refs")
	require.Contains(t, broken(t, func(r *Rows) { r.Routes[0].ModelID = "gone" }), "route_refs")
}

func TestValidate_door_supported(t *testing.T) {
	require.Contains(t, broken(t, func(r *Rows) { r.Models[0].Doors = []string{"embeddings"} }), "door_supported")
}

func TestValidate_name_refs(t *testing.T) {
	require.Contains(t, broken(t, func(r *Rows) { r.Names[0].Models = nil }), "name_refs")
	require.Contains(t, broken(t, func(r *Rows) { r.Names[0].Models[0].Model = "gone" }), "name_refs")
}

func TestValidate_name_shadow(t *testing.T) {
	require.Contains(t, broken(t, func(r *Rows) { r.Names[0].Name = "small" }), "name_shadow")
}

func TestValidate_rule_refs(t *testing.T) {
	require.Empty(t, broken(t, func(r *Rows) { r.Rules = []Rule{rule(`{"use_name":"chat"}`, "tag.a")} }))
	require.Contains(t, broken(t, func(r *Rows) { r.Rules = []Rule{rule(`{"use_name":"gone"}`, "name")} }), "rule_refs")
	require.Contains(t, broken(t, func(r *Rows) { r.Rules = []Rule{rule(`{"refuse":"no"}`, "body")} }), "rule_refs")
}

func TestValidate_guard_refs(t *testing.T) {
	guard := func(kind, action, config string, names ...string) func(*Rows) {
		return func(r *Rows) {
			r.Guards = []Guard{{ID: "g", Enabled: true, Kind: kind, Action: action, Config: json.RawMessage(config), Names: names}}
		}
	}
	require.Empty(t, broken(t, guard("model", "flag", `{"name":"chat"}`)))
	require.Contains(t, broken(t, guard("pattern", "mask", `{}`, "gone")), "guard_refs")
	require.Contains(t, broken(t, guard("model", "flag", `{"name":"gone"}`)), "guard_refs")
	require.Contains(t, broken(t, guard("model", "flag", `{"name":"chat"}`, "n")), "guard_refs")
	require.Contains(t, broken(t, guard("model", "mask", `{"name":"chat"}`)), "guard_refs")
}

func TestValidate_ceiling_subject(t *testing.T) {
	for _, c := range []Ceiling{{Enabled: true, SubjectKind: "installation", SubjectID: "x"}, {Enabled: true, SubjectKind: "user"}} {
		require.Contains(t, broken(t, func(r *Rows) { r.Ceilings = []Ceiling{c} }), "ceiling_subject")
	}
}

func TestValidate_policy_known(t *testing.T) {
	require.Contains(t, broken(t, func(r *Rows) { r.Models[0].Policy = "random" }), "policy_known")
	require.Contains(t, broken(t, func(r *Rows) { r.Names[0].Policy = "random" }), "policy_known")
	require.Contains(t, broken(t, func(r *Rows) { r.Rules = []Rule{rule(`{"use_policy":"random"}`, "name")} }), "policy_known")
}

func TestPrices_NewestNotInFuture(t *testing.T) {
	now := time.UnixMilli(1000)
	r := sound()
	price := func(credits, from, tier int64) Price {
		return Price{ProviderID: "p", UpstreamModel: "u", Unit: "input_token", Credits: credits, Per: 1, ValidFrom: from, TierFrom: tier}
	}
	r.Prices = []Price{price(2, 900, 0), price(1, 100, 0), price(3, 1001, 0), price(9, 100, 500)}
	require.Equal(t, []Tier{{0, 2, 1}, {500, 9, 1}}, Build(r, now).Models[0].Routes[0].Prices["input_token"])
	require.Equal(t, int64(3), Build(r, now.Add(time.Millisecond)).Models[0].Routes[0].Prices["input_token"][0].Credits)
}

func TestCost_LargestValuesDoNotOverflow(t *testing.T) {
	const most = math.MaxInt64
	require.Equal(t, int64(most), Cost(most, most, 1))
	require.Equal(t, int64(most), Cost(most, most, most))
	require.Equal(t, int64(most), Cost(most, 2, 1))
	require.Equal(t, int64(most), Cost(most, 1, 1))
	require.Equal(t, int64(1), Cost(1, 1, most))
	require.Equal(t, int64(2), Cost(3, 1, 2))
	require.Equal(t, int64(most), Cost(-1, 1, 1))
	require.Equal(t, int64(most), Cost(1, 1, 0))
}

func TestDocument_Over64KBIsCompressed(t *testing.T) {
	small, err := Build(sound(), time.Now()).Encode()
	require.NoError(t, err)
	require.Equal(t, byte('{'), small[0])
	r := sound()
	for i := range 2000 {
		r.Models = append(r.Models, Model{ID: fmt.Sprint("m", i), Slug: fmt.Sprint("model-", i)})
	}
	large, err := Build(r, time.Now()).Encode()
	require.NoError(t, err)
	require.Equal(t, byte(0x1f), large[0])
	back, err := Decode(large)
	require.NoError(t, err)
	require.Len(t, back.Models, 2001)
	_, err = Decode([]byte{0x1f, 1, 2})
	require.ErrorIs(t, err, ErrDocument)
}
