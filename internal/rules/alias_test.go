package rules

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/iRavenIO/huginn/internal/domain"
)

func refusing(id, when string) domain.Rule {
	return domain.Rule{ID: id, When: json.RawMessage(when), Then: json.RawMessage(`{"refuse":"no"}`)}
}

// A call by slug is judged for the slug and for each name that holds the model: the rules keep their order,
// and one rule is judged with one name.
func TestEvaluate_Aliases(t *testing.T) {
	facts := func(name string) map[string]any { return Facts(Input{Name: name, Door: "openai_chat"}) }
	asked, also := facts("the-model"), []map[string]any{facts("house"), facts("fine")}
	for _, c := range []struct {
		rules []domain.Rule
		want  string
	}{
		{[]domain.Rule{refusing("eq", `[{"field":"name","op":"eq","value":"house"}]`)}, "eq"},
		{[]domain.Rule{refusing("in", `[{"field":"name","op":"in","value":["fine"]}]`)}, "in"},
		{[]domain.Rule{refusing("ne", `[{"field":"name","op":"ne","value":"the-model"}]`)}, "ne"},
		{[]domain.Rule{refusing("not_in", `[{"field":"name","op":"not_in","value":["the-model","house"]}]`)}, "not_in"},
		{[]domain.Rule{refusing("none", `[{"field":"name","op":"not_in","value":["the-model","house","fine"]}]`)}, ""},
		{[]domain.Rule{refusing("two", `[{"field":"name","op":"eq","value":"house"},{"field":"name","op":"eq","value":"fine"}]`)}, ""},
		{[]domain.Rule{refusing("first", `[{"field":"name","op":"eq","value":"fine"}]`), refusing("second", `[]`)}, "first"},
	} {
		list, unread := Compile(c.rules)
		assert.Empty(t, unread)
		got, _ := Evaluate(list, asked, also...)
		id := ""
		if got != nil {
			id = got.ID
		}
		assert.Equal(t, c.want, id, string(c.rules[0].When))
	}
}

func TestHolding(t *testing.T) {
	cat := domain.Catalogue{
		Models: []domain.DocModel{{ID: "mdl_a", Slug: "the-model"}, {ID: "mdl_b", Slug: "house"}},
		Names: []domain.DocName{
			{Name: "house", Enabled: true, Models: []domain.NameModel{{Model: "mdl_a"}}},
			{Name: "off", Models: []domain.NameModel{{Model: "mdl_a"}}},
			{Name: "both", Enabled: true, Models: []domain.NameModel{{Model: "mdl_b"}, {Model: "mdl_a"}}},
		},
	}
	assert.Equal(t, []string{"house", "both"}, Holding(cat, "the-model", true))
	assert.Empty(t, Holding(cat, "the-model", false))
	assert.Empty(t, Holding(cat, "house", true), "a name is no slug")
	assert.Empty(t, Holding(cat, "nothing", true))
}

func TestNeedsRecord(t *testing.T) {
	for when, want := range map[string]bool{
		`[]`: false, `[{"field":"user.groups","op":"exists","value":true}]`: false,
		`[{"field":"user.role","op":"eq","value":"admin"}]`:        true,
		`[{"field":"user.attr.plan","op":"exists","value":false}]`: true,
	} {
		list, _ := Compile([]domain.Rule{refusing("r", when)})
		assert.Equal(t, want, NeedsRecord(list), when)
		assert.Equal(t, strings.Contains(when, "user.attr."), NeedsAttrs(list), when)
	}
}
