//go:build integration

package app

import (
	"encoding/json"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/domain"
)

// named makes a model and a name of it, without a route.
func (p *panel) named(name string, more string) map[string]any {
	p.t.Helper()
	mdl := p.ok(201, "POST", "models", `{"slug":"m-`+name+`","doors":["openai_chat"],"context_tokens":100,"output_tokens":100}`)
	return p.ok(201, "POST", "names", `{"name":"`+name+`","models":[{"model":"`+id(mdl)+`"}]`+more+`}`)
}

func (p *panel) positions() (out []string) {
	p.t.Helper()
	for _, r := range p.ok(200, "GET", "rules", "")["rules"].([]any) {
		rule := r.(map[string]any)
		out = append(out, rule["title"].(string)+" "+strconv.Itoa(int(rule["position"].(float64))))
	}
	return out
}

func refusing(title string) string {
	return `{"title":"` + title + `","when":[],"then":{"refuse":"no"}}`
}

func TestRules_Routes(t *testing.T) {
	p := newPanel(t)
	nam := p.named("cheap", "")
	a := p.ok(201, "POST", "rules", `{"title":"a","when":[{"field":"input_tokens","op":"gt","value":10}],"then":{"use_name":"cheap","use_policy":"cheapest"}}`)
	b := p.ok(201, "POST", "rules", refusing("b"))
	c := p.ok(201, "POST", "rules", refusing("c"))
	assert.Equal(t, []string{"a 10", "b 20", "c 30"}, p.positions())
	assert.Equal(t, a["then"], p.ok(200, "GET", "rules/"+id(a), "")["then"])

	doc, err := domain.Decode([]byte(p.published()))
	require.NoError(t, err)
	require.Len(t, doc.Rules, 3)
	assert.Equal(t, id(a), doc.Rules[0].ID)

	// Versions.
	changed := p.ok(200, "PATCH", "rules/"+id(b), `{"version":1,"title":"b2","enabled":false}`)
	assert.Equal(t, 2.0, changed["version"])
	assert.Equal(t, 20.0, changed["position"])
	p.refused("version_conflict", "PATCH", "rules/"+id(b), `{"version":1,"title":"late"}`)
	p.refused("invalid_request", "PATCH", "rules/"+id(b), `{"title":"none"}`)
	p.refused("invalid_request", "PATCH", "rules/"+id(b), `{"version":2,"position":5}`)

	// Order: every rule once.
	p.refused("invalid_request", "POST", "rules/order", `{"ids":["`+id(a)+`"]}`)
	p.refused("invalid_request", "POST", "rules/order", `{"ids":["`+id(a)+`","`+id(a)+`","`+id(c)+`"]}`)
	p.ok(200, "POST", "rules/order", `{"ids":["`+id(c)+`","`+id(a)+`","`+id(b)+`"]}`)
	assert.Equal(t, []string{"c 10", "a 20", "b2 30"}, p.positions())
	p.ok(204, "DELETE", "rules/"+id(c), "")
	assert.Equal(t, []string{"a 10", "b2 20"}, p.positions())
	p.ok(201, "POST", "rules", refusing("d"))
	assert.Equal(t, []string{"a 10", "b2 20", "d 30"}, p.positions())
	p.ok(204, "DELETE", "rules/"+id(a), "")
	assert.Equal(t, []string{"b2 10", "d 20"}, p.positions())

	// What is refused.
	for field, body := range map[string][]string{
		"title": {`{"when":[],"then":{"refuse":"no"}}`, refusing("")},
		"when": {`{"title":"x","then":{"refuse":"no"}}`, `{"title":"x","when":[{"field":"name","op":"gt","value":1}],"then":{"refuse":"no"}}`,
			`{"title":"x","when":[{"field":"input_tokens","op":"eq","value":"1"}],"then":{"refuse":"no"}}`},
		"then":          {`{"title":"x","when":[]}`, `{"title":"x","when":[],"then":{"use_policy":"random"}}`},
		"then.use_name": {`{"title":"x","when":[],"then":{"use_name":"gone"}}`},
	} {
		for _, one := range body {
			e := p.refused("invalid_request", "POST", "rules", one)
			assert.Equal(t, field, e["details"].(map[string]any)["field"], one)
		}
	}
	p.named("off", `,"enabled":false`)
	p.refused("invalid_request", "POST", "rules", `{"title":"x","when":[],"then":{"use_name":"off"}}`)

	// A name that a rule uses stays, and a rule whose name went off can still be switched off.
	use := p.ok(201, "POST", "rules", `{"title":"use","when":[],"then":{"use_name":"cheap"}}`)
	e := p.refused("in_use", "DELETE", "names/"+id(nam), "")
	assert.Contains(t, toJSON(t, e), id(use))
	p.ok(200, "PATCH", "names/"+id(nam), `{"version":1,"enabled":false}`)
	p.refused("invalid_request", "PATCH", "rules/"+id(use), `{"version":1,"title":"still on"}`)
	p.ok(200, "PATCH", "rules/"+id(use), `{"version":1,"enabled":false}`)

	// try runs on the rules that are on, in their order.
	p.ok(201, "POST", "rules", `{"title":"role","when":[{"field":"user.role","op":"eq","value":"admin"},{"field":"tag.team","op":"eq","value":"red"}],"then":{"refuse":"no"}}`)
	before := p.version()
	status, out := p.send(p.as("reader"), "POST", admin+"rules/try",
		`{"name":"x","door":"openai_chat","caller":"user","user":{"role":"admin","groups":[]},"tags":{"team":"blue"}}`)
	require.Equal(t, 200, status, out)
	assert.Equal(t, before, p.version())
	checked := out["checked"].([]any)
	require.Len(t, checked, 1, toJSON(t, out))
	assert.Equal(t, out["matched"], checked[0].(map[string]any)["rule"], "d refuses all")
	for _, body := range []string{`{"name":"x","door":"ftp","caller":"user"}`, `{"name":"x","door":"openai_chat","caller":"root"}`,
		`{"name":"x","door":"openai_chat","caller":"user","tags":{"A":"1"}}`} {
		p.refused("invalid_request", "POST", "rules/try", body)
	}

	// A reader reads and tries, and writes nothing.
	for _, x := range [][2]string{{"POST", "rules"}, {"PATCH", "rules/" + id(b)}, {"DELETE", "rules/" + id(b)}, {"POST", "rules/order"}} {
		status, _ := p.send(p.as("reader"), x[0], admin+x[1], refusing("no"))
		assert.Equal(t, 403, status, x)
	}
	status, _ = p.send(p.as("developer"), "POST", admin+"rules", refusing("developer"))
	assert.Equal(t, 201, status)
}

func TestTry_ShowsFailedCondition(t *testing.T) {
	p := newPanel(t)
	first := p.ok(201, "POST", "rules", `{"title":"a","when":[{"field":"name","op":"eq","value":"x"},{"field":"tag.n","op":"gt","value":5}],"then":{"refuse":"a"}}`)
	second := p.ok(201, "POST", "rules", `{"title":"b","when":[{"field":"name","op":"eq","value":"x"}],"then":{"use_policy":"fastest"}}`)
	p.ok(201, "POST", "rules", refusing("after"))
	out := p.try(`{"name":"x","door":"openai_chat","caller":"key","tags":{"n":"3"}}`)
	assert.Equal(t, id(second), out["matched"])
	assert.Equal(t, map[string]any{"use_policy": "fastest"}, out["then"])
	assert.Equal(t, []any{map[string]any{"rule": id(first), "matched": false, "failed_condition": 1.0},
		map[string]any{"rule": id(second), "matched": true}}, out["checked"])
	out = p.try(`{"name":"y","door":"openai_chat","caller":"key"}`)
	assert.NotNil(t, out["matched"], "the last refuses all")
}

func (p *panel) try(body string) map[string]any {
	p.t.Helper()
	status, out := p.send(p.owner, "POST", admin+"rules/try", body)
	require.Equal(p.t, 200, status, out)
	return out
}

func toJSON(t *testing.T, v any) string {
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return string(b)
}

// Two writers at once: both writes land, at different positions, and of two changes of one version one wins.
func TestRules_TwoWritersAtOnce(t *testing.T) {
	p := newPanel(t)
	together := func(n int, send func(i int) int) (statuses []int) {
		statuses = make([]int, n)
		var wg sync.WaitGroup
		for i := range n {
			wg.Go(func() { statuses[i] = send(i) })
		}
		wg.Wait()
		return statuses
	}
	for _, s := range together(6, func(i int) int {
		status, _ := p.send(p.owner, "POST", admin+"rules", refusing("r"+strconv.Itoa(i)))
		return status
	}) {
		assert.Equal(t, 201, s)
	}
	rows, err := p.service.Store.Load(t.Context())
	require.NoError(t, err)
	var positions []int64
	for _, r := range rows.Rules {
		positions = append(positions, r.Position)
	}
	assert.ElementsMatch(t, []int64{10, 20, 30, 40, 50, 60}, positions)
	one := rows.Rules[0]
	assert.ElementsMatch(t, []int{200, 409}, together(2, func(i int) int {
		status, _ := p.send(p.owner, "PATCH", admin+"rules/"+one.ID, `{"version":1,"title":"by `+strconv.Itoa(i)+`"}`)
		return status
	}))
}

func TestRules_AtMost200(t *testing.T) {
	p := newPanel(t)
	p.sql(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 199)
		INSERT INTO huginn_rule (id, position, title, "when", "then", tenant_id, created_at, updated_at, updated_by)
		SELECT 'rul_' || printf('%026d', i), i * 10, 't', '[]', '{"refuse":"no"}', 't', 0, 0, 't' FROM n`)
	p.ok(201, "POST", "rules", refusing("the last"))
	e := p.refused("catalogue_invalid", "POST", "rules", refusing("one more"))
	assert.Equal(t, "rules_max", e["details"].(map[string]any)["rule"])
}

// The try of a model's slug answers as the gateway does: for the slug and for each name that holds the model.
func TestTry_Slug(t *testing.T) {
	p := newPanel(t)
	p.named("held", "")
	rule := p.ok(201, "POST", "rules", `{"title":"a","when":[{"field":"name","op":"eq","value":"held"}],"then":{"refuse":"a"}}`)
	assert.Equal(t, id(rule), p.try(`{"name":"m-held","door":"openai_chat","caller":"key"}`)["matched"])
	assert.Nil(t, p.try(`{"name":"m-other","door":"openai_chat","caller":"key"}`)["matched"])
}
