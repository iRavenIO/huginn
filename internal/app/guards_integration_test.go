//go:build integration

package app

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/domain"
)

func (p *panel) guardPositions() (out []string) {
	p.t.Helper()
	for _, r := range p.ok(200, "GET", "guards", "")["guards"].([]any) {
		g := r.(map[string]any)
		out = append(out, g["title"].(string)+" "+strconv.Itoa(int(g["position"].(float64))))
	}
	return out
}

func patternGuard(title string) string {
	return `{"title":"` + title + `","kind":"pattern","stage":"input","action":"mask","config":{"detectors":[{"detector":"email"}]}}`
}

func TestGuards_Routes(t *testing.T) {
	p := newPanel(t)
	nam := p.named("cheap", "")
	a := p.ok(201, "POST", "guards", patternGuard("a"))
	b := p.ok(201, "POST", "guards", patternGuard("b"))
	c := p.ok(201, "POST", "guards", `{"title":"c","kind":"model","stage":"output","action":"refuse","names":[],
		"config":{"name":"cheap","instruction":"judge it","send":"answer"}}`)
	assert.Equal(t, []string{"a 10", "b 20", "c 30"}, p.guardPositions())
	assert.Equal(t, "hold", a["stream_mode"])
	assert.Equal(t, "refuse", a["on_error"])
	assert.Equal(t, a["config"], p.ok(200, "GET", "guards/"+id(a), "")["config"])

	doc, err := domain.Decode([]byte(p.published()))
	require.NoError(t, err)
	require.Len(t, doc.Guards, 3)
	assert.Equal(t, id(a), doc.Guards[0].ID)

	changed := p.ok(200, "PATCH", "guards/"+id(b), `{"version":1,"title":"b2","enabled":false,"stream_mode":"chunk","names":["`+id(nam)+`"]}`)
	assert.Equal(t, 2.0, changed["version"])
	assert.Equal(t, 20.0, changed["position"])
	p.refused("version_conflict", "PATCH", "guards/"+id(b), `{"version":1,"title":"late"}`)
	p.refused("invalid_request", "PATCH", "guards/"+id(b), `{"title":"none"}`)
	p.refused("in_use", "DELETE", "names/"+id(nam), "")

	p.refused("invalid_request", "POST", "guards/order", `{"ids":["`+id(a)+`"]}`)
	p.ok(200, "POST", "guards/order", `{"ids":["`+id(c)+`","`+id(a)+`","`+id(b)+`"]}`)
	assert.Equal(t, []string{"c 10", "a 20", "b2 30"}, p.guardPositions())

	// The try shows finds and the masked text, and writes nothing.
	before := p.published()
	status, tried := p.send(p.owner, "POST", admin+"guards/"+id(a)+"/try", `{"text":"to ann@example.com"}`)
	require.Equal(t, 200, status, tried)
	assert.Equal(t, true, tried["fired"])
	assert.Equal(t, "to [email]", tried["masked"])
	assert.Equal(t, []any{map[string]any{"detector": "email", "count": 1.0}}, tried["finds"])
	assert.Equal(t, before, p.published())
	// A model guard is asked for real: this name has nothing that can serve.
	p.refused("model_unavailable", "POST", "guards/"+id(c)+"/try", `{"text":"x"}`)

	// What is refused when written.
	for field, config := range map[string]string{
		"config.detectors":          `{"detectors":[]}`,
		"config.detectors.detector": `{"detectors":[{"detector":"email"},{"detector":"email"}]}`,
	} {
		e := p.refused("invalid_request", "PATCH", "guards/"+id(a), `{"version":1,"config":`+config+`}`)
		assert.Equal(t, field, e["details"].(map[string]any)["field"])
	}
	p.refused("invalid_request", "PATCH", "guards/"+id(a), `{"version":1,"config":{"detectors":[{"detector":"regex","patterns":["("]}]}}`)
	p.refused("catalogue_invalid", "PATCH", "guards/"+id(a), `{"version":1,"names":["nam_01haaaaaaaaaaaaaaaaaaaaaaa"]}`)

	p.ok(204, "DELETE", "guards/"+id(c), "")
	assert.Equal(t, []string{"a 10", "b2 20"}, p.guardPositions())

	for range 48 {
		p.ok(201, "POST", "guards", patternGuard("more"))
	}
	e := p.refused("catalogue_invalid", "POST", "guards", patternGuard("one too many"))
	assert.Equal(t, "guards_max", e["details"].(map[string]any)["rule"])
}

// The name of a model guard must be there, be on and serve openai_chat, and stays so while a guard uses it.
func TestGuards_NameOfAModelGuard(t *testing.T) {
	p := newPanel(t)
	nam := p.named("cheap", "")
	guard := func(name string) string {
		return `{"title":"c","kind":"model","stage":"input","action":"refuse","config":{"name":"` + name +
			`","instruction":"judge it","send":"all_messages"}}`
	}
	e := p.refused("catalogue_invalid", "POST", "guards", guard("nobody"))
	assert.Equal(t, "guard_refs", e["details"].(map[string]any)["rule"])
	off := p.named("off", "")
	p.ok(200, "PATCH", "names/"+id(off), `{"version":1,"enabled":false}`)
	p.refused("catalogue_invalid", "POST", "guards", guard("off"))

	p.ok(201, "POST", "guards", guard("cheap"))
	p.refused("in_use", "PATCH", "names/"+id(nam), `{"version":1,"enabled":false}`)
	p.refused("in_use", "PATCH", "names/"+id(nam), `{"version":1,"name":"dear"}`)
	p.ok(200, "PATCH", "names/"+id(nam), `{"version":1,"cache_ttl_seconds":30}`)
}
