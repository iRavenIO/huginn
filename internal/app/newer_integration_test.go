//go:build integration

package app

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// What a newer version wrote can still be switched off, renamed and moved by this one.
func TestWrite_AGuardAndARuleItCannotRead(t *testing.T) {
	p := newPanel(t)
	meta := `, tenant_id, created_at, updated_at, updated_by`
	p.sql(`INSERT INTO huginn_guard (id, position, title, kind, stage, action, config, names, stream_mode, on_error` + meta + `) VALUES
		('grd_01haaaaaaaaaaaaaaaaaaaaaaa', 10, 't', 'pattern', 'input', 'refuse', '{"detectors":[{"detector":"face"}]}', '[]', 'hold', 'refuse', 't', 1, 1, 't')`)
	p.sql(`INSERT INTO huginn_rule (id, position, title, "when", "then"` + meta + `) VALUES
		('rul_01haaaaaaaaaaaaaaaaaaaaaaa', 10, 't', '[{"field":"moon","op":"eq","value":1}]', '{"refuse":"no"}', 't', 1, 1, 't')`)
	guard, rule := "guards/grd_01haaaaaaaaaaaaaaaaaaaaaaa", "rules/rul_01haaaaaaaaaaaaaaaaaaaaaaa"

	p.ok(200, "PATCH", guard, `{"version":1,"enabled":false,"title":"off","names":[]}`)
	p.ok(200, "PATCH", guard, `{"version":2,"enabled":true}`)
	p.ok(200, "PATCH", guard, `{"version":3,"config":{"detectors":[{"detector":"face"}]},"enabled":false}`)
	for _, change := range []string{`"config":{"detectors":[{"detector":"voice"}]}`, `"action":"flag"`, `"stage":"output"`, `"kind":"model"`,
		`"on_error":"maybe"`, `"stream_mode":"later"`} {
		p.refused("invalid_request", "PATCH", guard, `{"version":4,`+change+`}`)
	}
	other := p.ok(201, "POST", "guards", patternGuard("other"))
	p.ok(200, "POST", "guards/order", `{"ids":["`+id(other)+`","grd_01haaaaaaaaaaaaaaaaaaaaaaa"]}`)

	p.ok(200, "PATCH", rule, `{"version":1,"enabled":false,"title":"off"}`)
	p.refused("invalid_request", "PATCH", rule, `{"version":2,"when":[{"field":"sun","op":"eq","value":1}]}`)
}

// in and not_in ask nothing sensible of true or false; one written before stays as it is.
func TestWrite_NoListOnATrueOrFalseField(t *testing.T) {
	p := newPanel(t)
	for _, field := range []string{"stream", "has_tools", "has_images"} {
		for _, op := range []string{"in", "not_in"} {
			e := p.refused("invalid_request", "POST", "rules", `{"title":"x","when":[{"field":"name","op":"eq","value":"a"},{"field":"`+field+
				`","op":"`+op+`","value":[true]}],"then":{"refuse":"no"}}`)
			assert.Equal(t, "when.1", e["details"].(map[string]any)["field"])
		}
	}
	meta := `, tenant_id, created_at, updated_at, updated_by`
	p.sql(`INSERT INTO huginn_rule (id, position, title, "when", "then"` + meta + `) VALUES
		('rul_01haaaaaaaaaaaaaaaaaaaaaaa', 10, 't', '[{"field":"stream","op":"in","value":[true]}]', '{"refuse":"no"}', 't', 1, 1, 't')`)
	p.ok(200, "PATCH", "rules/rul_01haaaaaaaaaaaaaaaaaaaaaaa", `{"version":1,"title":"renamed"}`)
	p.refused("invalid_request", "PATCH", "rules/rul_01haaaaaaaaaaaaaaaaaaaaaaa", `{"version":2,"when":[{"field":"stream","op":"not_in","value":[true]}]}`)
}
