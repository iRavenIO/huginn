package app

import (
	"strings"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/install"
	"github.com/stretchr/testify/require"
)

// The file and the routes that the services register describe the same thing.
func TestOpenAPI_AgreesWithRoutes(t *testing.T) {
	doc, err := openapi3.NewLoader().LoadFromFile("../../openapi.yaml")
	require.NoError(t, err)
	require.NoError(t, doc.Validate(t.Context()))
	var described, served []string
	for path, item := range doc.Paths.Map() {
		for method := range item.Operations() {
			described = append(described, strings.ToUpper(method)+" "+path)
		}
	}
	for _, service := range Services {
		p := &program{service: service, boot: boot{baseURL: "https://huginn.test"}}
		p.install = install.NewReader(nil, clock.System{})
		for _, r := range p.router().Routes() {
			served = append(served, strings.ReplaceAll(r.Pattern, "...}", "}"))
		}
	}
	require.ElementsMatch(t, served, described)
}

// Every route that writes reads a body, and the description has it.
func TestOpenAPI_BodiesWhereRead(t *testing.T) {
	doc, err := openapi3.NewLoader().LoadFromFile("../../openapi.yaml")
	require.NoError(t, err)
	for path, item := range doc.Paths.Map() {
		for method, op := range item.Operations() {
			reads := method == "POST" || method == "PATCH" || method == "PUT"
			require.Equal(t, reads, op.RequestBody != nil, "%s %s", method, path)
			if method != "DELETE" {
				require.NotNil(t, op.Responses, "%s %s", method, path)
				found := false
				for status, answer := range op.Responses.Map() {
					if status == "200" || status == "201" || status == "202" {
						found = answer.Value.Content.Get("application/json").Schema != nil
					}
				}
				require.True(t, found, "%s %s has no answer with a schema", method, path)
			}
		}
	}
}

// The header Idempotency-Key stands on exactly the routes that honour it.
func TestOpenAPI_IdempotencyKeyWhereHonoured(t *testing.T) {
	doc, err := openapi3.NewLoader().LoadFromFile("../../openapi.yaml")
	require.NoError(t, err)
	var described, honoured []string
	for path, item := range doc.Paths.Map() {
		for method, op := range item.Operations() {
			for _, p := range append(item.Parameters, op.Parameters...) {
				if p.Value.In == openapi3.ParameterInHeader && p.Value.Name == "Idempotency-Key" {
					described = append(described, strings.ToUpper(method)+" "+path)
				}
			}
		}
	}
	for _, service := range Services {
		p := &program{service: service, boot: boot{baseURL: "https://huginn.test"}}
		p.install = install.NewReader(nil, clock.System{})
		for _, r := range p.router().Routes() {
			if r.Idempotent {
				honoured = append(honoured, strings.ReplaceAll(r.Pattern, "...}", "}"))
			}
		}
	}
	require.NotEmpty(t, honoured)
	// The row of a job keeps the key of its start, not the cache.
	honoured = append(honoured, "POST /huginn/v1/jobs")
	require.ElementsMatch(t, honoured, described)
}
