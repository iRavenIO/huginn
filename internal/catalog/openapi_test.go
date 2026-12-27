package catalog

import (
	"testing"

	"github.com/iRavenIO/huginn/internal/apitest"
)

// The request bodies of openapi.yaml name the fields that the handlers read, no more and no less.
func TestOpenAPI_BodiesAreTheTypes(t *testing.T) {
	const base = "/huginn/v1/admin/"
	for _, x := range []struct {
		path        string
		body        any
		post, patch []string // the fields of the type that the method does not take
	}{
		{"providers", providerBody{}, []string{"version"}, []string{"driver"}},
		{"models", modelBody{}, []string{"version"}, nil},
		{"routes", routeBody{}, []string{"version"}, nil},
		{"names", nameBody{}, []string{"version"}, nil},
		{"rules", ruleBody{}, []string{"version"}, nil},
	} {
		apitest.Fields(t, "POST", base+x.path, x.body, x.post...)
		apitest.Fields(t, "PATCH", base+x.path+"/x", x.body, x.patch...)
	}
	apitest.Fields(t, "POST", base+"prices", priceBody{})
	apitest.Fields(t, "POST", base+"rules/order", orderBody{})
	apitest.Fields(t, "POST", base+"rules/try", tryBody{})
}
