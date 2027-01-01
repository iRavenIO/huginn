package meter

import (
	"testing"

	"github.com/iRavenIO/huginn/internal/apitest"
)

// The request bodies of openapi.yaml name the fields that the handlers read, no more and no less.
func TestOpenAPI_BodiesAreTheTypes(t *testing.T) {
	apitest.Fields(t, "POST", "/huginn/v1/ceilings", ceilingBody{}, "version")
	apitest.Fields(t, "PATCH", "/huginn/v1/ceilings/x", ceilingBody{}, "subject_kind", "subject_id", "window")
	apitest.Fields(t, "POST", "/huginn/v1/limits", limitBody{}, "version")
	apitest.Fields(t, "PATCH", "/huginn/v1/limits/x", limitBody{}, "subject_kind", "subject_id")
	apitest.Fields(t, "PUT", "/huginn/v1/runs/x/frame", frameBody{})
}
