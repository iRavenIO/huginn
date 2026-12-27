package huginn

import (
	"testing"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/odin/pkg/version/formstest"
)

func TestFormsFile_MatchesCode(t *testing.T) {
	formstest.Check(t, ".", map[string]formstest.Form{
		"cache.huginn.catalogue": {Number: domain.CatalogueForm},
	})
}
