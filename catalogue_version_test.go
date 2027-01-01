package huginn

import (
	"regexp"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// catalogueWrite is one write of the catalogue. run does the write on a fresh set of tables and returns the
// catalogue's version before and after it.
type catalogueWrite struct {
	name string
	run  func(t *testing.T) (before, after int)
}

// catalogueWrites has one entry for each table of the catalogue. A new write is added to its table's list.
// The lists of the tables with no write yet are empty. Ceilings and limits are here because the published catalogue
// holds them.
var catalogueWrites = map[string][]catalogueWrite{
	"huginn_provider":   {},
	"huginn_model":      {},
	"huginn_route":      {},
	"huginn_price":      {},
	"huginn_name":       {},
	"huginn_name_model": {},
	"huginn_rule":       {},
	"huginn_guard":      {},
	"huginn_ceiling":    {},
	"huginn_limit":      {},
}

// Tables that are no part of the published catalogue.
var outsideCatalogue = []string{"huginn_catalogue_version", "huginn_job", "huginn_file", "huginn_run_frame"}

func TestEveryWriteBumpsCatalogueVersion(t *testing.T) {
	files, err := Migrations.ReadDir("migrations")
	require.NoError(t, err)
	made := regexp.MustCompile(`(?i)CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(huginn_\w+)`)
	var tables []string
	for _, f := range files {
		if f.IsDir() {
			continue
		}
		b, err := Migrations.ReadFile("migrations/" + f.Name())
		require.NoError(t, err)
		for _, m := range made.FindAllStringSubmatch(string(b), -1) {
			tables = append(tables, m[1])
		}
	}
	listed := slices.Clone(outsideCatalogue)
	for table, writes := range catalogueWrites {
		listed = append(listed, table)
		for _, w := range writes {
			t.Run(table+"/"+w.name, func(t *testing.T) {
				before, after := w.run(t)
				require.Equal(t, before+1, after)
			})
		}
	}
	require.ElementsMatch(t, tables, listed, "every table is in catalogueWrites or is outside the catalogue")
}
