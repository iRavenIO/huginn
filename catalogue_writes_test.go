package huginn

import (
	"testing"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/store"
	"github.com/stretchr/testify/require"
)

// Each write raises the version once, by its last statement, and every other statement is bound to the version
// that was read. The routes are tried against the tables in internal/app.
func init() {
	of := func(table string, row any) func(t *testing.T) (int, int) {
		return func(t *testing.T) (int, int) {
			const base = 7
			stmts, err := store.Statements("tnt_x", base, store.Meta{At: 1, By: "usr_x"}, []store.Change{{Table: table, ID: "x", Row: row}})
			require.NoError(t, err)
			after := base
			for i, s := range stmts {
				require.Equal(t, int64(base), s.Args[len(s.Args)-1], "a statement is not bound to the version")
				if i == len(stmts)-1 {
					require.Contains(t, s.SQL, "UPDATE huginn_catalogue_version SET version = version + 1")
					require.Contains(t, s.SQL, "AND version = ?")
					after++
				} else {
					require.NotContains(t, s.SQL, "version = version + 1")
					require.Contains(t, s.SQL, "(SELECT version FROM huginn_catalogue_version WHERE id = 1) = ?")
				}
			}
			return base, after
		}
	}
	for table, row := range map[string]any{store.Provider: domain.Provider{}, store.Model: domain.Model{}, store.Route: domain.Route{},
		store.Price: domain.Price{}, store.Name: domain.Name{Models: []domain.NameModel{{}}}} {
		catalogueWrites[table] = []catalogueWrite{{"write", of(table, row)}, {"delete", of(table, nil)}}
	}
	catalogueWrites["huginn_name_model"] = []catalogueWrite{{"with its name", of(store.Name, domain.Name{Models: []domain.NameModel{{}}})}}
}
