package app

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A test that skips looks like one that passed. What is in its way is a failure that says what it is.
func TestTests_NoneSkips(t *testing.T) {
	seen := 0
	err := filepath.WalkDir("../..", func(path string, d fs.DirEntry, err error) error {
		if err != nil || !strings.HasSuffix(path, "_test.go") {
			return err
		}
		seen++
		files := token.NewFileSet()
		file, err := parser.ParseFile(files, path, nil, 0)
		if err != nil {
			return err
		}
		ast.Inspect(file, func(n ast.Node) bool {
			if s, ok := n.(*ast.SelectorExpr); ok {
				assert.NotContains(t, []string{"Skip", "Skipf", "SkipNow"}, s.Sel.Name, files.Position(s.Pos()).String())
			}
			return true
		})
		return nil
	})
	require.NoError(t, err)
	require.Greater(t, seen, 50)
}
