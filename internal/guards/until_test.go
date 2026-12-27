package guards

import (
	"context"
	"encoding/json"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"math/rand/v2"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/detect"

	"github.com/iRavenIO/huginn/internal/domain"
)

// detectNames reads the list of detectors in the source of the detect this program is built with. The list is not
// exported, and one written here would not notice a new detector.
func detectNames(t *testing.T) (names []string) {
	t.Helper()
	at, err := build.Import("github.com/iRavenIO/odin/pkg/detect", ".", 0)
	require.NoError(t, err)
	consts := map[string]string{}
	var list []ast.Expr
	for _, name := range at.GoFiles {
		file, err := parser.ParseFile(token.NewFileSet(), filepath.Join(at.Dir, name), nil, 0)
		require.NoError(t, err)
		for _, d := range file.Decls {
			g, ok := d.(*ast.GenDecl)
			if !ok {
				continue
			}
			for _, spec := range g.Specs {
				v, ok := spec.(*ast.ValueSpec)
				if !ok || len(v.Names) != 1 || len(v.Values) != 1 {
					continue
				}
				if text, ok := v.Values[0].(*ast.BasicLit); ok && text.Kind == token.STRING {
					consts[v.Names[0].Name], err = strconv.Unquote(text.Value)
					require.NoError(t, err)
				}
				if all, ok := v.Values[0].(*ast.CompositeLit); ok && v.Names[0].Name == "names" {
					list = all.Elts
				}
			}
		}
	}
	require.NotEmpty(t, list, "detect no longer has the list where this test reads it")
	for _, e := range list {
		id, ok := e.(*ast.Ident)
		require.True(t, ok)
		require.Contains(t, consts, id.Name)
		names = append(names, consts[id.Name])
	}
	return names
}

func TestSearch_KnowsEveryDetector(t *testing.T) {
	names := detectNames(t)
	require.ElementsMatch(t, names, marked)
	for _, name := range names {
		require.True(t, HasPlaceholder("a["+name+"]b"), name)
	}
}

// The patterns are run by a copy of what detect does, so that they can be stopped. The two must find the same.
func TestSearch_SameAsDetect(t *testing.T) {
	sets := [][]string{{`x+y|x`}, {`^a`, `b$`}, {`(?m)^a|b$`}, {`\bab\b`, `a*`}, {`\Qa.b`}, {`\[em`, `il\]`, `a`}, {`(a)(b)?`}, {`email`},
		{`é+`, `(?i)AB`}, {`(?s).+`}, {`words`, `\[`}, {`x`, `[^x]+x`}}
	pieces := []string{"a", "b", "ab", "x", "xx", "y", " ", "\n", "é", "a.b", "[email]", "[words]", "[em", "il]", "\xff", "["}
	for _, name := range detectNames(t) {
		// Each mark whole, and in two parts that a find may join.
		pieces = append(pieces, "["+name+"]", "["+name, "a"+name+"]")
		sets = append(sets, []string{name, `a\[` + name[:2]}, []string{name[1:] + `\]a?`})
	}
	r := rand.New(rand.NewPCG(1, 2))
	texts := []string{"", strings.Repeat("x", 5000), strings.Repeat("xab ", 500) + "[email]" + strings.Repeat("x", 3000)}
	for range 800 {
		var b strings.Builder
		for range r.IntN(30) {
			b.WriteString(pieces[r.IntN(len(pieces))])
		}
		texts = append(texts, b.String())
	}
	spent := 0
	for _, patterns := range sets {
		config, err := json.Marshal(map[string]any{"detectors": []any{map[string]any{"detector": "regex", "patterns": patterns}}})
		require.NoError(t, err)
		g, err := Parse(domain.Guard{ID: "g", Kind: Pattern, Stage: Input, Action: Mask, Config: config})
		require.NoError(t, err)
		for _, text := range texts {
			want, over := detect.Search(text, g.Detectors[0])
			got, overToo := g.Until(t.Context()).search(text, g.Detectors[0])
			require.Equal(t, want, got, "%q %q", patterns, text)
			require.Equal(t, over, overToo)
			if over {
				spent++
			}
		}
	}
	require.Positive(t, spent, "the budget is part of the comparison")
}

func TestUntil_DoneLooksAtNothing(t *testing.T) {
	g, err := Parse(domain.Guard{ID: "g", Kind: Pattern, Stage: Input, Action: Refuse, Config: json.RawMessage(`{"detectors":[{"detector":"regex","patterns":["x"]},{"detector":"email"}]}`)})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.Empty(t, Set{g.Until(ctx)}.Look("x a@example.com").Fired)
	require.NotEmpty(t, Set{g}.Look("x a@example.com").Fired, "a guard without an end is not touched")
}
