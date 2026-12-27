package huginn

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/cache"
)

// Several installations share one trace store and one cache. These checks fail on code that would leave its own part.

var (
	// Settings, permissions and subjects of the queue have such names too, with a word more before or after.
	fixedInCode = regexp.MustCompile(`(?:^|[^\w.])(?:odin|huginn|saga)\.(event|usage|span|trace|schema_migration)["'\x60 ,)]`)
	fixedInFile = regexp.MustCompile(`\b(odin|huginn|saga)\.`)
	comment     = regexp.MustCompile(`--.*`)
)

func TestShared_NoStatementNamesAFixedDatabase(t *testing.T) {
	require.Regexp(t, fixedInCode, `"SELECT 1 FROM huginn.usage FINAL"`)
	require.NotRegexp(t, fixedInCode, `"huginn.usage.read"`)
	require.NotRegexp(t, fixedInCode, `"odin.cmd.saga.trace"`)
	code(t, func(path string, b []byte) { require.Empty(t, fixedInCode.FindString(string(b)), path) })
	files, err := filepath.Glob("migrations/clickhouse/*.sql")
	require.NoError(t, err)
	require.NotEmpty(t, files)
	for _, f := range files {
		b, err := os.ReadFile(f)
		require.NoError(t, err)
		text := comment.ReplaceAllString(string(b), "")
		require.Empty(t, fixedInFile.FindString(text), f)
		require.Contains(t, text, "{huginn}.", f)
	}
}

// SCAN and KEYS are not among the rights, since they give the names of every installation's keys.
func TestShared_ScriptsCallOnlyWhatIsAllowed(t *testing.T) {
	called := regexp.MustCompile(`redis\.p?call\(([^,)]*)`)
	seen := 0
	look := func(path string, b []byte) {
		for _, m := range called.FindAllStringSubmatch(string(b), -1) {
			seen++
			require.Regexp(t, `^'[A-Z]+'$`, m[1], path)
			require.True(t, slices.Contains(cache.Rights, "+"+strings.ToLower(strings.Trim(m[1], "'"))), "%s calls %s", path, m[1])
		}
	}
	code(t, look)
	require.NoError(t, filepath.WalkDir("internal", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".lua") {
			return err
		}
		b, err := os.ReadFile(path)
		look(path, b)
		return err
	}))
	require.Greater(t, seen, 50)
}
