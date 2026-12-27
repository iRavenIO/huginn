package huginn

import (
	"debug/elf"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The image has no system in it: no shell, no user but a number, and only what is copied by name.
func TestImage_NothingButTheProgram(t *testing.T) {
	b, err := os.ReadFile("Dockerfile")
	require.NoError(t, err)
	var stages [][]string
	for line := range strings.Lines(string(b)) {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "FROM ") {
			stages = append(stages, nil)
		}
		if line != "" && line[0] != '#' {
			stages[len(stages)-1] = append(stages[len(stages)-1], line)
		}
	}
	require.Len(t, stages, 2)
	// The builder is a fixed one: a tag can be moved, its digest cannot.
	require.Regexp(t, `^FROM --platform=\$BUILDPLATFORM \S+@sha256:[0-9a-f]{64} AS program$`, stages[0][0])
	require.Equal(t, []string{
		`FROM scratch`,
		`LABEL org.opencontainers.image.licenses="Apache-2.0"`,
		`COPY --from=program /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt`,
		`COPY --from=program /src/LICENSE /LICENSE`,
		`COPY --from=program /huginn /huginn`,
		`USER 65532:65532`,
		`EXPOSE 8080 8081`,
		`ENTRYPOINT ["/huginn"]`,
	}, stages[1])
}

// In an image without a system the program can load no library. It is built as the Dockerfile does, for both machines.
func TestImage_ProgramNeedsNoSystem(t *testing.T) {
	b, err := os.ReadFile("Dockerfile")
	require.NoError(t, err)
	require.Contains(t, string(b), "RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath ")
	for arch, machine := range map[string]elf.Machine{"amd64": elf.EM_X86_64, "arm64": elf.EM_AARCH64} {
		out := filepath.Join(t.TempDir(), "huginn")
		c := exec.Command("go", "build", "-trimpath", "-ldflags=-s -w", "-o", out, "./cmd/huginn")
		c.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS=linux", "GOARCH="+arch)
		said, err := c.CombinedOutput()
		require.NoError(t, err, string(said))
		f, err := elf.Open(out)
		require.NoError(t, err)
		require.Equal(t, machine, f.Machine)
		for _, p := range f.Progs {
			require.NotEqual(t, elf.PT_INTERP, p.Type, "it asks for a loader")
		}
		libraries, err := f.ImportedLibraries()
		require.NoError(t, err)
		require.Empty(t, libraries)
		require.NoError(t, f.Close())
	}
}

var (
	// A large form of several parts would go to the folder for temporary files, which is not there either.
	writes  = regexp.MustCompile(`\bos\.(Create|CreateTemp|MkdirTemp|Mkdir|MkdirAll|OpenFile|WriteFile|TempDir|Rename)\(|\b(ParseMultipartForm|FormFile|ReadForm)\(`)
	outside = map[string]bool{"os/exec": true, "os/user": true, "plugin": true}
)

// The file system is read-only, and there is no other program and no table of time zones in it.
func TestImage_CodeAsksForNoFileAndNoProgram(t *testing.T) {
	program, err := os.ReadFile("cmd/huginn/main.go")
	require.NoError(t, err)
	require.Contains(t, string(program), `_ "time/tzdata"`, "the meter's windows need the time zones")
	seen := 0
	code(t, func(path string, b []byte) {
		seen++
		require.NotRegexp(t, writes, string(b), path)
		f, err := parser.ParseFile(token.NewFileSet(), path, b, parser.ImportsOnly)
		require.NoError(t, err)
		for _, i := range f.Imports {
			name, err := strconv.Unquote(i.Path.Value)
			require.NoError(t, err)
			require.False(t, outside[name], "%s imports %s", path, name)
		}
	})
	require.Greater(t, seen, 50)
}

// code gives every Go file that is part of the program.
func code(t *testing.T, each func(path string, b []byte)) {
	t.Helper()
	require.NoError(t, filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && (path == ".git" || path == "bin" || path == "internal/apitest" || path == "internal/driver/drivertest") {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		b, err := os.ReadFile(path)
		if err == nil {
			each(path, b)
		}
		return err
	}))
}
