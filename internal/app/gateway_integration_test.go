//go:build integration

package app

import (
	"bufio"
	"net/http"
	"os/exec"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// The gateway reads no table: it starts, is ready and stops with no address of rqlite.
func TestNoTableReadOnThePath(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	public, internal := freeAddress(t), freeAddress(t)
	cmd := exec.CommandContext(t.Context(), s.program, "gateway")
	env := slices.DeleteFunc(slices.Clone(s.env), func(v string) bool { return strings.HasPrefix(v, "ODIN_HUGINN_DB_URL=") })
	cmd.Env = append(env, "ODIN_HTTP_ADDR="+public, "ODIN_INTERNAL_ADDR="+internal)
	pipe, err := cmd.StdoutPipe()
	require.NoError(t, err)
	var faults strings.Builder
	cmd.Stderr = &faults
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill() })

	lines := bufio.NewScanner(pipe)
	var log strings.Builder
	ready := false
	for !ready && lines.Scan() {
		log.WriteString(lines.Text() + "\n")
		ready = strings.Contains(lines.Text(), `"service.ready"`)
	}
	require.True(t, ready, "the gateway ended before it was ready:\n%s%s", log.String(), faults.String())
	resp, err := http.Get("http://" + internal + "/readyz")
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
	for lines.Scan() {
		log.WriteString(lines.Text() + "\n")
	}
	require.NoError(t, cmd.Wait(), "%s%s", log.String(), faults.String())
}
