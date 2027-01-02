//go:build integration

package app

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"os/exec"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/stretchr/testify/require"
)

const usageTable = `SELECT name, name FROM system.tables WHERE database = 'huginn' AND name = 'usage'`

// meter is one running meter whose log the test reads line by line, so that it never waits by the clock.
type meter struct {
	cmd   *exec.Cmd
	lines *bufio.Scanner
	log   strings.Builder
}

func (s *setup) meter(t *testing.T) *meter {
	t.Helper()
	m := &meter{cmd: exec.CommandContext(t.Context(), s.program, "meter")}
	m.cmd.Env = append(s.env, "ODIN_HTTP_ADDR="+freeAddress(t), "ODIN_INTERNAL_ADDR="+freeAddress(t))
	pipe, err := m.cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, m.cmd.Start())
	t.Cleanup(func() { _ = m.cmd.Process.Kill(); _ = m.cmd.Wait() })
	m.lines = bufio.NewScanner(pipe)
	return m
}

// until reads the log up to the first line that holds every word not yet seen, and fails if the meter ends.
func (m *meter) until(t *testing.T, words ...string) {
	t.Helper()
	left := map[string]bool{}
	for _, w := range words {
		left[`"`+w+`"`] = true
	}
	for len(left) > 0 {
		require.True(t, m.lines.Scan(), "the meter ended:\n%s", m.log.String())
		m.log.WriteString(m.lines.Text() + "\n")
		for w := range left {
			if strings.Contains(m.lines.Text(), w) {
				delete(left, w)
			}
		}
	}
}

func (m *meter) stop(t *testing.T) string {
	t.Helper()
	require.NoError(t, m.cmd.Process.Signal(syscall.SIGTERM))
	for m.lines.Scan() {
		m.log.WriteString(m.lines.Text() + "\n")
	}
	require.NoError(t, m.cmd.Wait(), m.log.String())
	return m.log.String()
}

func TestMigrate_WithoutTraceStore(t *testing.T) {
	s := prepare(t)
	writeSettings(t, s.stack, s.store, s.token, "")
	cmd := exec.Command(s.program, "migrate")
	cmd.Env = s.env
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))
	require.Equal(t, 1, strings.Count(string(out), `"trace_store.not_set"`), string(out))
	s.requireTables(t)
	require.Empty(t, traced(t, s.trace, traceTables))
}

func TestMeter_TraceStoreSetWhileRunning(t *testing.T) {
	s := prepare(t)
	writeSettings(t, s.stack, s.store, s.token, "")
	s.migrate(t)
	m := s.meter(t)
	m.until(t, "service.ready", "trace_store.not_set")
	require.Empty(t, traced(t, s.trace, usageTable))

	writeSettings(t, s.stack, s.store, s.token, s.stack.Var("DEV_TRACE_STORE_NATIVE"))
	// The message the config service sends, so that the meter reads at once.
	require.NoError(t, s.stack.Queue().Publish(t.Context(), "odin.odin.resource.changed", queue.Actor{},
		map[string]string{"resource": "trace_store"}))
	m.until(t, "trace_store.ready")
	require.Len(t, traced(t, s.trace, usageTable), 1)
	m.stop(t)
}

func TestMeter_TwoApplyOnce(t *testing.T) {
	s := prepare(t)
	writeSettings(t, s.stack, s.store, s.token, "")
	s.migrate(t)
	writeSettings(t, s.stack, s.store, s.token, s.stack.Var("DEV_TRACE_STORE_NATIVE"))
	first, second := s.meter(t), s.meter(t)
	first.until(t, "trace_store.ready")
	second.until(t, "trace_store.ready")
	logs := first.stop(t) + second.stop(t)
	applied := 0
	for line := range strings.Lines(logs) {
		if strings.Contains(line, `"migrate.clickhouse"`) && strings.Contains(line, `"count":5`) {
			applied++
		}
	}
	require.Equal(t, 1, applied, logs)
	require.Equal(t, [][2]string{{"1", "1"}, {"2", "1"}, {"3", "1"}, {"4", "1"}, {"5", "1"}},
		traced(t, s.trace, "SELECT toString(number), toString(count()) FROM huginn.schema_migration GROUP BY number ORDER BY number"))
}

// door stands between the meter and the trace store, at an address of its own: closed, it ends every
// connection at once, as a store that is down.
func door(t *testing.T, behind string) (string, *atomic.Bool) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	open := &atomic.Bool{}
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			if !open.Load() {
				_ = in.Close()
				continue
			}
			out, err := net.Dial("tcp", behind)
			if err != nil {
				_ = in.Close()
				continue
			}
			go func() { _, _ = io.Copy(out, in); _ = out.Close() }()
			go func() { _, _ = io.Copy(in, out); _ = in.Close() }()
		}
	}()
	return l.Addr().String(), open
}

func TestMeter_TraceStoreDownThenBack(t *testing.T) {
	s := prepare(t)
	writeSettings(t, s.stack, s.store, s.token, "")
	s.migrate(t)
	address, open := door(t, s.stack.Var("DEV_TRACE_STORE_NATIVE"))
	writeSettings(t, s.stack, s.store, s.token, address)
	m := s.meter(t)
	// The meter is ready without the store.
	m.until(t, "service.ready", "trace_store.not_applied")
	require.Empty(t, traced(t, s.trace, usageTable))
	open.Store(true)
	m.until(t, "trace_store.ready")
	require.Len(t, traced(t, s.trace, usageTable), 1)
	m.stop(t)
}

// The meter is not ready while the store answers and its tables are not there. The test holds the lock the
// tables are made under, so that the meter cannot make them.
func TestMeter_NotReadyWhileTheTablesAreBehind(t *testing.T) {
	s := prepare(t)
	writeSettings(t, s.stack, s.store, s.token, "")
	s.migrate(t)
	writeSettings(t, s.stack, s.store, s.token, s.stack.Var("DEV_TRACE_STORE_NATIVE"))
	lock := cache.Key("huginn", "lock", "trace_store")
	require.NoError(t, s.store.Set(t.Context(), lock, "a-test", time.Minute))
	t.Cleanup(func() { require.NoError(t, s.store.Del(context.Background(), lock)) })

	m := &meter{cmd: exec.CommandContext(t.Context(), s.program, "meter")}
	internal := freeAddress(t)
	m.cmd.Env = append(s.env, "ODIN_HTTP_ADDR="+freeAddress(t), "ODIN_INTERNAL_ADDR="+internal)
	pipe, err := m.cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, m.cmd.Start())
	t.Cleanup(func() { _ = m.cmd.Process.Kill(); _ = m.cmd.Wait() })
	m.lines = bufio.NewScanner(pipe)

	// Whichever is said first about readiness.
	for !strings.Contains(m.log.String(), `"trace_store.behind"`) {
		require.True(t, m.lines.Scan(), "the meter ended:\n%s", m.log.String())
		m.log.WriteString(m.lines.Text() + "\n")
		require.NotContains(t, m.lines.Text(), `"service.ready"`)
	}
	res, err := http.Get("http://" + internal + "/readyz")
	require.NoError(t, err)
	require.NoError(t, res.Body.Close())
	require.Equal(t, http.StatusServiceUnavailable, res.StatusCode)

	require.NoError(t, s.store.Del(t.Context(), lock))
	m.until(t, "service.ready")
	require.Len(t, traced(t, s.trace, usageTable), 1)
	m.stop(t)
}
