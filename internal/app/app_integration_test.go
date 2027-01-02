//go:build integration

// The tests that need tables are all in this package: the migrations fix the names of the tables, and the
// tests of one package run one after the other.
package app

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/ch"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/sealer"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/stretchr/testify/require"
)

const tables = `SELECT type || ' ' || name || ' ' || COALESCE(sql, '') FROM sqlite_master
	WHERE tbl_name LIKE 'huginn\_%' ESCAPE '\' ORDER BY name`

const traceTables = `SELECT name, toString(uuid) FROM system.tables
	WHERE database = 'huginn' AND name IN ('usage', 'schema_migration') ORDER BY name`

type setup struct {
	store   cache.Client
	token   string
	stack   *testkit.Env
	db      *rq.DB
	trace   *ch.Conn
	program string
	env     []string
}

// inTheWay ends a test that needs a place of the stack where something is already. What is there is never touched.
func inTheWay(t *testing.T, n int, what string) {
	t.Helper()
	t.Fatalf("this test makes %s of its own and removes them, and the stack holds %d already: another run is going on, one was cut off, "+
		"or Huginn is installed there. Nothing of them was touched. Remove them if they are of a made-up tenant, and run the test again", what, n)
}

// prepare builds the program and gives it empty stores. Tables that were there before are never touched: the
// test fails then. What the test makes is dropped, and the shared entries are put back.
func prepare(t *testing.T) *setup {
	t.Helper()
	stack := testkit.Stack(t)
	store := stack.Cache()
	tokenFile := stack.KeyServiceTokenFile()
	stack.Queue()
	trace := stack.ClickHouse("default")
	removeWhatIsNew(t, stack, store)
	db, err := rq.Open(stack.Var("ODIN_HUGINN_DB_URL"))
	require.NoError(t, err)
	if found := read(t, db, tables); len(found) != 0 {
		inTheWay(t, len(found), "tables and indexes of Huginn")
	}
	if found := traced(t, trace, traceTables); len(found) != 0 {
		inTheWay(t, len(found), "tables of Huginn in the trace store")
	}
	t.Cleanup(func() {
		for _, name := range read(t, db, `SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'huginn\_%' ESCAPE '\'`) {
			_, err := db.Exec(context.Background(), rq.Stmt{SQL: "DROP TABLE IF EXISTS " + name})
			require.NoError(t, err)
		}
		require.Empty(t, read(t, db, tables), "tables are left in the stack")
		for _, name := range []string{"usage", "schema_migration"} {
			require.NoError(t, trace.Exec(context.Background(), "DROP TABLE IF EXISTS huginn."+name+" SYNC"))
		}
	})

	for _, key := range []string{catalog.Key, catalog.VersionKey} {
		keepEntry(t, store, key)
		require.NoError(t, store.Del(context.Background(), key))
	}
	// A gateway is ready only with a catalogue, so an empty one is there before any service starts.
	empty, err := domain.Build(domain.Rows{}, time.Now()).Encode()
	require.NoError(t, err)
	require.NoError(t, store.Set(context.Background(), catalog.Key, string(empty), 0))
	entry := cache.Key("odin", "install")
	keepEntry(t, store, entry)
	setEntry(t, store, entry, map[string]any{"v": 1, "state": "installed", "version": "0.0.0", "upgrading_to": "", "tenant": stack.Tenant})
	entry = cache.Key("odin", "settings", "huginn")
	keepEntry(t, store, entry)
	writeSettings(t, stack, store, tokenFile, stack.Var("DEV_TRACE_STORE_NATIVE"))

	program := filepath.Join(t.TempDir(), "huginn")
	// With the race detector: a program that touches one thing from two sides at once fails here, and not some day.
	out, err := exec.Command("go", "build", "-race", "-o", program, "../../cmd/huginn").CombinedOutput()
	require.NoError(t, err, string(out))
	env := append(os.Environ(), "ODIN_NAME="+stack.Name().String(), "ODIN_TENANT_ID="+stack.Tenant, "ODIN_KEYSERVICE_TOKEN_FILE="+tokenFile)
	for _, name := range []string{"ODIN_BASE_URL", "ODIN_HUGINN_DB_URL", "ODIN_CACHE_URL", "ODIN_QUEUE_URL", "ODIN_KEYSERVICE_URL"} {
		env = append(env, name+"="+stack.Var(name))
	}
	return &setup{store, tokenFile, stack, db, trace, program, env}
}

// writeSettings stands in for Odin's config service: it writes Huginn's entry with the development trace store
// at the given address, or with no trace store when the address is empty.
func writeSettings(t *testing.T, stack *testkit.Env, store cache.Client, tokenFile, endpoint string) {
	t.Helper()
	seal, err := sealer.OpenWithTokenFile(stack.Var("ODIN_KEYSERVICE_URL"), tokenFile, stack.Name())
	require.NoError(t, err)
	const at = "odin.resource.trace_store."
	sealed, err := seal.Seal(context.Background(), "odin-huginn-settings", []byte(stack.Var("DEV_TRACE_STORE_PASSWORD")),
		"settings/"+at+"password")
	require.NoError(t, err)
	value := func(v any) map[string]any { return map[string]any{"value": v, "version": 1} }
	values := map[string]any{}
	if endpoint != "" {
		values = map[string]any{
			at + "endpoint": value(endpoint),
			at + "user":     value(stack.Var("DEV_TRACE_STORE_USER")),
			at + "password": value(map[string]string{"sealed": sealed}),
			at + "secure":   value(false),
		}
	}
	setEntry(t, store, cache.Key("odin", "settings", "huginn"), map[string]any{"v": 1, "values": values})
}

func setEntry(t *testing.T, store cache.Client, key string, v any) {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	require.NoError(t, store.Set(context.Background(), key, string(b), 0))
}

// keepEntry puts the shared entry back as it was, with its time to live, or removes it.
func keepEntry(t *testing.T, store cache.Client, key string) {
	t.Helper()
	ctx := context.Background()
	was, found, err := store.Get(ctx, key)
	require.NoError(t, err)
	got, err := store.Run(ctx, cache.NewScript("return redis.call('PTTL', KEYS[1])"), []string{key})
	require.NoError(t, err)
	left, ok := got.(int64)
	require.True(t, ok, "the time to live cannot be read")
	t.Cleanup(func() {
		if found {
			require.NoError(t, store.Set(ctx, key, was, time.Duration(max(left, 0))*time.Millisecond))
		} else {
			require.NoError(t, store.Del(ctx, key))
		}
	})
}

// read returns the first column of every row.
func read(t *testing.T, db *rq.DB, sql string) []string {
	t.Helper()
	rows, err := db.Query(context.Background(), rq.Strong, rq.Stmt{SQL: sql})
	require.NoError(t, err)
	var out []string
	for rows.Next() {
		var s string
		require.NoError(t, rows.Scan(&s))
		out = append(out, s)
	}
	return out
}

func traced(t *testing.T, conn *ch.Conn, sql string) [][2]string {
	t.Helper()
	rows, err := conn.Strings(context.Background(), sql)
	require.NoError(t, err)
	return rows
}

func (s *setup) migrate(t *testing.T) {
	t.Helper()
	cmd := exec.Command(s.program, "migrate")
	cmd.Env = s.env
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))
}

// columns is every column of the tables, written out here, with the common ones.
var columns = map[string]string{
	"huginn_provider": "id driver name base_url secret_sealed options rpm tpm budget_credits budget_window enabled version",
	"huginn_model":    "id slug doors context_tokens output_tokens policy retries weights_version enabled version",
	"huginn_route":    "id model_id provider_id upstream_model priority weight enabled version",
	"huginn_price":    "id provider_id upstream_model unit credits per tier_from valid_from",
	"huginn_name": "id name policy visible_to cache_enabled cache_ttl_seconds cache_scope weights_version " +
		"enabled version",
	"huginn_name_model": "name_id model_id priority weight",
	"huginn_rule":       "id position title when then enabled version",
	"huginn_guard":      "id position title kind stage action config stream_mode names on_error enabled version",
	"huginn_ceiling":    "id subject_kind subject_id window limit_credits warn_percent enabled version raised_credits raised_until",
	"huginn_limit":      "id subject_kind subject_id rpm tpm concurrent version",
	"huginn_job": "id user key name model provider route kind upstream_id state hold hold_credits result_file " +
		"error_code next_poll_at polls finished_at expires_at step cancel claim cost plan record repeat_key repeat_sum",
	"huginn_file":              "id owner_user owner_key purpose media_type bytes state expires_at object",
	"huginn_catalogue_version": "id version",
}

func (s *setup) requireTables(t *testing.T) {
	t.Helper()
	for table, own := range columns {
		want := append(strings.Fields(own), "tenant_id", "created_at", "updated_at", "updated_by")
		require.ElementsMatch(t, want, read(t, s.db, "SELECT name FROM pragma_table_info('"+table+"')"), table)
		require.Equal(t, []string{"1"}, read(t, s.db, "SELECT CAST(strict AS TEXT) FROM pragma_table_list WHERE name = '"+table+"'"), table)
	}
	require.Equal(t, []string{"0 " + s.stack.Tenant}, read(t, s.db, "SELECT version || ' ' || tenant_id FROM huginn_catalogue_version"))
}

// state is everything a migration of rqlite makes: the schema, the record and the row it writes.
func (s *setup) state(t *testing.T) []string {
	t.Helper()
	out := read(t, s.db, tables)
	out = append(out, read(t, s.db, "SELECT number || ' ' || sha256 || ' ' || applied_at FROM huginn_schema_migration ORDER BY number")...)
	return append(out, read(t, s.db, "SELECT version || ' ' || created_at FROM huginn_catalogue_version")...)
}

func TestMigrate_TwiceIsSame(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	s.requireTables(t)
	first := s.state(t)
	s.migrate(t)
	require.Equal(t, first, s.state(t))
}

const usageColumns = "call at tenant user groups key client caller name model provider route door rule policy tries cached " +
	"estimated status error_code duration_ms first_byte_ms input_token cached_input_token cache_write_token output_token " +
	"reasoning_token image audio_second video_second character request credits guard_credits saved_credits tags job stands_for refused_by run run_ceiling retry"

func TestMigrate_ClickHouseTwice(t *testing.T) {
	s := prepare(t)
	state := func() [][2]string {
		out := traced(t, s.trace, traceTables)
		out = append(out, traced(t, s.trace, "SELECT name, type FROM system.columns WHERE database = 'huginn' AND table = 'usage' ORDER BY position")...)
		return append(out, traced(t, s.trace, "SELECT toString(number), toString(applied_at) FROM huginn.schema_migration ORDER BY number")...)
	}
	s.migrate(t)
	first := state()
	var names []string
	for _, c := range traced(t, s.trace, "SELECT name, type FROM system.columns WHERE database = 'huginn' AND table = 'usage' ORDER BY position") {
		names = append(names, c[0])
	}
	require.Equal(t, strings.Fields(usageColumns), names)
	s.migrate(t)
	require.Equal(t, first, state())
}

func freeAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()
	return l.Addr().String()
}

func TestServices_StartReadyAndStopOnSIGTERM(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	for _, service := range Services {
		t.Run(service, func(t *testing.T) {
			public, internal := freeAddress(t), freeAddress(t)
			cmd := exec.CommandContext(t.Context(), s.program, service)
			cmd.Env = append(s.env, "ODIN_HTTP_ADDR="+public, "ODIN_INTERNAL_ADDR="+internal)
			pipe, err := cmd.StdoutPipe()
			require.NoError(t, err)
			var faults strings.Builder
			cmd.Stderr = &faults
			require.NoError(t, cmd.Start())
			t.Cleanup(func() { _ = cmd.Process.Kill() })

			// The program says when it is ready, so the test reads its log and does not wait by the clock.
			lines := bufio.NewScanner(pipe)
			var log strings.Builder
			ready := false
			for !ready && lines.Scan() {
				log.WriteString(lines.Text() + "\n")
				ready = strings.Contains(lines.Text(), `"service.ready"`)
			}
			require.True(t, ready, "%s ended before it was ready:\n%s%s", service, log.String(), faults.String())

			get := func(address, path string) int {
				r, err := http.Get("http://" + address + path)
				require.NoError(t, err)
				_ = r.Body.Close()
				t.Logf("%s: GET %s answered %d", service, path, r.StatusCode)
				return r.StatusCode
			}
			require.Equal(t, http.StatusOK, get(internal, "/healthz"))
			require.Equal(t, http.StatusOK, get(internal, "/readyz"))
			require.Equal(t, http.StatusNotFound, get(public, "/readyz"), "the public port does not serve /readyz")

			require.Equal(t, http.StatusOK, get(internal, "/metrics"))
			if service == "gateway" {
				r, err := http.Get("http://" + internal + "/metrics")
				require.NoError(t, err)
				text, err := io.ReadAll(r.Body)
				_ = r.Body.Close()
				require.NoError(t, err)
				require.Contains(t, string(text), "huginn_trace_dropped_total 0")
			}
			require.Equal(t, http.StatusNotFound, get(public, "/metrics"), "the public port does not serve /metrics")

			require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
			for lines.Scan() {
				log.WriteString(lines.Text() + "\n")
			}
			require.NoError(t, cmd.Wait(), "%s%s", log.String(), faults.String())
			t.Logf("%s: stopped on SIGTERM\n%s", service, log.String())
		})
	}
}
