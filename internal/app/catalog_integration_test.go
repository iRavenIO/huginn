//go:build integration

package app

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/iRavenIO/huginn/internal/apitest"
	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/ledger"
	"github.com/iRavenIO/huginn/internal/ledger/ledgertest"
	"github.com/iRavenIO/huginn/internal/store"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/migrate"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/sealer"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/vor/tell"
	"github.com/stretchr/testify/require"
)

const (
	secret = "sk-test-NEVER-SHOWN-5f1c"
	public = "https://93.184.215.14/v1" // a public address in digits, so that nothing is looked up
	admin  = "/huginn/v1/admin/"
)

type safeBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *safeBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type panel struct {
	t       *testing.T
	db      *rq.DB
	cache   cache.Client
	queue   *queue.Conn
	service *catalog.Service
	handler http.Handler
	routes  []authz.Route
	owner   string
	issuer  *testkit.Issuer
	// seen is every answer and every log line.
	seen safeBuffer
}

func newPanel(t *testing.T) *panel {
	t.Helper()
	stack := testkit.Stack(t)
	c, q := stack.Cache(), stack.Queue()
	require.NoError(t, q.EnsureStreams(t.Context()))
	removeWhatIsNew(t, stack, c)
	seal, err := sealer.OpenWithTokenFile(stack.Var("ODIN_KEYSERVICE_URL"), stack.KeyServiceTokenFile(), stack.Name())
	require.NoError(t, err)
	db, err := rq.Open(stack.Var("ODIN_HUGINN_DB_URL"))
	require.NoError(t, err)
	if found := read(t, db, tables); len(found) != 0 {
		inTheWay(t, len(found), "tables and indexes of Huginn")
	}
	t.Cleanup(func() {
		for _, name := range read(t, db, `SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'huginn\_%' ESCAPE '\'`) {
			_, err := db.Exec(context.Background(), rq.Stmt{SQL: "DROP TABLE IF EXISTS " + name})
			require.NoError(t, err)
		}
	})
	p := &panel{t: t, db: db, cache: c, queue: q, issuer: testkit.NewIssuer(t, c, clock.System{})}
	files, err := migrationsFor(p.issuer.Tenant)
	require.NoError(t, err)
	_, err = migrate.RQLite(t.Context(), db, product, files)
	require.NoError(t, err)
	for _, key := range []string{catalog.Key, catalog.VersionKey} {
		keepEntry(t, c, key)
		require.NoError(t, c.Del(t.Context(), key))
	}
	logger := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&p.seen, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(logger) })

	rows := store.SQL{DB: db, Tenant: p.issuer.Tenant}
	on := func() bool { return true }
	publisher := &catalog.Publisher{Store: rows, Cache: c, Drivers: drivers(), ModelSlugs: on, Clock: clock.System{}}
	p.service = &catalog.Service{Store: rows, Drivers: drivers(), Sealer: seal, Queue: q, Publish: publisher,
		Clock: clock.System{}, ModelSlugs: on}
	rt := authz.NewRouter(authz.Deps{
		Limits:       httpx.Limits{Product: product, Cache: c, Clock: clock.System{}},
		BaseURL:      p.issuer.Base,
		InstallState: func(context.Context) (string, error) { return "installed", nil },
		Verifier:     p.issuer.Verifier(),
	})
	p.service.Register(rt)
	p.handler, p.routes = rt.Public(), rt.Routes()
	p.owner = p.as("owner")
	return p
}

func (p *panel) as(role string) string {
	return p.issuer.Token(p.t, map[string]any{"role": role})
}

// send is safe to use from several goroutines.
func (p *panel) send(token, method, path, body string, header ...string) (int, map[string]any) {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	r.Header.Set("Content-Type", "application/json")
	if len(header) == 1 {
		r.Header.Set("Idempotency-Key", header[0])
	}
	w := httptest.NewRecorder()
	p.handler.ServeHTTP(w, r)
	_, _ = p.seen.Write(w.Body.Bytes())
	apitest.Answer(p.t, method, path, w.Code, w.Body.Bytes())
	var out map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	return w.Code, out
}

func (p *panel) version() int64 {
	rows, err := p.service.Store.Load(p.t.Context())
	require.NoError(p.t, err)
	return rows.Version
}

// ok sends as the owner, expects the status and, for a write, one step of the version. It returns the answer.
func (p *panel) ok(status int, method, path, body string) map[string]any {
	p.t.Helper()
	before := p.version()
	got, out := p.send(p.owner, method, admin+path, body)
	require.Equal(p.t, status, got, "%s %s: %v", method, path, out)
	if method != http.MethodGet {
		require.Equal(p.t, before+1, p.version(), "%s %s", method, path)
	}
	return out
}

// refused sends as the owner and expects the code, with nothing written.
func (p *panel) refused(code, method, path, body string) map[string]any {
	p.t.Helper()
	before := p.version()
	_, out := p.send(p.owner, method, admin+path, body)
	e, _ := out["error"].(map[string]any)
	require.Equal(p.t, code, e["code"], "%s %s %s: %v", method, path, body, out)
	require.Equal(p.t, before, p.version())
	return e
}

func (p *panel) sql(sql string, args ...any) {
	p.t.Helper()
	_, err := p.db.Exec(p.t.Context(), rq.Stmt{SQL: sql, Args: args})
	require.NoError(p.t, err)
}

func (p *panel) published() string {
	s, _, err := p.cache.Get(p.t.Context(), catalog.Key)
	require.NoError(p.t, err)
	return s
}

func id(o map[string]any) string { s, _ := o["id"].(string); return s }

func provider(name string) string {
	return `{"driver":"openai","name":"` + name + `","base_url":"` + public + `","secret":"` + secret + `"}`
}

func TestCatalog_Routes(t *testing.T) {
	p := newPanel(t)

	require.NotEmpty(t, p.ok(200, "GET", "drivers", "")["drivers"])

	prv := p.ok(201, "POST", "providers", provider("one"))
	require.Equal(t, true, prv["has_secret"])
	require.NotContains(t, prv, "secret_sealed")
	mdl := p.ok(201, "POST", "models", `{"slug":"small","doors":["openai_chat"],"context_tokens":1099511627776,"output_tokens":100}`)
	rte := p.ok(201, "POST", "routes", `{"model_id":"`+id(mdl)+`","provider_id":"`+id(prv)+`","upstream_model":"u';DROP--"}`)
	price := `{"provider_id":"` + id(prv) + `","upstream_model":"u';DROP--","unit":"input_token","credits":9223372036854775807,"per":9223372036854775807`
	old := p.ok(201, "POST", "prices", price+`}`)
	later := p.ok(201, "POST", "prices", price+`,"valid_from":"2100-01-01T00:00:00Z"}`)
	nam := p.ok(201, "POST", "names", `{"name":"chat","models":[{"model":"`+id(mdl)+`"}]}`)

	doc, err := domain.Decode([]byte(p.published()))
	require.NoError(t, err)
	require.Equal(t, p.version(), doc.Version)
	require.Equal(t, int64(9223372036854775807), doc.Models[0].Routes[0].Prices["input_token"][0].Credits)

	for path, o := range map[string]map[string]any{"providers": prv, "models": mdl, "routes": rte, "prices": old, "names": nam} {
		require.Len(t, p.ok(200, "GET", path, "")[path], map[bool]int{true: 2, false: 1}[path == "prices"])
		require.Equal(t, id(o), id(p.ok(200, "GET", path+"/"+id(o), "")))
		p.refused("not_found", "GET", path+"/nonsense", "")
		p.refused("not_found", "DELETE", path+"/"+id(o)+"x", "")
		p.refused("invalid_request", "POST", path, `{"surprise":1}`)
	}
	first := p.ok(200, "GET", "prices?limit=1", "")
	require.Len(t, first["prices"], 1)
	require.Len(t, p.ok(200, "GET", "prices?limit=1&cursor="+first["next_cursor"].(string), "")["prices"], 1)

	// Versions.
	for path, o := range map[string]map[string]any{"providers": prv, "models": mdl, "routes": rte, "names": nam} {
		p.ok(200, "PATCH", path+"/"+id(o), `{"version":1,"enabled":false}`)
		p.refused("invalid_request", "PATCH", path+"/"+id(o), `{"enabled":false}`)
		e := p.refused("version_conflict", "PATCH", path+"/"+id(o), `{"version":1,"enabled":true}`)
		require.Equal(t, float64(2), e["details"].(map[string]any)["version"])
	}
	p.ok(200, "PATCH", "routes/"+id(rte), `{"version":2,"weight":5}`)
	require.Equal(t, float64(3), p.ok(200, "GET", "models/"+id(mdl), "")["weights_version"])

	// A broken catalogue and names already taken.
	p.refused("catalogue_invalid", "POST", "names", `{"name":"empty","models":[]}`)
	p.refused("catalogue_invalid", "POST", "names", `{"name":"small","models":[{"model":"`+id(mdl)+`"}]}`)
	p.refused("invalid_request", "POST", "providers", provider("one"))
	p.refused("invalid_request", "DELETE", "prices/"+id(old), "")

	// What is used stays.
	used := func(path, kind string) {
		t.Helper()
		e := p.refused("in_use", "DELETE", path, "")
		require.Contains(t, mustJSON(t, e["details"]), `"kind":"`+kind+`"`)
	}
	used("providers/"+id(prv), "route")
	used("models/"+id(mdl), "route")
	used("models/"+id(mdl), "name")
	meta := `, tenant_id, created_at, updated_at, updated_by`
	p.sql(`INSERT INTO huginn_rule (id, position, title, "when", "then"` + meta + `) VALUES ('rul_1', 10, 't', '[]', '{"use_name":"chat"}', 't', 1, 1, 't')`)
	used("names/"+id(nam), "rule")
	p.sql(`DELETE FROM huginn_rule`)
	p.sql(`INSERT INTO huginn_guard (id, position, title, kind, stage, action, config, names`+meta+`) VALUES
		('grd_1', 10, 't', 'pattern', 'input', 'flag', '{}', ?, 't', 1, 1, 't')`, `["`+id(nam)+`"]`)
	used("names/"+id(nam), "guard")
	p.sql(`DELETE FROM huginn_guard`)

	p.ok(204, "DELETE", "prices/"+id(later), "")
	p.ok(204, "DELETE", "names/"+id(nam), "")
	p.ok(204, "DELETE", "routes/"+id(rte), "")
	p.ok(204, "DELETE", "models/"+id(mdl), "")
	p.ok(204, "DELETE", "providers/"+id(prv), "")
	require.Empty(t, read(t, p.db, "SELECT id FROM huginn_price"))

	// The help of the panel.
	prv = p.ok(201, "POST", "providers", provider("two"))
	made := p.ok(201, "POST", "providers/"+id(prv)+"/models", `{"models":["gpt-6-luna","text-embedding-3-small"]}`)
	require.Len(t, made["routes"], 2)
	p.refused("invalid_request", "POST", "providers/"+id(prv)+"/models", `{"models":["gpt-6-luna"]}`)
	p.refused("invalid_request", "POST", "providers/"+id(prv)+"/models", `{"models":["unknown"]}`)
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return string(b)
}

func TestCatalog_Permissions(t *testing.T) {
	p := newPanel(t)
	allowed := map[string][]string{ // the writes each role may make
		"reader": nil, "developer": {"names", "rules"},
		"admin": {"names", "rules", "guards", "providers", "models", "routes", "prices"},
	}
	for _, rt := range p.routes {
		method, path, _ := strings.Cut(rt.Pattern, " ")
		path = strings.ReplaceAll(path, "{id}", "nonsense")
		status, _ := p.send("", method, path, "{}")
		require.Equal(t, 401, status, rt.Pattern)
		status, _ = p.send(p.issuer.Key(t, "huginn.call"), method, path, "{}")
		require.Equal(t, 403, status, rt.Pattern)
		group := strings.Split(strings.TrimPrefix(path, admin), "/")[0]
		if strings.HasSuffix(path, "/models") && group == "providers" {
			group = "models"
		}
		for role, writes := range allowed {
			status, _ = p.send(p.as(role), method, path, "{}")
			may := method == http.MethodGet || path == admin+"rules/try" || path == admin+"guards/nonsense/try" || strings.Contains(" "+strings.Join(writes, " ")+" ", " "+group+" ")
			require.Equal(t, !may, status == 403, "%s as %s: %d", rt.Pattern, role, status)
		}
	}
	require.Equal(t, int64(0), p.version())
}

func TestCatalog_Addresses(t *testing.T) {
	p := newPanel(t)
	for _, bad := range []string{"", "http://93.184.215.14/v1", "https://127.0.0.1/v1", "https://10.0.0.1/v1",
		"https://169.254.169.254/", "https://u:pw@93.184.215.14/", "https://93.184.215.14/?key=x", "ftp://93.184.215.14/"} {
		p.refused("invalid_request", "POST", "providers",
			`{"driver":"openai","name":"x","base_url":"`+bad+`","secret":"`+secret+`"}`)
	}
	prv := p.ok(201, "POST", "providers", provider("one"))
	path := "providers/" + id(prv)
	sealed := read(t, p.db, "SELECT secret_sealed FROM huginn_provider")[0]
	for _, other := range []string{"https://93.184.215.15/v1", "https://93.184.215.14:8443/v1"} {
		e := p.refused("invalid_request", "PATCH", path, `{"version":1,"base_url":"`+other+`"}`)
		require.Equal(t, "secret", e["details"].(map[string]any)["field"])
	}
	// Another path on the same host is another address too.
	e := p.refused("invalid_request", "PATCH", path, `{"version":1,"base_url":"https://93.184.215.14/v2"}`)
	require.Contains(t, fmt.Sprint(e), "secret")
	require.Equal(t, sealed, read(t, p.db, "SELECT secret_sealed FROM huginn_provider")[0])
	p.ok(200, "PATCH", path, `{"version":1,"base_url":"https://93.184.215.14/v2","secret":"`+secret+`"}`)
	// The same address again needs no secret and keeps the one there is.
	sealed = read(t, p.db, "SELECT secret_sealed FROM huginn_provider")[0]
	p.ok(200, "PATCH", path, `{"version":2,"base_url":"https://93.184.215.14/v2"}`)
	require.Equal(t, sealed, read(t, p.db, "SELECT secret_sealed FROM huginn_provider")[0])
	p.ok(200, "PATCH", path, `{"version":3,"base_url":"https://93.184.215.15/v1","secret":"`+secret+`"}`)
	require.NotEqual(t, sealed, read(t, p.db, "SELECT secret_sealed FROM huginn_provider")[0])
}

func TestSecret_NeverReturned(t *testing.T) {
	p := newPanel(t)
	events := make(chan queue.Message, 16)
	require.NoError(t, p.queue.Follow(t.Context(), catalog.Changed, func(m queue.Message) { events <- m }))
	prv := p.ok(201, "POST", "providers", provider("one"))
	p.ok(200, "PATCH", "providers/"+id(prv), `{"version":1,"secret":"`+secret+`"}`)
	p.ok(200, "GET", "providers", "")
	p.ok(200, "GET", "providers/"+id(prv), "")
	p.refused("invalid_request", "POST", "providers", provider("one"))
	p.refused("invalid_request", "POST", "providers", `{"driver":"openai","name":"y","base_url":"`+public+`","secret":"`+secret+`","rpm":"`+secret+`"}`)
	for range 2 {
		m := <-events
		require.NotContains(t, mustJSON(t, m), secret)
		require.Contains(t, mustJSON(t, m), `"kind":"provider"`)
	}
	sealed := read(t, p.db, "SELECT secret_sealed FROM huginn_provider")[0]
	require.NotContains(t, sealed, secret)
	require.NotContains(t, p.published(), secret)
	require.Contains(t, p.published(), sealed)
	require.NotContains(t, p.seen.String(), secret)
	require.NotContains(t, p.seen.String(), sealed)

	f := &catalog.Follower{Cache: p.cache, Sealer: p.service.Sealer, Drivers: drivers()}
	require.NoError(t, f.Load(t.Context()))
	got, ok := f.Current().Secret(id(prv))
	require.True(t, ok)
	require.True(t, got == secret, "the gateway does not open the secret")

	// A secret moved to another row does not open there.
	other := p.ok(201, "POST", "providers", provider("two"))
	p.sql("UPDATE huginn_provider SET secret_sealed = ? WHERE id = ?", sealed, id(other))
	p.ok(201, "POST", "models", `{"slug":"small","doors":["openai_chat"],"context_tokens":1,"output_tokens":1}`)
	require.NoError(t, f.Load(t.Context()))
	_, ok = f.Current().Secret(id(other))
	require.False(t, ok)
}

// A key of a provider changes only when the ledger can be told of it first.
func TestProviderKey_ToldToTheLedger(t *testing.T) {
	p := newPanel(t)
	b := &ledgertest.Book{}
	p.service.Ledger = ledger.Ledger{Teller: b, Installation: "tnt_one"}
	prv := p.ok(201, "POST", "providers", provider("one"))
	p.ok(200, "PATCH", "providers/"+id(prv), `{"version":1,"rpm":5}`)
	b.Refuse = errs.New(tell.NotRecorded)
	p.refused(tell.NotRecorded, "PATCH", "providers/"+id(prv), `{"version":2,"secret":"`+secret+`"}`)
	p.refused(tell.NotRecorded, "DELETE", "providers/"+id(prv), "")
	p.refused(tell.NotRecorded, "POST", "providers", provider("two"))
	b.Refuse = nil
	require.Equal(t, 2.0, p.ok(200, "GET", "providers/"+id(prv), "")["version"])
	p.refused("version_conflict", "PATCH", "providers/"+id(prv), `{"version":1,"secret":"`+secret+`"}`)
	p.ok(200, "PATCH", "providers/"+id(prv), `{"version":2,"secret":"`+secret+`"}`)
	p.ok(204, "DELETE", "providers/"+id(prv), "")
	var told []string
	for _, a := range b.Acts() {
		text, err := ledgertest.Text(a.Event)
		require.NoError(t, err)
		require.NotContains(t, text, secret)
		require.Contains(t, text, id(prv))
		told = append(told, regexp.MustCompile(`"change":"([a-z]+)"`).FindStringSubmatch(text)[1]+map[bool]string{true: " refused"}[a.Err != nil])
	}
	require.Equal(t, []string{"stored", "changed refused", "changed", "removed"}, told, "a change of something else is no change of the key")
}

func TestPublish_ReachesReaderWithin2s(t *testing.T) {
	p := newPanel(t)
	told := make(chan queue.Message, 16)
	require.NoError(t, p.queue.Follow(t.Context(), catalog.Changed, func(m queue.Message) { told <- m }))
	f := &catalog.Follower{Cache: p.cache, Sealer: p.service.Sealer, Drivers: drivers()}
	require.Error(t, f.Load(t.Context()))
	require.Nil(t, f.Current())

	p.ok(201, "POST", "providers", provider("one"))
	<-told // the entry is written before the message is sent
	require.NoError(t, f.Load(t.Context()))
	require.Equal(t, int64(1), f.Current().Catalogue.Version)
	first := p.published()

	// A gateway that hears nothing catches up at its next reading.
	p.ok(201, "POST", "providers", provider("two"))
	p.ok(201, "POST", "providers", provider("three"))
	require.NoError(t, f.Load(t.Context()))
	require.Equal(t, int64(3), f.Current().Catalogue.Version)

	// An older document never replaces a newer one, in the gateway.
	latest := p.published()
	require.NoError(t, p.cache.Set(t.Context(), catalog.Key, first, 0))
	require.NoError(t, f.Load(t.Context()))
	require.Equal(t, int64(3), f.Current().Catalogue.Version)
	// A broken one is refused and the last good one stays.
	for _, broken := range []string{"{", `{"v":1,"version":99,"names":[{"id":"n","name":"a","policy":"priority"}]}`} {
		require.NoError(t, p.cache.Set(t.Context(), catalog.Key, broken, 0))
		require.Error(t, f.Load(t.Context()))
		require.Equal(t, int64(3), f.Current().Catalogue.Version)
	}
	// Nor in the cache: a publisher that read older rows writes nothing.
	require.NoError(t, p.cache.Set(t.Context(), catalog.Key, latest, 0))
	p.sql("UPDATE huginn_catalogue_version SET version = 1")
	require.NoError(t, p.service.Publish.Publish(t.Context()))
	require.Equal(t, latest, p.published())
}

func TestPublish_InvalidKeepsOld(t *testing.T) {
	p := newPanel(t)
	p.ok(201, "POST", "models", `{"slug":"small","doors":["openai_chat"],"context_tokens":1,"output_tokens":1}`)
	good := p.published()
	p.sql(`UPDATE huginn_model SET policy = 'random'`)
	require.ErrorIs(t, p.service.Publish.Publish(t.Context()), catalog.ErrInvalid)
	require.Equal(t, good, p.published())
}

func TestCatalog_TwoWritersLoseNothing(t *testing.T) {
	p := newPanel(t)
	const writers = 6
	var wg sync.WaitGroup
	statuses := make([]int, writers)
	for i := range writers {
		wg.Go(func() { statuses[i], _ = p.send(p.owner, "POST", admin+"providers", provider(string(rune('a'+i)))) })
	}
	wg.Wait()
	require.Equal(t, []int{201, 201, 201, 201, 201, 201}, statuses)
	require.Equal(t, int64(writers), p.version())

	rows, err := p.service.Store.Load(t.Context())
	require.NoError(t, err)
	path := admin + "providers/" + rows.Providers[0].ID
	for i := range writers {
		wg.Go(func() { statuses[i], _ = p.send(p.owner, "PATCH", path, `{"version":1,"rpm":1}`) })
	}
	wg.Wait()
	require.ElementsMatch(t, []int{200, 409, 409, 409, 409, 409}, statuses)

	// One key, sent twice, has the effect of once.
	_, a := p.send(p.owner, "POST", admin+"providers", provider("once"), "key-1")
	_, b := p.send(p.owner, "POST", admin+"providers", provider("once"), "key-1")
	require.Equal(t, id(a), id(b))
	require.Equal(t, int64(writers+2), p.version())
	status, _ := p.send(p.owner, "POST", admin+"providers", provider("else"), "key-1")
	require.Equal(t, 409, status)
}
