//go:build integration

package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/sealer"

	"github.com/iRavenIO/huginn/internal/driver/fake"
	"github.com/iRavenIO/huginn/internal/pastcalls"
)

// told is the queue of the stack, and keeps which subjects were published.
type told struct {
	queue.Publisher
	mu       sync.Mutex
	subjects []string
}

func (q *told) Publish(ctx context.Context, subject string, actor queue.Actor, data any) error {
	q.mu.Lock()
	q.subjects = append(q.subjects, subject)
	q.mu.Unlock()
	return q.Publisher.Publish(ctx, subject, actor, data)
}

// kept is every row of Huginn and every key of it in the cache, but the counters of requests a minute.
func (p *panel) kept() map[string]string {
	p.t.Helper()
	out := map[string]string{}
	for _, table := range read(p.t, p.db, `SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'huginn\_%' ESCAPE '\'`) {
		columns := read(p.t, p.db, `SELECT '"' || name || '"' FROM pragma_table_info('`+table+`')`)
		rows := read(p.t, p.db, `SELECT json_array(`+strings.Join(columns, ",")+`) FROM `+table+` ORDER BY 1`)
		out[table] = strings.Join(rows, "\n")
	}
	v, err := p.cache.Run(p.t.Context(), cache.NewScript(`local out = {}
		for _, k in ipairs(redis.call('KEYS', 'huginn:*')) do out[#out+1] = k; out[#out+1] = redis.call('DUMP', k) end return out`), nil)
	require.NoError(p.t, err)
	list := v.([]any)
	for i := 0; i < len(list); i += 2 {
		if k := list[i].(string); !strings.HasPrefix(k, "huginn:rate:") {
			out[k] = list[i+1].(string)
		}
	}
	return out
}

// A try changes no row, no key and no counter, and asks no model. All it leaves is the record of the look.
func TestPast_ChangesNothing(t *testing.T) {
	p := newPanel(t)
	prv := id(p.ok(201, "POST", "providers", provider("one")))
	mdl := id(p.ok(201, "POST", "models", `{"slug":"small","doors":["openai_chat"],"context_tokens":1000,"output_tokens":100}`))
	p.ok(201, "POST", "routes", `{"model_id":"`+mdl+`","provider_id":"`+prv+`","upstream_model":"u"}`)
	p.ok(201, "POST", "names", `{"name":"chat","models":[{"model":"`+mdl+`"}]}`)
	rule := id(p.ok(201, "POST", "rules", `{"title":"r","when":[],"then":{"refuse":"no"}}`))
	guard := id(p.ok(201, "POST", "guards", `{"title":"g","kind":"pattern","stage":"input","action":"flag","config":{"detectors":[{"detector":"email"}]}}`))

	saga := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "GET", r.Method)
		switch r.URL.Path {
		case "/saga/v1/traces":
			_, _ = w.Write([]byte(`{"traces":[{"trace":"one","calls":1}]}`))
		case "/saga/v1/trace-counts":
			_, _ = w.Write([]byte(`{"all":1}`))
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"content": true, "spans": []any{map[string]any{"kind": "call", "source": "huginn", "span": "c1",
				"at": time.Now(), "status": "ok", "model_name": "chat", "name": "chat", "door": "openai_chat", "caller": "user", "user": "usr_a",
				"input": `{"model":"chat","messages":[{"role":"user","content":"to ann@example.com"}]}`, "output": `{"choices":[]}`}}})
		}
	}))
	t.Cleanup(saga.Close)
	q := &told{Publisher: p.queue}
	past := &pastcalls.Service{Catalog: p.service, Drivers: p.service.Drivers, Queue: q, Clock: clock.System{}, ModelSlugs: p.service.ModelSlugs, BaseURL: saga.URL}
	rt := authz.NewRouter(authz.Deps{Limits: httpx.Limits{Product: product, Cache: p.cache, Clock: clock.System{}}, BaseURL: p.issuer.Base,
		InstallState: func(context.Context) (string, error) { return "installed", nil }, Verifier: p.issuer.Verifier()})
	past.Register(rt)
	p.handler = rt.Public()

	try := func(what, body string) map[string]any {
		t.Helper()
		status, out := p.send(p.owner, "POST", admin+what+"/try-past", body)
		require.Equal(t, 200, status, out)
		return out
	}

	before := p.kept()
	require.NotEmpty(t, before["huginn_guard"])
	refused := map[string]any{"refuse": 1.0, "mask": 0.0, "flag": 0.0, "change": 0.0}
	assert.Equal(t, refused, try("guards", `{"id":"`+guard+`","guard":{"action":"refuse"}}`)["would"])
	assert.Equal(t, 1.0, try("rules", `{"id":"`+rule+`","rule":{"enabled":false}}`)["would"].(map[string]any)["change"])
	assert.Equal(t, map[string]any{"model_guard": 1.0}, try("guards", `{"guard":{"kind":"model","stage":"input","action":"refuse",
		"config":{"name":"chat","instruction":"judge","send":"all_messages"}}}`)["not_tried"])
	assert.Equal(t, before, p.kept())
	assert.Equal(t, []string{pastcalls.Read, pastcalls.Read, pastcalls.Read}, q.subjects)
}

// sagaTables are the tables and indexes of Saga in the small store.
const sagaTables = `SELECT type || ' ' || name FROM sqlite_master WHERE tbl_name LIKE 'saga\_%' ESCAPE '\'`

// sagaMissing says what keeps a run against the real Saga from starting, or nothing. A test that needs it fails
// with these words: one that is passed over would look like one that is green.
func sagaMissing(repo string, tables, traced int) string {
	switch _, err := os.Stat(filepath.Join(repo, "go.mod")); {
	case err != nil:
		return "the repository saga is missing beside huginn: clone it there, this test builds and runs what is committed in it"
	case tables > 0:
		return fmt.Sprintf("the small store of the stack holds %d tables and indexes of Saga: another run is using them or left them, and this test needs none", tables)
	case traced > 0:
		return fmt.Sprintf("the trace store of the stack holds %d tables of Saga: another run is using them or left them, and this test needs none", traced)
	}
	return ""
}

func TestSagaMissing_SaysWhat(t *testing.T) {
	with := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(with, "go.mod"), nil, 0o600))
	assert.Empty(t, sagaMissing(with, 0, 0))
	assert.Contains(t, sagaMissing(t.TempDir(), 0, 0), "the repository saga is missing")
	assert.Contains(t, sagaMissing(with, 3, 0), "the small store of the stack holds 3")
	assert.Contains(t, sagaMissing(with, 0, 2), "the trace store of the stack holds 2")
}

// saga builds the committed Saga that stands beside this repository, gives it empty stores and starts it for
// the estate. What it makes is removed at the end. Its working tree is never used: another may be writing it.
func (e *estate) saga(base string) (ingest, query string) {
	t := e.t
	t.Helper()
	repo, err := filepath.Abs("../../../saga")
	require.NoError(t, err)
	ctx := context.Background()
	db, err := rq.Open(e.stack.Var("ODIN_SAGA_DB_URL"))
	require.NoError(t, err)
	const inTrace = `SELECT name, engine FROM system.tables WHERE database = 'saga'`
	require.Empty(t, sagaMissing(repo, len(read(t, db, sagaTables)), len(traced(t, e.setup.trace, inTrace))))
	const users = `SELECT name, name FROM system.users`
	before := map[string]bool{}
	for _, u := range traced(t, e.setup.trace, users) {
		before[u[0]] = true
	}
	hadDatabase := len(traced(t, e.setup.trace, `SELECT name, name FROM system.databases WHERE name = 'saga'`)) == 1

	keys := func() map[string]bool {
		v, err := e.store.Run(ctx, cache.NewScript("return redis.call('KEYS', 'saga:*')"), nil)
		require.NoError(t, err)
		out := map[string]bool{}
		for _, k := range v.([]any) {
			out[k.(string)] = true
		}
		return out
	}
	nc, err := nats.Connect(e.stack.Var("ODIN_QUEUE_URL"))
	require.NoError(t, err)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	consumers := func() map[string]bool {
		out := map[string]bool{}
		for stream := range js.StreamNames(ctx).Name() {
			s, err := js.Stream(ctx, stream)
			require.NoError(t, err)
			for name := range s.ConsumerNames(ctx).Name() {
				if strings.HasPrefix(name, "saga") {
					out[stream+" "+name] = true
				}
			}
		}
		return out
	}
	hadKeys, hadConsumers := keys(), consumers()
	t.Cleanup(func() {
		defer nc.Close()
		for _, row := range traced(t, e.setup.trace, inTrace) {
			kind := "TABLE"
			if row[1] == "Dictionary" {
				kind = "DICTIONARY"
			}
			assert.NoError(t, e.setup.trace.Exec(ctx, "DROP "+kind+" IF EXISTS saga.`"+row[0]+"` SYNC"))
		}
		if !hadDatabase {
			assert.NoError(t, e.setup.trace.Exec(ctx, "DROP DATABASE IF EXISTS saga SYNC"))
		}
		for _, u := range traced(t, e.setup.trace, users) {
			if !before[u[0]] && strings.Contains(u[0], "grafana") {
				assert.NoError(t, e.setup.trace.Exec(ctx, "DROP USER IF EXISTS `"+u[0]+"`"))
			}
		}
		for _, name := range read(t, db, `SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'saga\_%' ESCAPE '\'`) {
			_, err := db.Exec(ctx, rq.Stmt{SQL: "DROP TABLE IF EXISTS " + name})
			assert.NoError(t, err)
		}
		for k := range keys() {
			if !hadKeys[k] {
				assert.NoError(t, e.store.Del(ctx, k))
			}
		}
		for at := range consumers() {
			if stream, name, _ := strings.Cut(at, " "); !hadConsumers[at] {
				if err := js.DeleteConsumer(ctx, stream, name); !errors.Is(err, jetstream.ErrConsumerNotFound) {
					assert.NoError(t, err)
				}
			}
		}
	})

	dir := t.TempDir()
	out, err := exec.Command("sh", "-c", `git -C "$0/" archive HEAD | tar x -C "$1"`, repo, dir).CombinedOutput()
	require.NoError(t, err, string(out))
	program := filepath.Join(dir, "saga-program")
	build := exec.Command("go", "build", "-o", program, "./cmd/saga")
	build.Dir, build.Env = dir, append(os.Environ(), "GOWORK=off")
	out, err = build.CombinedOutput()
	require.NoError(t, err, string(out))

	seal, err := sealer.OpenWithTokenFile(e.stack.Var("ODIN_KEYSERVICE_URL"), e.token, e.stack.Name())
	require.NoError(t, err)
	const at = "odin.resource.trace_store."
	values := map[string]any{}
	set := func(name string, v any) { values[name] = map[string]any{"value": v, "version": 1} }
	sealed, err := seal.Seal(ctx, "odin-saga-settings", []byte(e.stack.Var("DEV_TRACE_STORE_PASSWORD")), "settings/"+at+"password")
	require.NoError(t, err)
	set(at+"endpoint", e.stack.Var("DEV_TRACE_STORE_NATIVE"))
	set(at+"user", e.stack.Var("DEV_TRACE_STORE_USER"))
	set(at+"secure", false)
	set(at+"password", map[string]string{"sealed": sealed})
	set("saga.capture", "content")
	// Fewer days than a try may ask for, so that Saga refuses the longest range.
	set("saga.keep.content_days", 7)
	set("saga.keep.facts_days", 7)
	entry := cache.Key("odin", "settings", "saga")
	keepEntry(t, e.store, entry)
	setEntry(t, e.store, entry, map[string]any{"v": 1, "values": values})

	of := &estate{setup: &setup{store: e.store, token: e.token, stack: e.stack, program: program}, t: t}
	of.env = append(os.Environ(), "ODIN_NAME="+e.stack.Name().String(), "ODIN_TENANT_ID="+e.issuer.Tenant, "ODIN_BASE_URL="+base, "ODIN_KEYSERVICE_TOKEN_FILE="+e.token)
	for _, name := range []string{"ODIN_SAGA_DB_URL", "ODIN_CACHE_URL", "ODIN_QUEUE_URL", "ODIN_KEYSERVICE_URL"} {
		of.env = append(of.env, name+"="+e.stack.Var(name))
	}
	of.migrate(t)
	return of.run("ingest").public, of.run("query").public
}

// Against the real Saga: a call through the gateway is kept there, and a member tries a guard and a rule on it.
func TestPast_RealSaga(t *testing.T) {
	e := newEstate(t)
	// One address in front of the products, as the installation has.
	keys, err := url.Parse(e.issuer.Base)
	require.NoError(t, err)
	var mu sync.Mutex
	behind := map[string]*url.URL{"heimdall": keys}
	// Every role that may write a rule or a guard may read content too, so the real Saga is asked in the name
	// of a reader where a member without that right is needed.
	instead := ""
	askAs := func(token string) { mu.Lock(); defer mu.Unlock(); instead = token }
	front := httptest.NewServer(&httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) {
		mu.Lock()
		defer mu.Unlock()
		if to := behind[strings.Split(r.In.URL.Path, "/")[1]]; to != nil {
			r.SetURL(to)
			if to != keys && instead != "" {
				r.Out.Header.Set("Authorization", "Bearer "+instead)
			}
		}
	}})
	t.Cleanup(front.Close)
	e.issuer.Base = front.URL
	e.owner = e.issuer.Token(t, map[string]any{"role": "owner", "exp": time.Now().Add(time.Hour).Unix()})
	e.env = append(e.env, "ODIN_BASE_URL="+front.URL)
	ingest, query := e.saga(front.URL)
	mu.Lock()
	behind["saga"] = &url.URL{Scheme: "http", Host: query}
	mu.Unlock()

	panel := e.run("catalog")
	e.catalogued(panel)
	e.run("meter")
	gateway := e.run("gateway")
	e.served(gateway)
	e.chat.Script(fake.Answer{Body: `{"choices":[{"index":0,"message":{"role":"assistant","content":"write to bob@example.com"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`})
	status, out := send(e.key, "POST", gateway.public, chatPath, `{"model":"chat","messages":[{"role":"user","content":"write to ann@example.com"}]}`)
	require.Equal(t, 200, status, out)
	kept := 0
	until(t, func() bool {
		_, out := send(e.owner, "GET", query, "/saga/v1/traces", "")
		list, _ := out["traces"].([]any)
		kept = len(list)
		return kept == len(e.chat.Asked())+len(e.spare.Asked())
	})

	try := func(token, what, body string) (int, map[string]any) {
		return send(token, "POST", panel.public, admin+what+"/try-past", body)
	}
	guard := func(stage string) string {
		return `{"guard":{"kind":"pattern","stage":"` + stage + `","action":"mask","config":{"detectors":[{"detector":"email"}]}}}`
	}
	for _, stage := range []string{"input", "output"} {
		status, out = try(e.owner, "guards", guard(stage))
		require.Equal(t, 200, status, out)
		assert.Equal(t, float64(kept), out["tried"], out)
		assert.Equal(t, float64(kept), out["in_range"])
		assert.Equal(t, 1.0, out["would"].(map[string]any)["mask"], out)
		assert.Empty(t, out["not_tried"])
		text, _ := json.Marshal(out)
		assert.NotContains(t, string(text), "example.com")
	}
	status, out = try(e.owner, "rules", `{"rule":{"when":[{"field":"name","op":"eq","value":"chat"},{"field":"input_tokens","op":"gt","value":0},{"field":"caller","op":"eq","value":"key"}],"then":{"refuse":"no"}}}`)
	require.Equal(t, 200, status, out)
	assert.Equal(t, float64(kept), out["would"].(map[string]any)["refuse"], out)

	// The real Saga gives a reader the facts and no content: nothing is counted then, whatever is tried.
	reader := e.issuer.Token(t, map[string]any{"role": "reader", "exp": time.Now().Add(time.Hour).Unix()})
	status, facts := send(reader, "GET", query, "/saga/v1/traces", "")
	require.Equal(t, 200, status, facts)
	require.Len(t, facts["traces"], kept, "a reader sees the list")
	n := 0
	for what, body := range map[string]string{
		"a guard":                 guard("input"),
		"a model guard":           `{"guard":{"kind":"model","stage":"input","action":"refuse","config":{"name":"chat","instruction":"judge","send":"all_messages"}}}`,
		"a range without a trace": `{"guard":{"kind":"pattern","stage":"input","action":"flag","config":{"detectors":[{"detector":"email"}]}},"from":"2020-01-01T00:00:00Z","to":"2020-01-02T00:00:00Z"}`,
	} {
		n++ // a member of its own, since each may try four times a minute
		owner := e.issuer.Token(t, map[string]any{"role": "owner", "sub": fmt.Sprintf("usr_01h%023d", n), "exp": time.Now().Add(time.Hour).Unix()})
		askAs(reader)
		status, out = try(owner, "guards", body)
		assert.Equal(t, 403, status, "%s %v", what, out)
		assert.Equal(t, []string{"error"}, slicesOf(out), what)
		askAs("")
		status, out = try(owner, "guards", body)
		assert.Equal(t, 200, status, "%s %v", what, out)
	}

	// Saga keeps 7 days here. The range without a trace above was settled with a shorter one than 31 days.
	another := e.issuer.Token(t, map[string]any{"role": "owner", "sub": fmt.Sprintf("usr_01h%023d", n+1), "exp": time.Now().Add(time.Hour).Unix()})
	long := `{"from":"` + time.Now().Add(-8*24*time.Hour).UTC().Format(time.RFC3339) + `",` + guard("input")[1:]
	status, out = try(another, "guards", long)
	assert.Equal(t, 400, status, out)
	assert.Equal(t, map[string]any{"field": "from", "reason": "longer_than_kept"}, out["error"].(map[string]any)["details"])
	status, out = try(another, "guards", `{"limit":1,`+guard("input")[1:])
	require.Equal(t, 200, status, out)
	assert.Equal(t, float64(kept-1), out["not_reached"], out)

	// A key that may do everything here is no member.
	status, out = try(e.issuer.Key(t, "huginn.guards.write", "saga.content.read", "saga.traces.read"), "guards", guard("input"))
	assert.Equal(t, 403, status, out)
	assert.Equal(t, []string{"error"}, slicesOf(out))

	// A span that another program sent with OpenTelemetry, and the call that it made with its traceparent, are one tree.
	const trace, span = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"
	now := time.Now().UnixNano()
	status, out = send(e.issuer.Key(t, "saga.ingest"), "POST", ingest, "/saga/v1/otlp/v1/traces", fmt.Sprintf(
		`{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":%q,"spanId":%q,"name":"outside","startTimeUnixNano":"%d","endTimeUnixNano":"%d"}]}]}]}`,
		trace, span, now-int64(time.Second), now))
	require.Equal(t, 200, status, out)
	r, err := http.NewRequest("POST", "http://"+gateway.public+chatPath, strings.NewReader(`{"model":"chat","messages":[{"role":"user","content":"hello"}]}`))
	require.NoError(t, err)
	r.Header.Set("Authorization", "Bearer "+e.key)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("traceparent", "00-"+trace+"-"+span+"-01")
	resp, err := http.DefaultClient.Do(r)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, 200, resp.StatusCode)
	until(t, func() bool {
		_, out = send(e.owner, "GET", query, "/saga/v1/traces/"+trace, "")
		list, _ := out["spans"].([]any)
		return len(list) == 2
	})
	parents := map[string]any{}
	for _, s := range out["spans"].([]any) {
		one := s.(map[string]any)
		parents[fmt.Sprint(one["kind"])] = one["parent"]
	}
	assert.Equal(t, span, parents["call"], out)
}

func slicesOf(m map[string]any) (out []string) {
	for k := range maps.Keys(m) {
		out = append(out, k)
	}
	return out
}
