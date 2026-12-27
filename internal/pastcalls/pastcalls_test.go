package pastcalls

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/testkit"

	"github.com/iRavenIO/huginn/internal/apitest"
	"github.com/iRavenIO/huginn/internal/asmember"
	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/driver/anthropic"
	"github.com/iRavenIO/huginn/internal/driver/openai"
	"github.com/iRavenIO/huginn/internal/store"
)

func init() {
	authz.RegisterRole("owner", "huginn.names.write", "huginn.guards.write")
	authz.RegisterRole("developer", "huginn.names.write")
}

const (
	guardsPath = "/huginn/v1/admin/guards/try-past"
	rulesPath  = "/huginn/v1/admin/rules/try-past"

	namChat = "nam_01haaaaaaaaaaaaaaaaaaaaaaa"
	namTiny = "nam_01hbbbbbbbbbbbbbbbbbbbbbbb"
	mdlBig  = "mdl_01haaaaaaaaaaaaaaaaaaaaaaa"
	rulOld  = "rul_01haaaaaaaaaaaaaaaaaaaaaaa"
	rulTwo  = "rul_01hbbbbbbbbbbbbbbbbbbbbbbb"
	grdOld  = "grd_01haaaaaaaaaaaaaaaaaaaaaaa"

	private = "ann@example.com"
)

// rowsStore answers rows and refuses every write.
type rowsStore struct {
	store.Store
	rows domain.Rows
	down bool
}

func (s *rowsStore) Load(context.Context) (domain.Rows, error) {
	if s.down {
		return domain.Rows{}, fmt.Errorf("down")
	}
	return s.rows, nil
}

func (s *rowsStore) Commit(context.Context, int64, store.Meta, []store.Change) (bool, error) {
	panic("a try writes nothing")
}

// past is a call as Saga keeps it.
type past = map[string]any

func chat(text string) string {
	b, _ := json.Marshal(map[string]any{"model": "chat", "messages": []any{map[string]any{"role": "user", "content": text}}})
	return string(b)
}

func answered(text string) string {
	b, _ := json.Marshal(map[string]any{"id": "x", "object": "chat.completion", "model": "chat",
		"choices": []any{map[string]any{"index": 0, "finish_reason": "stop", "message": map[string]any{"role": "assistant", "content": text}}}})
	return string(b)
}

// call makes a call that Huginn sent, with changes over it.
func call(span, text string, change ...past) past {
	c := past{"kind": "call", "source": "huginn", "span": span, "at": "2026-12-22T10:00:00Z", "status": "ok",
		"user": "usr_01haaaaaaaaaaaaaaaaaaaaaaa", "groups": []string{"grp_a"}, "caller": "user", "key": "",
		"model_name": "chat", "name": "chat", "door": "openai_chat", "rule": "", "stream": false, "tags": past{}, "withheld": false,
		"stands_for": 0, "input": chat(text), "output": answered("fine"), "cut": []string{}}
	for _, m := range change {
		for k, v := range m {
			if v == nil {
				delete(c, k)
			} else {
				c[k] = v
			}
		}
	}
	return c
}

type asked struct{ method, path, query, auth string }

// saga is a stand-in for the query service.
type saga struct {
	*httptest.Server
	mu     sync.Mutex
	order  []string
	traces map[string][]past
	// asked is every request, in order.
	asked []asked
	// answer, when set, answers in place of the stand-in. It says whether it did.
	answer func(w http.ResponseWriter, r *http.Request) bool
	reads  bool // the caller may read content
	// elsewhere is that no trace has a name that is asked for.
	elsewhere bool
}

func newSaga(t *testing.T) *saga {
	s := &saga{traces: map[string][]past{}, reads: true}
	s.Server = httptest.NewServer(http.HandlerFunc(s.serve))
	t.Cleanup(s.Close)
	return s
}

// answers sets what answers in place of the stand-in, also while an earlier request is still being answered.
func (s *saga) answers(f func(w http.ResponseWriter, r *http.Request) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.answer = f
}

func (s *saga) keep(trace string, calls ...past) {
	s.order, s.traces[trace] = append(s.order, trace), append([]past{}, calls...)
}

func (s *saga) serve(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.asked = append(s.asked, asked{r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("Authorization")})
	answer := s.answer
	s.mu.Unlock()
	if answer != nil && answer(w, r) {
		return
	}
	send := func(v any) { _ = json.NewEncoder(w).Encode(v) }
	switch id, one := strings.CutPrefix(r.URL.Path, "/saga/v1/traces/"); {
	case one && s.traces[id] == nil:
		w.WriteHeader(404)
		send(past{"error": past{"code": "trace_not_found"}})
	case one:
		spans := []past{}
		for _, c := range s.traces[id] {
			c = call("", "", c)
			if !s.reads {
				for _, k := range []string{"input", "output", "cut"} {
					delete(c, k)
				}
			}
			spans = append(spans, c)
		}
		send(past{"trace": past{"trace": id, "calls": len(spans)}, "spans": spans, "scores": []any{}, "content": s.reads})
	case r.URL.Path == "/saga/v1/trace-counts":
		send(past{"all": len(s.order) + 1000, "failed": 0, "refused": 0, "slow": 0})
	case r.URL.Path == "/saga/v1/traces":
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		from, _ := strconv.Atoi(r.URL.Query().Get("cursor"))
		order := s.order
		if s.elsewhere && len(r.URL.Query()["name"]) > 0 {
			order = nil
		}
		to := min(from+limit, len(order))
		list := []past{}
		for _, id := range order[from:to] {
			list = append(list, past{"trace": id, "calls": len(s.traces[id])})
		}
		var next any
		if to < len(order) {
			next = strconv.Itoa(to)
		}
		send(past{"traces": list, "next_cursor": next})
	default:
		w.WriteHeader(404)
	}
}

func (s *saga) requests(prefix string) (out []asked) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, a := range s.asked {
		if strings.HasPrefix(a.path, prefix) {
			out = append(out, a)
		}
	}
	return out
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

type bench struct {
	t       *testing.T
	saga    *saga
	store   *rowsStore
	queue   *testkit.FakeQueue
	service *Service
	issuer  *testkit.Issuer
	handler http.Handler
	owner   string
	logs    *lockedBuffer
}

func registry() *driver.Registry { return driver.NewRegistry(openai.New(), anthropic.New()) }

func newBench(t *testing.T) *bench {
	t.Helper()
	now := testkit.Clock(time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC))
	store := &rowsStore{rows: domain.Rows{
		Models: []domain.Model{{ID: mdlBig, Slug: "big-model", Doors: []string{"openai_chat"}, Enabled: true}},
		Names: []domain.Name{{ID: namChat, Name: "chat", Enabled: true, VisibleTo: json.RawMessage(`"all"`), Models: []domain.NameModel{{Model: mdlBig}}},
			{ID: namTiny, Name: "tiny", Enabled: true, VisibleTo: json.RawMessage(`"all"`)}},
	}}
	c := testkit.Cache(now)
	b := &bench{t: t, saga: newSaga(t), store: store, issuer: testkit.NewIssuer(t, c, now), logs: &lockedBuffer{}}
	b.queue = testkit.Queue(b.issuer.Tenant, now)
	on := func() bool { return true }
	b.service = &Service{Catalog: &catalog.Service{Store: store, Drivers: registry(), Queue: b.queue, Clock: now, ModelSlugs: on},
		Drivers: registry(), Queue: b.queue, Clock: now, ModelSlugs: on, BaseURL: b.saga.URL, Cache: c}
	rt := authz.NewRouter(authz.Deps{Limits: httpx.Limits{Product: "huginn", Cache: c, Clock: now}, BaseURL: b.issuer.Base,
		InstallState: func(context.Context) (string, error) { return "installed", nil }, Verifier: b.issuer.Verifier()})
	b.service.Register(rt)
	b.handler = rt.Public()
	b.owner = b.issuer.Token(t, map[string]any{"role": "owner"})
	logx.Setup(b.logs, "huginn", true)
	t.Cleanup(func() { logx.Setup(os.Stdout, "", false) })
	return b
}

var _ clock.Clock = (*testkit.FakeClock)(nil)

func (b *bench) send(token, path, body string) (int, map[string]any) {
	b.t.Helper()
	r := httptest.NewRequest("POST", path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	b.handler.ServeHTTP(w, r)
	apitest.Answer(b.t, "POST", path, w.Code, w.Body.Bytes())
	var out map[string]any
	require.NoError(b.t, json.Unmarshal(w.Body.Bytes(), &out), w.Body.String())
	if w.Code == 200 {
		assert.Equal(b.t, "private, no-store", w.Header().Get("Cache-Control"))
	}
	return w.Code, out
}

func (b *bench) ok(path, body string) map[string]any {
	b.t.Helper()
	status, out := b.send(b.owner, path, body)
	require.Equal(b.t, 200, status, out)
	return out
}

func (b *bench) refused(status int, code, token, path, body string) map[string]any {
	b.t.Helper()
	got, out := b.send(token, path, body)
	require.Equal(b.t, status, got, out)
	e := out["error"].(map[string]any)
	require.Equal(b.t, code, e["code"])
	return e
}

func guardBody(stage, action, detectors string, more ...string) string {
	return `{"guard":{"title":"draft","kind":"pattern","stage":"` + stage + `","action":"` + action +
		`","config":{"detectors":[` + detectors + `]}}` + strings.Join(more, "") + `}`
}

func emails(stage, action string, more ...string) string {
	return guardBody(stage, action, `{"detector":"email"}`, more...)
}

func ruleBody(when, then string, more ...string) string {
	return `{"rule":{"title":"draft","when":` + when + `,"then":` + then + `}` + strings.Join(more, "") + `}`
}

func would(t *testing.T, out map[string]any) map[string]any {
	t.Helper()
	return out["would"].(map[string]any)
}

func skipped(out map[string]any) map[string]any { return out["not_tried"].(map[string]any) }

// spans are the ids of the calls in the answer, in order.
func spans(out map[string]any) (ids []string) {
	for _, c := range out["calls"].([]any) {
		ids = append(ids, c.(map[string]any)["call"].(string))
	}
	return ids
}

func TestPast_WithoutContentRight_403AndNothingElse(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "write to "+private))
	b.saga.reads = false
	for path, body := range map[string]string{guardsPath: emails("input", "refuse"), rulesPath: ruleBody(`[]`, `{"refuse":"no"}`)} {
		e := b.refused(403, "forbidden", b.owner, path, body)
		assert.Empty(t, e["details"])
	}
	// One such answer among good ones is enough.
	b = newBench(t)
	for i := range 6 {
		b.saga.keep(fmt.Sprint("t", i), call(fmt.Sprint("c", i), "hello"))
	}
	b.saga.answers(func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != "/saga/v1/traces/t4" {
			return false
		}
		_, _ = w.Write([]byte(`{"trace":{"trace":"t4","calls":1},"spans":[],"scores":[],"content":false}`))
		return true
	})
	b.refused(403, "forbidden", b.owner, guardsPath, emails("input", "refuse"))
	// Saga refuses the caller itself.
	b.saga.answers(func(w http.ResponseWriter, _ *http.Request) bool { w.WriteHeader(403); return true })
	b.refused(403, "forbidden", b.owner, guardsPath, emails("input", "refuse"))
}

func TestPast_KeyAndOtherApplicationRefused(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "hello"))
	key := b.issuer.Key(t, "huginn.guards.write", "huginn.names.write", "saga.content.read")
	app := b.issuer.AppToken(t, map[string]any{"role": "owner"}, "huginn.guards.write", "huginn.names.write")
	reader := b.issuer.Token(t, map[string]any{"role": "reader"})
	for path, body := range map[string]string{guardsPath: emails("input", "refuse"), rulesPath: ruleBody(`[]`, `{"refuse":"no"}`)} {
		for _, token := range []string{key, app, reader} {
			b.refused(403, "forbidden", token, path, body)
		}
	}
	// A guard needs more than a rule.
	developer := b.issuer.Token(t, map[string]any{"role": "developer"})
	b.refused(403, "forbidden", developer, guardsPath, emails("input", "refuse"))
	assert.Empty(t, b.saga.requests(""))
	assert.Empty(t, b.queue.Sent(""))
}

// An installation without Saga has no past calls: nothing is asked and nothing recorded. When it is not known whether
// there is a Saga, Saga is asked.
func TestPast_WithoutSaga(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "hello"))
	on, away := false, error(nil)
	b.service.SagaOn = func(context.Context) (bool, error) { return on, away }
	b.refused(404, "not_found", b.owner, guardsPath, emails("input", "refuse"))
	assert.Empty(t, b.saga.requests(""))
	assert.Empty(t, b.queue.Sent(""))
	away = errors.New("away")
	status, out := b.send(b.owner, guardsPath, emails("input", "refuse"))
	assert.Equal(t, 200, status, "%v", out)
}

func TestPast_RecordedBeforeContentIsRead(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "hello"))
	b.saga.keep("two", call("c2", "hello"))
	b.saga.keep("no-call")
	var early atomic.Bool
	b.saga.answers(func(_ http.ResponseWriter, r *http.Request) bool {
		if strings.HasPrefix(r.URL.Path, "/saga/v1/traces/") && len(b.queue.Sent(Read)) != 1 {
			early.Store(true)
		}
		return false
	})
	b.ok(guardsPath, guardBody("input", "refuse", `{"detector":"words","words":["a secret word"]}`))
	assert.False(t, early.Load(), "content was read before the look was recorded")
	sent := b.queue.Sent("")
	require.Len(t, sent, 1)
	assert.Equal(t, "odin.huginn.past_calls.read", sent[0].Subject)
	assert.Equal(t, "user", sent[0].Message.Actor.Kind)
	assert.NotEmpty(t, sent[0].Message.Actor.ID)
	assert.JSONEq(t, `{"what":"guard","id":"","from":"2026-12-21T12:00:00Z","to":"2026-12-23T12:00:00Z","traces":["one","two"]}`,
		string(sent[0].Message.Data))

	b.saga.answers(nil)
	b.ok(rulesPath, ruleBody(`[]`, `{"refuse":"a_reason_of_the_draft"}`))
	assert.NotContains(t, string(b.queue.Sent("")[1].Message.Data), "a_reason_of_the_draft")
}

func TestPast_QueueDown_NothingRead(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "hello"))
	b.queue.SetDown(true)
	b.refused(503, "queue_unavailable", b.owner, guardsPath, emails("input", "refuse"))
	assert.Empty(t, b.saga.requests("/saga/v1/traces/"))
}

func TestPast_TokenOnlyToTheBaseAddress_NoRedirect(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "hello"))
	other := newSaga(t)
	other.keep("one", call("c1", "hello"))
	for _, at := range []string{"/saga/v1/traces", "/saga/v1/traces/one"} {
		b.saga.answers(func(w http.ResponseWriter, r *http.Request) bool {
			if r.URL.Path == at {
				http.Redirect(w, r, other.URL+r.URL.Path, http.StatusTemporaryRedirect)
			}
			return r.URL.Path == at
		})
		e := b.refused(503, "store_unavailable", b.owner, guardsPath, emails("input", "refuse"))
		assert.Equal(t, map[string]any{"store": "trace"}, e["details"])
	}
	assert.Empty(t, other.requests(""))
	for _, a := range b.saga.requests("") {
		assert.Equal(t, "Bearer "+b.owner, a.auth)
	}
}

// The reader is the one place that calls another product. It can do no more than its three reads.
func TestReader_OnlyGetOnlyThreePaths(t *testing.T) {
	b := newBench(t)
	r, err := newReader(b.saga.URL, "a-token")
	require.NoError(t, err)
	base, _ := url.Parse(b.saga.URL)
	try := func(method, address, body string) error {
		req, err := http.NewRequestWithContext(t.Context(), method, address, strings.NewReader(body))
		require.NoError(t, err)
		if body == "" {
			req.Body = nil
		}
		resp, err := r.client.Do(req)
		if err == nil {
			_ = resp.Body.Close()
		}
		return err
	}
	for _, path := range []string{"/saga/v1/traces", "/saga/v1/trace-counts", "/saga/v1/traces/a"} {
		require.NoError(t, try("GET", b.saga.URL+path, ""), path)
		for _, method := range []string{"POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"} {
			require.ErrorIs(t, try(method, b.saga.URL+path, ""), asmember.ErrNotAllowed, method+" "+path)
		}
		require.ErrorIs(t, try("GET", b.saga.URL+path, "a body"), asmember.ErrNotAllowed)
	}
	n := len(b.saga.requests(""))
	for _, path := range []string{"/", "/saga/v1/search", "/saga/v1/masks", "/saga/v1/users", "/saga/v1/traces/", "/saga/v1/traces/a/share",
		"/saga/v1/traces/..", "/saga/v1/traces/.", "/saga/v1/traces/%2e%2e", "/saga/v1/traces/a%2Fshare", "/saga/v1/traces/a%2F..%2Fb",
		"/heimdall/v1/users", "/huginn/v1/admin/guards", "/saga/v1/traces/../../../heimdall/v1/users"} {
		require.ErrorIs(t, try("GET", b.saga.URL+path, ""), asmember.ErrNotAllowed, path)
	}
	require.ErrorIs(t, try("GET", "http://localhost:"+base.Port()+"/saga/v1/traces", ""), asmember.ErrNotAllowed)
	require.ErrorIs(t, try("GET", "https://"+base.Host+"/saga/v1/traces", ""), asmember.ErrNotAllowed)
	assert.Len(t, b.saga.requests(""), n)

	// A trace may have any id a caller sent, and one that is a path is not asked for.
	b.saga.keep("..", call("c1", "hello"))
	b.saga.keep("a/share", call("c2", "hello"))
	b.saga.keep("good", call("c3", "hello"))
	out := b.ok(guardsPath, emails("input", "refuse"))
	assert.Equal(t, map[string]any{"not_kept": 2.0}, out["traces_not_read"])
	assert.Empty(t, b.saga.requests("/saga/v1/traces/.."))
}

func TestPast_TextTokenAndDraftNowhere(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "write to "+private+" the drafted-word", past{"output": answered("private-answer " + private)}))
	b.saga.keep("two", call("c2", "x", past{"input": `{"private-broken`}))
	seen := ""
	record := func(status int, out map[string]any) {
		j, _ := json.Marshal(out)
		seen += string(j)
	}
	for _, body := range []string{
		guardBody("input", "refuse", `{"detector":"words","words":["drafted-word"]}`),
		guardBody("input", "mask", `{"detector":"words","words":["drafted-word"]}`),
		emails("output", "flag"),
	} {
		record(b.send(b.owner, guardsPath, body))
	}
	record(b.send(b.owner, rulesPath, ruleBody(`[{"field":"name","op":"eq","value":"chat"}]`, `{"refuse":"drafted_reason"}`)))
	b2 := newBench(t)
	b2.saga.answers(func(w http.ResponseWriter, _ *http.Request) bool {
		_, _ = w.Write([]byte(`{"private-broken ` + private))
		return true
	})
	record(b2.send(b2.owner, guardsPath, guardBody("input", "refuse", `{"detector":"words","words":["drafted-word"]}`)))
	for _, q := range []*testkit.FakeQueue{b.queue, b2.queue} {
		for _, m := range q.Sent("") {
			seen += string(m.Message.Data)
		}
	}
	require.Contains(t, b.logs.String(), `"route"`, "the log is read")
	seen += b.logs.String() + b2.logs.String()
	for _, secret := range []string{private, "private-answer", "private-broken", "drafted-word", "drafted_reason", b.owner, b2.owner, "write to"} {
		assert.NotContains(t, seen, secret)
	}
}

func TestPast_NotTried(t *testing.T) {
	mailed := "write to " + private
	for reason, x := range map[string]struct {
		change past
		n      float64
		stage  string
	}{
		"not_kept":           {past{"input": "", "output": ""}, 1, "input"},
		"not_kept, left out": {past{"input": nil, "output": nil, "cut": nil, "content_left_out": true}, 1, "input"},
		"withheld":           {past{"withheld": true, "stands_for": 7, "input": ""}, 7, "input"},
		"cut":                {past{"cut": []string{"input"}}, 1, "input"},
		"cut, the answer":    {past{"cut": []string{"output"}}, 1, "output"},
		"not_readable":       {past{"input": "no JSON"}, 1, "input"},
		"not_readable, native": {past{"door": "native", "input": `{"model":"chat"}`}, 1,
			"input"},
		"no_answer": {past{"status": "error", "output": `{"error":{}}`}, 1, "output"},
	} {
		t.Run(reason, func(t *testing.T) {
			b := newBench(t)
			b.saga.keep("one", call("c1", mailed, x.change), call("c2", mailed, past{"output": answered(mailed)}))
			out := b.ok(guardsPath, emails(x.stage, "refuse"))
			want, _, _ := strings.Cut(reason, ",")
			assert.Equal(t, map[string]any{want: x.n}, skipped(out))
			assert.Equal(t, 1.0, out["tried"])
			assert.Equal(t, []string{"c2"}, spans(out))
		})
	}
	// The other side being cut is no hindrance.
	b := newBench(t)
	b.saga.keep("one", call("c1", mailed, past{"cut": []string{"output"}}))
	assert.Equal(t, 1.0, b.ok(guardsPath, emails("input", "refuse"))["tried"])
	// A step of a program is no call of Huginn.
	b = newBench(t)
	b.saga.keep("one", call("c1", mailed, past{"kind": "tool", "source": "api"}), call("c2", mailed, past{"source": "otlp"}))
	out := b.ok(guardsPath, emails("input", "refuse"))
	assert.Equal(t, 0.0, out["tried"])
	assert.Empty(t, skipped(out))
}

func TestPast_NotTried_TooLargeAndGone(t *testing.T) {
	b := newBench(t)
	b.saga.keep("big", call("c1", "x"), call("c2", "x"))
	b.saga.keep("gone", call("c3", "x"))
	b.saga.keep("good", call("c4", private))
	b.saga.answers(func(w http.ResponseWriter, r *http.Request) bool {
		switch r.URL.Path {
		case "/saga/v1/traces/big":
			_, _ = w.Write(bytes.Repeat([]byte(" "), maxTrace+1))
		case "/saga/v1/traces/gone":
			w.WriteHeader(404)
		default:
			return false
		}
		return true
	})
	out := b.ok(guardsPath, emails("input", "refuse"))
	assert.Equal(t, map[string]any{"too_large": 1.0, "not_kept": 1.0}, out["traces_not_read"])
	assert.Empty(t, skipped(out))
	assert.Equal(t, []string{"c4"}, spans(out))
	assert.Equal(t, 1.0, out["looked"])
	assert.Equal(t, 1003.0, out["in_range"])
}

func TestPast_Bounds_Range(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "hello"))
	for field, body := range map[string]string{
		"from":  emails("input", "refuse", `,"from":"2026-11-01T00:00:00Z","to":"2026-12-03T00:00:00Z"`),
		"from ": emails("input", "refuse", `,"from":"2026-12-03T00:00:00Z","to":"2026-12-03T00:00:00Z"`),
		"limit": emails("input", "refuse", `,"limit":101`),
	} {
		e := b.refused(400, "invalid_request", b.owner, guardsPath, body)
		assert.Equal(t, strings.TrimSpace(field), e["details"].(map[string]any)["field"])
	}
	assert.Empty(t, b.saga.requests(""))
	b.ok(guardsPath, emails("input", "refuse", `,"from":"2026-12-01T00:00:00Z","to":"2026-12-02T00:00:00Z"`))
	for _, a := range b.saga.requests("/saga/v1/trace") {
		if strings.HasPrefix(a.path, "/saga/v1/traces/") {
			continue
		}
		q, _ := url.ParseQuery(a.query)
		assert.Equal(t, "2026-12-01T00:00:00Z", q.Get("from"))
		assert.Equal(t, "2026-12-02T00:00:00Z", q.Get("to"))
	}
}

func TestPast_Bounds_Calls(t *testing.T) {
	b := newBench(t)
	for i := range 130 {
		b.saga.keep(fmt.Sprintf("t%03d", i), call(fmt.Sprintf("c%03d", i), private))
	}
	var now, most int
	var mu sync.Mutex
	b.saga.answers(func(_ http.ResponseWriter, r *http.Request) bool {
		mu.Lock()
		now++
		most = max(most, now)
		mu.Unlock()
		defer func() { mu.Lock(); now--; mu.Unlock() }()
		return false
	})
	out := b.ok(guardsPath, emails("input", "refuse"))
	assert.Equal(t, 100.0, out["looked"])
	assert.Equal(t, 1130.0, out["in_range"])
	assert.Len(t, b.saga.requests(""), 102)
	assert.LessOrEqual(t, most, workers)
	assert.True(t, slices.IsSorted(spans(out)), "the order of the list")
	out = b.ok(guardsPath, emails("input", "refuse", `,"limit":3`))
	assert.Equal(t, []string{"c000", "c001", "c002"}, spans(out))
}

func TestPast_Bounds_AnswerListsAtMost500(t *testing.T) {
	b := newBench(t)
	var many []past
	for i := range 600 {
		many = append(many, call(fmt.Sprint("c", i), private))
	}
	b.saga.keep("one", many...)
	out := b.ok(guardsPath, emails("input", "refuse"))
	assert.Len(t, spans(out), 500)
	assert.Equal(t, 600.0, would(t, out)["refuse"])
}

func TestPast_Bounds_Time(t *testing.T) {
	b := newBench(t)
	b.saga.keep("quick", call("c1", private))
	b.saga.keep("slow", call("c2", private))
	end := make(chan struct{})
	b.service.bound = func(ctx context.Context) (context.Context, context.CancelFunc) {
		ctx, cancel := context.WithCancelCause(ctx)
		go func() { <-end; cancel(errTime) }()
		return ctx, func() { cancel(nil) }
	}
	b.saga.answers(func(_ http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != "/saga/v1/traces/slow" {
			return false
		}
		close(end)
		<-r.Context().Done()
		return true
	})
	b.service.workers = 1
	out := b.ok(guardsPath, emails("input", "refuse"))
	assert.Equal(t, "time", out["stopped"])
	assert.Equal(t, 1.0, out["looked"])
	assert.Equal(t, []string{"c1"}, spans(out))
}

func TestPast_Bounds_Rate(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", private))
	b.saga.keep("two", call("c2", private))
	b.service.workers = 1
	b.saga.answers(func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == "/saga/v1/traces/two" {
			w.WriteHeader(429)
			return true
		}
		return false
	})
	out := b.ok(guardsPath, emails("input", "refuse"))
	assert.Equal(t, "rate", out["stopped"])
	assert.Equal(t, []string{"c1"}, spans(out))
	// Both routes share the member's four tries a minute.
	b.ok(rulesPath, ruleBody(`[]`, `{"refuse":"no"}`))
	b.ok(guardsPath, emails("input", "refuse"))
	b.ok(rulesPath, ruleBody(`[]`, `{"refuse":"no"}`))
	b.refused(429, "rate_limited", b.owner, guardsPath, emails("input", "refuse"))
}

func TestPast_Bounds_AtOnce(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "hello"))
	others := []string{"one", "two", "three", "four"}
	for _, other := range others {
		require.True(t, b.service.places.Take(other))
	}
	b.refused(429, "rate_limited", b.owner, guardsPath, emails("input", "refuse"))
	for _, other := range others {
		b.service.places.Give(other)
	}
	b.ok(guardsPath, emails("input", "refuse"))
	assert.Zero(t, b.service.places.Taken())
}

func TestPast_SagaAway(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "hello"))
	for _, body := range []string{`{}`, `[]`, `{"traces":null}`, `<html>`} {
		b.saga.answers(func(w http.ResponseWriter, _ *http.Request) bool { _, _ = w.Write([]byte(body)); return true })
		e := b.refusedFresh(503, "store_unavailable")
		assert.Equal(t, map[string]any{"store": "trace"}, e["details"], body)
	}
	b.saga.answers(func(w http.ResponseWriter, r *http.Request) bool {
		if strings.HasPrefix(r.URL.Path, "/saga/v1/traces/") {
			_, _ = w.Write([]byte(`{"spans":[]}`)) // it does not say whether the caller may read content
			return true
		}
		return false
	})
	b.refusedFresh(503, "store_unavailable")
	b.saga.Close()
	b.refusedFresh(503, "store_unavailable")
	b.store.down = true
	e := b.refusedFresh(503, "store_unavailable")
	assert.Equal(t, map[string]any{"store": "small"}, e["details"])
}

var members int

// fresh makes the owner a member who has not tried yet, since each may try four times a minute.
func fresh(b *bench) *bench {
	members++
	b.owner = b.issuer.Token(b.t, map[string]any{"role": "owner", "sub": fmt.Sprintf("usr_01h%023d", members)})
	return b
}

func (b *bench) refusedFresh(status int, code string) map[string]any {
	b.t.Helper()
	fresh(b)
	return b.refused(status, code, b.owner, guardsPath, emails("input", "refuse"))
}

func TestPast_ModelGuard_NothingSentNoCost(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", private), call("c2", private))
	b.saga.keep("two", call("c3", private))
	out := b.ok(guardsPath, `{"guard":{"title":"m","kind":"model","stage":"input","action":"refuse","names":[],
		"config":{"name":"chat","instruction":"judge it","send":"all_messages"}}}`)
	assert.Equal(t, map[string]any{"model_guard": 3.0}, skipped(out))
	assert.Equal(t, 0.0, out["tried"])
	assert.Equal(t, 2.0, out["looked"])
	sent := b.queue.Sent("")
	require.Len(t, sent, 1, "no usage row and no hold")
	assert.Equal(t, Read, sent[0].Subject)
	for _, field := range []string{"estimated_credits", "credits"} {
		assert.NotContains(t, out, field)
	}
	b.refused(400, "invalid_request", b.owner, guardsPath, emails("input", "refuse", `,"max_credits":5`))
}

// The request bodies of openapi.yaml name the fields that the handlers read, no more and no less.
func TestOpenAPI_BodiesAreTheTypes(t *testing.T) {
	apitest.Fields(t, "POST", guardsPath, guardAsk{})
	apitest.Fields(t, "POST", rulesPath, ruleAsk{})
}
