//go:build integration

package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/testkit"

	"github.com/iRavenIO/huginn/internal/apitest"
	"github.com/iRavenIO/huginn/internal/arrive"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/health"
	"github.com/iRavenIO/huginn/internal/meterkeys"
	"github.com/iRavenIO/huginn/internal/places"
)

var tryRights = []string{"huginn.guards.write", "huginn.catalog.read", "huginn.ceilings.read", "huginn.usage.read"}

func init() {
	authz.RegisterRole("tries-calls", tryRights...)
	for i := range tryRights {
		authz.RegisterRole("tries-without-"+tryRights[i], append(append([]string{}, tryRights[:i]...), tryRights[i+1:]...)...)
	}
	authz.RegisterRole("steers", override, anyModel)
	authz.RegisterRole("steers-some", override)
}

const tryPath = "/huginn/v1/admin/calls/try"

// onlyReads is a cache that a try may read. Whatever writes to it outside a script fails the test; what the
// scripts write shows in the keys.
type onlyReads struct{ prefixed }

var errWrote = errors.New("a try writes to the cache")

func (c onlyReads) Get(ctx context.Context, key string) (string, bool, error) {
	return c.prefixed.Get(ctx, c.p+key)
}
func (onlyReads) GetDel(context.Context, string) (string, bool, error)               { panic(errWrote) }
func (onlyReads) Set(context.Context, string, string, time.Duration) error           { panic(errWrote) }
func (onlyReads) SetNX(context.Context, string, string, time.Duration) (bool, error) { panic(errWrote) }
func (onlyReads) Del(context.Context, string) error                                  { panic(errWrote) }
func (onlyReads) Incr(context.Context, string, time.Duration) (int64, error)         { panic(errWrote) }
func (onlyReads) Expire(context.Context, string, time.Duration) error                { panic(errWrote) }
func (onlyReads) SAdd(context.Context, string, ...string) error                      { panic(errWrote) }
func (onlyReads) SRem(context.Context, string, ...string) error                      { panic(errWrote) }

// trier is the service of the tries beside the gateway of a harness: a gateway of its own over the same
// catalogue, cache and settings, as the program has it.
type trier struct {
	*harness
	service *Tries
	router  http.Handler
	queue   *testkit.FakeQueue
	web     *testkit.FakeCache
	member  string
	token   string
}

func (h *harness) trier() *trier {
	h.t.Helper()
	c := h.g.Config
	reads := onlyReads{h.cache}
	meter, err := meterkeys.New(reads, c.Clock)
	require.NoError(h.t, err)
	meter.ProviderTime = h.meter.ProviderTime
	x := &trier{harness: h, queue: testkit.Queue(h.issuer.Tenant, testkit.Clock(time.Now())), member: ids.New("usr"),
		web: testkit.Cache(testkit.Clock(time.Now()))}
	c.Meter, c.Health, c.Cache, c.Queue = meter, health.New(reads, "huginn"), reads, x.queue
	c.Users = h.issuer.Verifier().Published // which remembers a record for a moment, each program its own
	x.service = &Tries{Gateway: New(c), BaseURL: h.heimdall.serve(h.t), Published: onlyReads{prefixed{h.cache.Client, ""}}}
	// The fake providers stand on loopback, which the harness dials and the program never does.
	x.service.Gateway.reach = func(context.Context, string, bool) error { return nil }
	rt := authz.NewRouter(authz.Deps{Limits: httpx.Limits{Product: "huginn", Cache: x.web, Clock: testkit.Clock(time.Now())}, BaseURL: h.issuer.Base,
		InstallState: func(context.Context) (string, error) { return "installed", nil }, Verifier: h.issuer.Verifier()})
	x.service.Register(rt)
	x.router = arrive.Within(arrive.Time, rt.Public())
	x.token = h.issuer.Token(h.t, map[string]any{"sub": x.member, "role": "tries-calls"})
	return x
}

func (x *trier) post(token, body string) (int, string, http.Header) {
	x.t.Helper()
	r := httptest.NewRequestWithContext(x.t.Context(), "POST", tryPath, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	x.router.ServeHTTP(w, r)
	apitest.Answer(x.t, "POST", tryPath, w.Code, w.Body.Bytes())
	return w.Code, w.Body.String(), w.Header()
}

type mayServe struct {
	Model      string `json:"model"`
	Provider   string `json:"provider"`
	Route      string `json:"route"`
	Credits    int64  `json:"estimated_credits"`
	First      bool   `json:"first"`
	BudgetFull bool   `json:"budget_full"`
}

// first is the candidate that would be asked first.
func (s said) first() (one mayServe) {
	for _, c := range s.Candidates {
		if c.First {
			if one.First {
				panic("two are the first")
			}
			one = c
		}
	}
	return one
}

// said is the answer of a try as its reader sees it.
type said struct {
	Version   int64    `json:"version"`
	Outcome   string   `json:"outcome"`
	DependsOn []string `json:"depends_on"`
	Error     *struct {
		Status  int             `json:"status"`
		Code    string          `json:"code"`
		Message string          `json:"message"`
		Details json.RawMessage `json:"details"`
	} `json:"error"`
	Steps []struct {
		Step   string `json:"step"`
		Result string `json:"result"`
	} `json:"steps"`
	Estimate *struct {
		Input   int64 `json:"input_tokens"`
		Output  int64 `json:"output_tokens"`
		Answers int64 `json:"answers"`
	} `json:"estimate"`
	Limits []struct {
		SubjectKind string  `json:"subject_kind"`
		RPM         *int64  `json:"rpm"`
		Stops       *string `json:"stops"`
	} `json:"limits"`
	Rules []struct {
		Rule    string `json:"rule"`
		Matched bool   `json:"matched"`
	} `json:"rules"`
	Rule *struct {
		ID   string          `json:"id"`
		Then json.RawMessage `json:"then"`
	} `json:"rule"`
	Name *struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"name"`
	Guards struct {
		Input []struct {
			Guard  string `json:"guard"`
			Action string `json:"action"`
			Result string `json:"result"`
			Found  []struct {
				Action   string `json:"action"`
				Detector string `json:"detector"`
				Reason   string `json:"reason"`
			} `json:"found"`
		} `json:"input"`
		Output []struct {
			Guard  string `json:"guard"`
			Action string `json:"action"`
		} `json:"output"`
	} `json:"guards"`
	QuestionChanged bool       `json:"question_changed"`
	Cache           string     `json:"cache"`
	Candidates      []mayServe `json:"candidates"`
	Ceilings        []struct {
		SubjectKind string `json:"subject_kind"`
		SubjectID   string `json:"subject_id"`
		Window      string `json:"window"`
		Limit       int64  `json:"limit_credits"`
		Settled     int64  `json:"settled"`
		Held        int64  `json:"held"`
		Stops       bool   `json:"stops"`
	} `json:"ceilings"`
}

func (x *trier) try(body string) (out said) {
	x.t.Helper()
	status, answer, _ := x.post(x.token, body)
	require.Equal(x.t, 200, status, answer)
	require.NoError(x.t, json.Unmarshal([]byte(answer), &out))
	return out
}

func (s said) last() string {
	if len(s.Steps) == 0 {
		return ""
	}
	return s.Steps[len(s.Steps)-1].Step
}

// asking is a try of a body at the door openai_chat. caller and more are JSON.
func asking(body, caller string, more ...string) string {
	return `{"door":"openai_chat","body":` + body + `,"caller":` + caller + strings.Join(append([]string{""}, more...), ",") + `}`
}

const anApp = `{"kind":"key"}`

func TestTry_Permission(t *testing.T) {
	h := newHarness(t, options{})
	x := h.trier()
	for _, role := range tryRights {
		status, body, _ := x.post(h.issuer.Token(t, map[string]any{"role": "tries-without-" + role}), asking(chat, anApp))
		assert.Equal(t, 403, status, "%s: %s", role, body)
	}
	for what, token := range map[string]string{
		"a key":               h.apiKey(t, nil, tryRights...),
		"a user's own key":    h.apiKey(t, map[string]any{"user": x.member}, tryRights...),
		"another application": h.issuer.AppToken(t, map[string]any{"sub": x.member, "role": "tries-calls"}, tryRights...),
	} {
		status, body, _ := x.post(token, asking(chat, anApp))
		assert.Equal(t, 403, status, "%s: %s", what, body)
	}
	status, _, _ := x.post("", asking(chat, anApp))
	assert.Equal(t, 401, status)
	assert.Empty(t, x.queue.Sent(""))
	status, body, head := x.post(x.token, asking(chat, anApp))
	assert.Equal(t, 200, status, body)
	assert.Equal(t, "private, no-store", head.Get("Cache-Control"))
}

// The record is out before anything is read, and says who looked at whom. It holds the name only when there is
// one, and nothing of the body, the headers or the tags.
func TestTry_RecordedFirst(t *testing.T) {
	h := newHarness(t, options{})
	x := h.trier()
	user := h.user(t, nil)
	x.try(asking(chat, `{"kind":"user","user":"`+user+`"}`, `"tags":{"team":"tagvalue"}`))
	x.try(asking(`{"model":"`+marker+`","messages":[{"role":"user","content":"secretword"}]}`, anApp, `"headers":{"odin-model":"wishedword"}`))
	sent := x.queue.Sent("")
	require.Len(t, sent, 2)
	assert.Equal(t, Tried, sent[0].Subject)
	assert.JSONEq(t, `{"kind":"user","user":"`+user+`","key":"","door":"openai_chat","name":"house"}`, string(sent[0].Data))
	assert.JSONEq(t, `{"kind":"key","user":"","key":"","door":"openai_chat","name":""}`, string(sent[1].Data))
	assert.Equal(t, "user", sent[0].Message.Actor.Kind)
	assert.Equal(t, x.member, sent[0].Message.Actor.ID)
}

func TestTry_QueueDown_NothingTried(t *testing.T) {
	h := newHarness(t, options{})
	x := h.trier()
	x.queue.SetDown(true)
	status, body, _ := x.post(x.token, asking(chat, `{"kind":"user","user":"`+h.user(t, nil)+`"}`))
	assert.Equal(t, 503, status, body)
	assert.Contains(t, body, "queue_unavailable")
	assert.NotContains(t, body, "outcome")
}

// A user who does not exist, whose record is of another form, or who was suspended answers alike, whatever else
// is asked, and the record of the try was made for each.
func TestTry_UserUnknown_404(t *testing.T) {
	h := newHarness(t, options{})
	x := h.trier()
	other := ids.New("usr")
	require.NoError(t, h.cache.Client.Set(t.Context(), testkit.UserEntry(other), `{"v":2,"tenant":"tnt_other","role":"owner"}`, 0))
	t.Cleanup(func() { assert.NoError(t, h.cache.Client.Del(context.Background(), testkit.UserEntry(other))) })
	var first string
	n := 0
	for _, user := range []string{ids.New("usr"), other} {
		for _, caller := range []string{`{"kind":"user","user":"` + user + `"}`, `{"kind":"user_key","user":"` + user + `"}`,
			`{"kind":"app","user":"` + user + `"}`, `{"kind":"key","user":"` + user + `"}`,
			`{"kind":"user","user":"` + user + `","as":{"role":"steers","groups":[]}}`} {
			r := httptest.NewRequest("POST", tryPath, strings.NewReader(asking(chat, caller)))
			r.Header.Set("Content-Type", "application/json")
			r = r.WithContext(credential.With(t.Context(), credential.Caller{Kind: credential.User, User: x.member, Role: "tries-calls"}))
			err := x.service.answer(httptest.NewRecorder(), r)
			require.Error(t, err)
			if first == "" {
				first = err.Error()
			}
			assert.Equal(t, first, err.Error())
			n++
			require.Len(t, x.queue.Sent(Tried), n)
		}
	}
	status, body, _ := x.post(x.token, asking(chat, `{"kind":"user","user":"`+other+`"}`))
	assert.Equal(t, 404, status)
	assert.Contains(t, body, `"not_found"`)
	assert.NotContains(t, body, other)
}

// What is published of a user decides, and is not shown.
func TestTry_UserFromRecord_NotShown(t *testing.T) {
	group := ids.New("grp")
	h := newHarness(t, options{visibleTo: `["` + group + `"]`, edit: func(rows *domain.Rows) {
		rows.Rules = []domain.Rule{ruled("rul_1", 10, `[{"field":"user.role","op":"eq","value":"steers"},{"field":"user.attr.plan","op":"eq","value":"goldplan"}]`, `{"use_policy":"cheapest"}`)}
	}})
	x := h.trier()
	in := h.user(t, map[string]any{"role": "steers", "groups": []string{group, zero}, "attrs": map[string]string{"plan": "goldplan"}})
	for _, kind := range []string{"user", "user_key"} {
		status, body, _ := x.post(x.token, asking(chat, `{"kind":"`+kind+`","user":"`+in+`"}`))
		require.Equal(t, 200, status, body)
		assert.Contains(t, body, `"outcome":"allowed"`)
		assert.Contains(t, body, `"id":"rul_1"`)
		for _, hidden := range []string{group, zero, "steers", "goldplan"} {
			assert.NotContains(t, body, hidden)
		}
	}
	got := x.try(asking(chat, `{"kind":"user","user":"`+h.user(t, nil)+`"}`))
	assert.Equal(t, "refused", got.Outcome)
	assert.Equal(t, "name_not_found", got.Error.Code)
	assert.Equal(t, "name", got.last())

	// as takes the place of the record, and a user who is only described is nobody's id.
	got = x.try(asking(chat, `{"kind":"user","as":{"role":"steers","groups":["`+group+`"],"attrs":{"plan":"goldplan"}}}`))
	assert.Equal(t, "allowed", got.Outcome)
	require.NotNil(t, got.Rule)
	assert.Equal(t, "rul_1", got.Rule.ID)
}

// A caller who would be stopped before the gateway is, with the same words.
func TestTry_CallerKinds(t *testing.T) {
	h := newHarness(t, options{visibleTo: `["` + zero + `"]`})
	x := h.trier()
	in := h.user(t, map[string]any{"role": "steers", "groups": []string{zero}})
	for caller, want := range map[string]string{
		`{"kind":"app","user":"` + in + `"}`:                               "allowed",
		`{"kind":"app","user":"` + in + `","scopes":["openid"]}`:           "forbidden",
		`{"kind":"user_key","user":"` + in + `"}`:                          "allowed",
		`{"kind":"user_key","user":"` + in + `","scopes":["muninn.user"]}`: "forbidden",
		// An installation key sees every name.
		`{"kind":"key"}`:                                              "allowed",
		`{"kind":"key","user":"` + in + `"}`:                          "allowed",
		`{"kind":"key","user":"` + in + `","scopes":["huginn.call"]}`: "forbidden",
	} {
		got := x.try(asking(chat, caller))
		if want == "allowed" {
			assert.Equal(t, "allowed", got.Outcome, caller)
			continue
		}
		assert.Equal(t, "refused", got.Outcome, caller)
		require.NotNil(t, got.Error, caller)
		assert.Equal(t, want, got.Error.Code, caller)
		assert.Equal(t, "access", got.last(), caller)
	}
	// The role of the user gives an application nothing; the user's own token has it.
	wish := `"headers":{"odin-provider":"beta"}`
	assert.Equal(t, "override_not_allowed", x.try(asking(chat, `{"kind":"app","user":"`+in+`"}`, wish)).Error.Code)
	got := x.try(asking(chat, `{"kind":"user","user":"`+in+`"}`, wish))
	require.Equal(t, "allowed", got.Outcome)
	assert.Equal(t, "prv_b", got.Candidates[0].Provider)
}

// The answer of an admin who asks why: every step in order, the chain, what is used and what would stop.
func TestTry_Answer(t *testing.T) {
	h := newHarness(t, options{budgetA: 5, edit: func(rows *domain.Rows) {
		rows.Rules = []domain.Rule{ruled("rul_no", 10, `[{"field":"name","op":"eq","value":"other"}]`, `{"refuse":"no"}`),
			ruled("rul_yes", 20, `[{"field":"tag.team","op":"eq","value":"red"}]`, `{"use_policy":"priority"}`)}
		rows.Guards = []domain.Guard{guarded("grd_1", 10, "input", "mask", "hold", emails), guarded("grd_2", 20, "input", "flag", "hold", `{"detector":"card"}`),
			guarded("grd_3", 30, "output", "refuse", "hold", emails)}
	}})
	x := h.trier()
	got := x.try(asking(`{"model":"house","max_tokens":10,"messages":[{"role":"user","content":"to `+marker+`"}]}`, anApp, `"tags":{"team":"red"}`))
	assert.Equal(t, "allowed", got.Outcome)
	assert.Nil(t, got.Error)
	assert.Empty(t, got.DependsOn)
	var steps []string
	for _, s := range got.Steps {
		assert.Equal(t, "passed", s.Result)
		steps = append(steps, s.Step)
	}
	assert.Equal(t, []string{"access", "read", "limits", "rules", "wishes", "name", "guards", "cache", "chain", "ceilings", "request"}, steps)
	require.Len(t, got.Rules, 2)
	assert.False(t, got.Rules[0].Matched)
	assert.Equal(t, "rul_yes", got.Rule.ID)
	assert.Equal(t, "nam_a", got.Name.ID)
	require.Len(t, got.Guards.Input, 2)
	assert.Equal(t, "masked", got.Guards.Input[0].Result)
	assert.Equal(t, "email", got.Guards.Input[0].Found[0].Detector)
	assert.Equal(t, "passed", got.Guards.Input[1].Result)
	require.Len(t, got.Guards.Output, 1)
	assert.Equal(t, "grd_3", got.Guards.Output[0].Guard)
	assert.True(t, got.QuestionChanged)
	require.Len(t, got.Candidates, 2)
	assert.True(t, got.Candidates[0].BudgetFull)
	assert.False(t, got.Candidates[0].First)
	assert.Equal(t, "rte_b", got.Candidates[1].Route)
	assert.True(t, got.Candidates[1].First)
	require.Len(t, got.Ceilings, 1)
	assert.Equal(t, "installation", got.Ceilings[0].SubjectKind)

	// A ceiling that would stop the call is named, with what is used of it.
	h = newHarness(t, options{limit: 3})
	got = h.trier().try(asking(chat, anApp))
	assert.Equal(t, "refused", got.Outcome)
	assert.Equal(t, "ceiling_reached", got.Error.Code)
	assert.Equal(t, 429, got.Error.Status)
	require.Len(t, got.Ceilings, 1)
	assert.True(t, got.Ceilings[0].Stops)
	assert.Equal(t, int64(3), got.Ceilings[0].Limit)
	assert.Equal(t, "ceilings", got.last())

	// Somebody who is only described has no id, and one who is named has.
	h = newHarness(t, options{edit: func(rows *domain.Rows) {
		rows.Ceilings = append(rows.Ceilings, domain.Ceiling{ID: "cel_u", SubjectKind: "user_default", Window: "day", Limit: 1000, WarnPercent: 80, Enabled: true})
	}})
	user := h.user(t, nil)
	for caller, want := range map[string]string{`{"kind":"user","as":{}}`: "", `{"kind":"user","user":"` + user + `"}`: user} {
		got = h.trier().try(asking(chat, caller))
		require.Len(t, got.Ceilings, 2)
		assert.Equal(t, "user", got.Ceilings[1].SubjectKind)
		assert.Equal(t, want, got.Ceilings[1].SubjectID)
	}
}

// A tenth of the calls of the policy "fastest" goes by priority. Where that could decide what the call gets, the
// answer is not sure.
func TestTry_Draw(t *testing.T) {
	fastest := options{policy: "fastest", limit: 10000}
	got := newHarness(t, fastest).trier().try(asking(chat, anApp))
	assert.Equal(t, "allowed", got.Outcome)
	assert.Equal(t, []string{"draw"}, got.DependsOn)

	// Without a next one the call has whom it drew, and nobody else.
	got = newHarness(t, fastest).trier().try(asking(chat, `{"kind":"key","scopes":["huginn.call","huginn.route.override"]}`,
		`"headers":{"Odin-No-Fallback":"1"}`))
	assert.Equal(t, "unknown", got.Outcome)
	assert.Equal(t, []string{"draw"}, got.DependsOn)

	// The ceiling has room for the one and not for the other.
	fastest.edit = func(rows *domain.Rows) {
		for i := range rows.Prices {
			if rows.Prices[i].ProviderID == "prv_b" {
				rows.Prices[i].Credits *= 1000
			}
		}
	}
	got = newHarness(t, fastest).trier().try(asking(chat, anApp))
	assert.Equal(t, "unknown", got.Outcome)
	assert.Equal(t, []string{"draw"}, got.DependsOn)
}

// A model guard is not asked, and the answer never says "allowed" where it could refuse. One whose name is gone
// needs no model: it does what it does in the call.
func TestTry_ModelGuard_NotRun(t *testing.T) {
	h := judged(t, options{}, onInput("refuse", "refuse"))
	x := h.trier()
	got := x.try(asking(chat, anApp))
	assert.Equal(t, "unknown", got.Outcome)
	assert.Equal(t, []string{"model_guard"}, got.DependsOn)
	require.Len(t, got.Guards.Input, 1)
	assert.Equal(t, "not_run", got.Guards.Input[0].Result)
	assert.Empty(t, h.a.Asked())
	assert.Empty(t, h.b.Asked())

	for _, onError := range []string{"refuse", "allow"} {
		h = judged(t, options{}, onInput("refuse", onError))
		h.publish(func(rows *domain.Rows) { rows.Names[1].Enabled = false })
		got = h.trier().try(asking(chat, anApp))
		if onError == "allow" {
			assert.Equal(t, "allowed", got.Outcome)
			continue
		}
		assert.Equal(t, "refused", got.Outcome)
		assert.Equal(t, "guard_refused", got.Error.Code)
	}
}

// With a cache of one user, a find would tell whether that user asked exactly this. So the answer is the same
// before and after they did.
func TestTry_CacheNotLookedAt(t *testing.T) {
	h := cachedName(t, "user", options{})
	user := h.user(t, nil)
	x := h.trier()
	body := asking(chat, `{"kind":"user_key","user":"`+user+`"}`)
	before := x.try(body)
	assert.Equal(t, "possible", before.Cache)
	assert.Equal(t, "allowed", before.Outcome)
	assert.Equal(t, []string{"cache"}, before.DependsOn)
	h.key = h.apiKey(t, map[string]any{"user": user}, "huginn.call")
	require.Equal(t, "miss", h.cacheOf(chat))
	h.g.calls.Wait()
	require.Equal(t, "hit", h.cacheOf(chat))
	h.g.calls.Wait()
	after := x.try(body)
	after.Ceilings = before.Ceilings // what was spent since
	assert.Equal(t, before, after)

	// An answer kept earlier costs nothing, so a full ceiling does not refuse for certain.
	h.publish(func(rows *domain.Rows) { rows.Ceilings[0].Limit = 1 })
	got := x.try(body)
	assert.Equal(t, "unknown", got.Outcome)
	assert.Equal(t, "ceiling_reached", got.Error.Code)
}

func TestTry_Bounds(t *testing.T) {
	h := newHarness(t, options{})
	x := h.trier()
	big := asking(`{"model":"house","messages":[{"role":"user","content":"`+strings.Repeat("a", 1<<20)+`"}]}`, anApp)
	status, body, _ := x.post(x.token, big)
	assert.Equal(t, 400, status)
	assert.Contains(t, body, "max_bytes")
	assert.Empty(t, x.queue.Sent(""))
	for i := 1; i < 20; i++ {
		x.try(asking(chat, anApp))
	}
	status, body, _ = x.post(x.token, asking(chat, anApp))
	assert.Equal(t, 429, status, body)

	x = h.trier()
	others := []string{ids.New("usr"), ids.New("usr"), ids.New("usr"), ids.New("usr")}
	for _, other := range others {
		require.True(t, x.service.places.Take(other))
	}
	status, body, _ = x.post(x.token, asking(chat, anApp))
	assert.Equal(t, 429, status, body)
	for _, other := range others {
		x.service.places.Give(other)
	}
	assert.Empty(t, x.queue.Sent(""))

	x.service.within = time.Nanosecond
	status, body, _ = x.post(x.token, asking(chat, anApp))
	assert.Equal(t, 503, status, body)
	assert.NotContains(t, body, "outcome")
	assert.Zero(t, x.service.places.Taken())

	// The body is waited for until a moment, which is taken away once it is there.
	x = h.trier()
	w := &timed{ResponseRecorder: httptest.NewRecorder()}
	r := httptest.NewRequestWithContext(t.Context(), "POST", tryPath, readBy(func([]byte) (int, error) {
		if len(w.until) == 0 {
			return 0, io.EOF
		}
		return 0, os.ErrDeadlineExceeded
	}))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer "+x.token)
	x.router.ServeHTTP(w, r)
	assert.Equal(t, 400, w.Code)
	if assert.Len(t, w.until, 1, "the time to read has an end, and keeps it when the body did not come") {
		assert.False(t, w.until[0].IsZero())
	}
	w = &timed{ResponseRecorder: httptest.NewRecorder()}
	r = httptest.NewRequestWithContext(t.Context(), "POST", tryPath, strings.NewReader(asking(chat, anApp)))
	r.Header = http.Header{"Content-Type": {"application/json"}, "Authorization": {"Bearer " + x.token}}
	x.router.ServeHTTP(w, r)
	assert.Equal(t, 200, w.Code)
	if assert.Len(t, w.until, 2) {
		assert.True(t, w.until[1].IsZero())
	}
}

type readBy func([]byte) (int, error)

func (f readBy) Read(b []byte) (int, error) { return f(b) }

// timed is a connection that notes until when a body may be read.
type timed struct {
	*httptest.ResponseRecorder
	until []time.Time
}

func (w *timed) SetReadDeadline(t time.Time) error {
	w.until = append(w.until, t)
	return nil
}

// ask is a try of a member past the count of tries a minute.
func (x *trier) ask(member string, body io.Reader) (*httptest.ResponseRecorder, error) {
	w := httptest.NewRecorder()
	return w, x.service.answer(w, httptest.NewRequestWithContext(credential.With(x.t.Context(),
		credential.Caller{Kind: credential.User, User: member, Role: "tries-calls"}), "POST", tryPath, body))
}

// Bodies that do not arrive keep nobody else out.
func TestTry_StalledBodies_TakeNoPlace(t *testing.T) {
	x := newHarness(t, options{}).trier()
	reading, end := make(chan struct{}), make(chan struct{})
	var stalled sync.WaitGroup
	for range places.AtOnce {
		stalled.Go(func() {
			begun := sync.OnceFunc(func() { reading <- struct{}{} })
			_, err := x.ask(ids.New("usr"), readBy(func([]byte) (int, error) {
				begun()
				<-end
				return 0, io.ErrUnexpectedEOF
			}))
			assert.ErrorContains(t, err, "invalid_request")
		})
	}
	for range places.AtOnce {
		<-reading
	}
	w, err := x.ask(ids.New("usr"), strings.NewReader(asking(chat, anApp)))
	assert.NoError(t, err)
	assert.Contains(t, w.Body.String(), `"outcome":"allowed"`)
	close(end)
	stalled.Wait()
}

// One member has at most half of the places, so that there is one for the next.
func TestTry_OneMember_LeavesPlaces(t *testing.T) {
	h := newHarness(t, options{})
	x := h.trier()
	named := h.user(t, nil)
	entered, end := make(chan struct{}), make(chan struct{})
	users := x.service.Gateway.Users
	x.service.Gateway.Users = func(ctx context.Context, id string) (credential.Published, bool, error) {
		entered <- struct{}{}
		<-end
		return users(ctx, id)
	}
	one, two := ids.New("usr"), ids.New("usr")
	var slow sync.WaitGroup
	for range 2 {
		slow.Go(func() {
			_, err := x.ask(one, strings.NewReader(asking(chat, `{"kind":"user","user":"`+named+`"}`)))
			assert.NoError(t, err)
		})
	}
	<-entered
	<-entered
	_, err := x.ask(one, strings.NewReader(asking(chat, anApp)))
	assert.ErrorContains(t, err, "rate_limited")
	_, err = x.ask(two, strings.NewReader(asking(chat, anApp)))
	assert.NoError(t, err)
	close(end)
	slow.Wait()
	_, err = x.ask(one, strings.NewReader(asking(chat, anApp)))
	assert.NoError(t, err)
}

// What a driver of a real provider refuses is told by its code. The place is named only in words of this
// program, whatever the caller wrote there.
func TestTry_RealDrivers_TellNoText(t *testing.T) {
	const word = "zq7 private words of a person"
	turn := `"messages":[{"role":"user","content":"hello"}]`
	for _, d := range []struct {
		name   string
		serves []string
		doors  map[string][]string
	}{
		{"openai", []string{"openai_chat", "openai_responses", "embeddings", "native", "anthropic_messages"}, map[string][]string{
			`"native","driver":"openai","path":"chat/completions"`: {turn + `,"` + word + `":1`, turn + `,"modalities":["` + word + `"]`},
		}},
		{"anthropic", []string{"openai_chat", "native", "anthropic_messages"}, map[string][]string{
			`"native","driver":"anthropic","path":"messages"`: {`"max_tokens":5,` + turn + `,"tools":[{"type":"` + word + `"}]`},
		}},
		{"gemini", []string{"openai_chat", "embeddings", "native"}, map[string][]string{
			`"native","driver":"gemini","path":"generateContent"`: {`"contents":[{"parts":[{"text":"a"}]}],"` + word + `":1`, `"contents":[{"parts":[{"text":"a"}]}],"tools":[{"` + word + `":{}}]`},
		}},
		{"minimax", []string{"openai_chat", "native", "anthropic_messages"}, nil},
	} {
		h := newHarness(t, options{driver: d.name, doors: d.serves, edit: func(rows *domain.Rows) {
			rows.Providers[1].Enabled = false
			rows.Providers[0].BaseURL = "https://provider.example"
		}})
		x := h.trier()
		doors := map[string][]string{
			`"openai_chat"`: {turn, turn + `,"` + word + `":1`, turn + `,"zq7_unknown":1`,
				`"messages":[{"role":"user","content":[{"type":"` + word + `","text":"a"}]}]`,
				`"messages":[{"role":"user","content":[{"type":"text","text":"a","` + word + `":1}]}]`,
				`"messages":[{"role":"` + word + `","content":"a"}]`,
				`"messages":[{"role":"system","content":[{"type":"` + word + `"}]},{"role":"user","content":"a"}]`,
				`"messages":[{"role":"user","content":"a","` + word + `":1}]`,
				turn + `,"tools":[{"type":"function","function":{"name":"f","` + word + `":1}}]`,
				turn + `,"response_format":{"type":"` + word + `"}`, turn + `,"tool_choice":"` + word + `"`},
			`"openai_responses"`: {`"input":"a"`, `"input":"a","` + word + `":1`, `"input":[{"type":"` + word + `"}]`},
			`"embeddings"`:       {`"input":"a"`, `"input":"a","` + word + `":1`, `"input":"a","encoding_format":"` + word + `"`},
			`"anthropic_messages"`: {`"max_tokens":5,` + turn, `"max_tokens":5,` + turn + `,"` + word + `":1`,
				`"max_tokens":5,"messages":[{"role":"user","content":[{"type":"` + word + `"}]}]`,
				`"max_tokens":5,` + turn + `,"system":[{"type":"` + word + `"}]`, `"max_tokens":5,` + turn + `,"tools":[{"type":"` + word + `"}]`,
				`"max_tokens":5,"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"t","content":[{"type":"` + word + `"}]}]}]`},
		}
		for door, bodies := range d.doors {
			doors[door] = bodies
		}
		reached, refused := 0, 0
		for door, bodies := range doors {
			for _, b := range bodies {
				w, err := x.ask(x.member, strings.NewReader(`{"door":`+door+`,"body":{"model":"house",`+b+`},"caller":{"kind":"key"}}`))
				require.NoError(t, err, "%s %s %s", d.name, door, b)
				apitest.Answer(t, "POST", tryPath, w.Code, w.Body.Bytes())
				assert.NotContains(t, w.Body.String(), "zq7", "%s %s %s", d.name, door, b)
				var got said
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
				if got.last() == "request" {
					reached++
				}
				if got.Error != nil {
					refused++
				}
			}
		}
		assert.Greater(t, reached, 2, d.name)
		assert.Greater(t, refused, 2, d.name)
	}
}

// Where the address of the first provider may not be reached, the call goes on to the next or fails. The try
// looks, dials nothing, and does not say "allowed".
func TestTry_AddressNotAllowed(t *testing.T) {
	for _, address := range []string{"http://10.1.2.3", "https://10.1.2.3", "https://127.0.0.1", "https://[::1]"} {
		h := newHarness(t, options{edit: func(rows *domain.Rows) {
			rows.Providers[0].BaseURL, rows.Providers[1].Enabled = address, false
		}})
		h.g.dial = dialer
		x := h.trier()
		x.service.Gateway.reach = New(Config{}).reach
		got := x.try(asking(chat, anApp))
		resp, _ := h.call(chat)
		assert.Equal(t, 502, resp.StatusCode, address)
		assert.Equal(t, "unknown", got.Outcome, address)
		assert.Equal(t, []string{"address"}, got.DependsOn, address)

		// Only a private address is a matter of the setting.
		x.service.Gateway.AllowPrivate = func() bool { return true }
		want := "unknown"
		if strings.Contains(address, "10.1") {
			want = "allowed"
		}
		assert.Equal(t, want, x.try(asking(chat, anApp)).Outcome, address)
	}

	// The next provider may be reached, or not have room: the draw between the two decides as well.
	h := newHarness(t, options{policy: "fastest", edit: func(rows *domain.Rows) { rows.Providers[1].BaseURL = "https://10.1.2.3" }})
	x := h.trier()
	x.service.Gateway.reach = func(ctx context.Context, address string, allow bool) error {
		if strings.HasPrefix(address, "https://10.") {
			return New(Config{}).reach(ctx, address, allow)
		}
		return nil
	}
	got := x.try(asking(chat, anApp))
	assert.Equal(t, "unknown", got.Outcome)
	assert.Equal(t, []string{"draw"}, got.DependsOn)
}

// The time of the guards is that of a call: a question they did not finish is refused in the same words.
func TestTry_GuardsOutOfTime(t *testing.T) {
	h := with(t, options{}, guarded("grd_1", 10, "input", "refuse", "hold", emails))
	x := h.trier()
	h.g.lookTime, x.service.Gateway.lookTime = 0, 0
	resp, body := h.call(chat)
	require.Equal(t, 400, resp.StatusCode)
	got := x.try(asking(chat, anApp))
	assert.Equal(t, "refused", got.Outcome)
	assert.Equal(t, "guard_refused", got.Error.Code)
	assert.JSONEq(t, `{"guard":"grd_1","reason":"not_in_time"}`, string(got.Error.Details))
	refusedLate(t, body)
}

// Whatever stands in the body or beside it, the try answers, and nothing of it is in the answer, the log or the
// queue.
func TestTry_HostileBody(t *testing.T) {
	var logs bytes.Buffer
	logx.Setup(&logs, "huginn", true)
	t.Cleanup(func() { logx.Setup(os.Stdout, "", false) })
	h := newHarness(t, options{edit: func(rows *domain.Rows) {
		judgeName(rows)
		rows.Guards = []domain.Guard{guarded("grd_1", 10, "input", "mask", "hold", emails+`,{"detector":"regex","patterns":["(a+)+b"]}`), onInput("refuse", "refuse")}
		rows.Names[0].CacheEnabled = true
	}})
	const word = "zq7hostile"
	deep := strings.Repeat("[", 5000) + strings.Repeat("]", 5000)
	bodies := []string{`null`, `5`, `[]`, `"` + word + `"`, `{}`, `{"model":null}`, `{"model":["` + word + `"]}`, `{"model":"` + word + `"}`,
		`{"model":"house"}`, `{"model":"house","messages":` + deep + `}`, `{"model":"house","messages":{"` + word + `":1}}`,
		`{"model":"house","messages":[null,5,"` + word + `",{"role":"` + word + `"}]}`,
		`{"model":"house","model":"other","messages":[]}`, `{"model":"house","` + word + `":{"` + word + `":[]}}`,
		`{"model":"house","max_tokens":-1,"n":99999999999999999999,"messages":[{"role":"user","content":[{"type":"text","text":"` + word + `"}]}]}`,
		`{"model":"house","max_tokens":9e300,"messages":[{"role":"user","content":"` + word + `"}]}`,
		`{"model":"house","stream":"` + word + `","tools":5,"messages":[{"role":"user","content":"` + word + strings.Repeat("a", 60000) + `"}]}`,
		`{"model":"house","contents":[{"parts":[{"inlineData":{"data":"` + word + `"}}]}],"input":[[["` + word + `"]]],"prompt":[1,2,[3]]}`,
		`{"model":"house","messages":[{"role":"user","content":"\ud800 ` + word + `\u0000"}]}`,
	}
	for _, door := range []string{`"openai_chat"`, `"openai_responses"`, `"embeddings"`, `"anthropic_messages"`,
		`"native","driver":"gemini","path":"generateContent"`, `"native","driver":"anthropic","path":"v1/messages"`,
		`"native","driver":"` + word + `","path":"../` + word + `"`, `"native","driver":"openai","path":"moderations"`} {
		x := h.trier() // with a fresh count of tries
		for _, b := range bodies {
			status, answer, _ := x.post(x.token, `{"door":`+door+`,"body":`+b+`,"caller":{"kind":"key"}}`)
			assert.Equal(t, 200, status, "%s %.80s: %s", door, b, answer)
			assert.NotContains(t, answer, word)
		}
		for _, s := range x.queue.Sent("") {
			assert.NotContains(t, string(s.Data), word)
		}
	}
	assert.NotContains(t, logs.String(), word)
	assert.NotContains(t, logs.String(), "panicked")
}

// The question, the tags and the headers are nowhere but in the try: not in the log, the event, an error or a key.
func TestTry_BodyNowhere(t *testing.T) {
	var logs bytes.Buffer
	logx.Setup(&logs, "huginn", true)
	t.Cleanup(func() { logx.Setup(os.Stdout, "", false) })
	for _, action := range []string{"mask", "refuse", "flag"} {
		h := with(t, options{}, guarded("grd_1", 10, "input", action, "hold", emails))
		x := h.trier()
		status, answer, _ := x.post(x.token, asking(`{"model":"house","messages":[{"role":"user","content":"to `+marker+`"}]}`, anApp, `"tags":{"team":"zq7tag"}`))
		require.Equal(t, 200, status)
		assert.NotContains(t, answer, "zq7")
		sent := x.queue.Sent("")
		require.Len(t, sent, 1)
		assert.NotContains(t, string(sent[0].Data), "zq7")
		for _, line := range h.keys() {
			assert.NotContains(t, line, "zq7")
		}
	}
	assert.NotContains(t, logs.String(), "zq7")
	assert.NotContains(t, logs.String(), "guard.fired", "a line of a guard counts a call")
}

// everything reads each key under the test's word with a fingerprint of what it holds and the moment it ends.
var everything = cache.NewScript(`local ks = redis.call('KEYS', ARGV[1]) table.sort(ks) local out = {}
for _, k in ipairs(ks) do
  local d = redis.call('DUMP', k)
  if d then out[#out + 1] = k .. ' ' .. redis.sha1hex(d) .. ' ' .. redis.call('PEXPIRETIME', k) end
end
return out`)

func (h *harness) keys() (out []string) {
	h.t.Helper()
	v, err := h.cache.Client.Run(h.t.Context(), everything, nil, h.cache.p+"*")
	require.NoError(h.t, err)
	for _, x := range v.([]any) {
		out = append(out, x.(string))
	}
	return out
}

// unchanged holds that nothing was written: every key there is was there before, as it was and with the same end.
// One that is gone may only have come to its end.
func unchanged(t *testing.T, before, after []string) {
	t.Helper()
	was := map[string]bool{}
	for _, line := range before {
		was[line] = true
	}
	for _, line := range after {
		require.True(t, was[line], "written or changed: %s", line)
		delete(was, line)
	}
	for line := range was {
		require.False(t, strings.HasSuffix(line, " -1"), "removed: %s", line)
	}
}

// Tries that end at each step, let through and refused, leave every key as it was, ask no provider, publish
// nothing but their record and hold nothing.
func TestTry_WritesNothing(t *testing.T) {
	one, zeroes := int64(1), int64(0)
	user := `{"kind":"user","as":{"role":"steers","groups":[]}}`
	for step, x := range map[string]struct {
		o       options
		edit    func(*domain.Rows)
		body    string
		caller  string
		more    string
		outcome string
	}{
		"access": {caller: `{"kind":"app","scopes":[],"as":{}}`, outcome: "refused"},
		"read":   {body: `{"messages":[]}`, outcome: "refused"},
		"limits": {edit: func(r *domain.Rows) { r.Limits = []domain.Limit{{SubjectKind: "installation", RPM: &zeroes}} }, outcome: "refused"},
		"rules":  {edit: func(r *domain.Rows) { r.Rules = []domain.Rule{ruled("rul_1", 1, `[]`, `{"refuse":"no"}`)} }, outcome: "refused"},
		"wishes": {more: `"headers":{"odin-policy":"none"}`, outcome: "refused"},
		"name":   {body: `{"model":"gone","messages":[]}`, outcome: "refused"},
		"guards": {edit: func(r *domain.Rows) {
			r.Guards = []domain.Guard{guarded("grd_1", 1, "input", "refuse", "hold", emails)}
		}, body: `{"model":"house","messages":[{"role":"user","content":"` + marker + `"}]}`, outcome: "refused"},
		"chain": {edit: func(r *domain.Rows) {
			r.Providers[0].RPM, r.Providers[1].RPM = &zeroes, &zeroes
			r.Names[0].CacheEnabled = true
		}, outcome: "unknown"},
		"price":    {o: options{noPrice: true}, outcome: "refused"},
		"ceilings": {o: options{limit: 1}, outcome: "refused"},
		"request": {edit: func(r *domain.Rows) {
			r.Models[0].Policy, r.Names[0].Policy = "split", "split"
			r.Providers[0].RPM = &one
			r.Names[0].CacheEnabled = true
		}, outcome: "allowed"},
	} {
		t.Run(step, func(t *testing.T) {
			h := newHarness(t, x.o)
			// Something of every kind is there before: counters, a health, a split, an open route that is due.
			h.a.Script(down)
			h.call(chat)
			for range 5 {
				_, err := h.g.Health.Report(t.Context(), "rte_a", health.Result{FirstByte: -1, Total: -1})
				require.NoError(t, err)
			}
			_, err := h.cache.Run(t.Context(), expire, []string{"huginn:route:{rte_a}"})
			require.NoError(t, err)
			h.g.calls.Wait()
			h.g.tracesUnderWay.Wait() // its trace is a message too
			if x.edit != nil {
				h.publish(x.edit)
			}
			if x.body == "" {
				x.body = chat
			}
			if x.caller == "" {
				x.caller = user
			}
			try := h.trier()
			before, asked, records, traces := h.keys(), len(h.a.Asked())+len(h.b.Asked()), len(h.queue.Sent("")), len(h.traces())
			require.NotEmpty(t, before)
			more := []string{}
			if x.more != "" {
				more = append(more, x.more)
			}
			for range 2 {
				got := try.try(asking(x.body, x.caller, more...))
				assert.Equal(t, x.outcome, got.Outcome)
				if step != "price" {
					assert.Equal(t, step, got.last())
				}
			}
			unchanged(t, before, h.keys())
			assert.Len(t, try.queue.Sent(""), 2)
			assert.Len(t, try.queue.Sent(Tried), 2)
			assert.Equal(t, asked, len(h.a.Asked())+len(h.b.Asked()))
			assert.Len(t, h.queue.Sent(""), records)
			assert.Len(t, h.traces(), traces)
			g := try.service.Gateway
			assert.Zero(t, g.Waiting())
			assert.Zero(t, g.bytes)
			assert.Empty(t, g.tickets)
			assert.Empty(t, g.refusals)
		})
	}
}

var (
	spoil = cache.NewScript("local d = redis.call('DUMP', KEYS[1]) redis.call('SET', KEYS[1], 'x') return d")
	mend  = cache.NewScript("return redis.call('RESTORE', KEYS[1], 0, ARGV[1], 'REPLACE')")
)

// A try that fails in the middle writes nothing either: each key that it could read is once of a kind that no
// script expects.
func TestTry_FailsInTheMiddle_WritesNothing(t *testing.T) {
	h := newHarness(t, options{budgetA: 1000, edit: func(rows *domain.Rows) {
		many := int64(1000)
		rows.Models[0].Policy, rows.Names[0].Policy = "split", "split"
		rows.Providers[0].RPM, rows.Providers[0].TPM = &many, &many
		rows.Limits = []domain.Limit{{SubjectKind: "installation", RPM: &many, TPM: &many, Concurrent: &many}}
	}})
	h.call(chat)
	h.g.calls.Wait()
	x := h.trier()
	failed := 0
	for _, line := range h.keys() {
		key := strings.Fields(line)[0]
		was, err := h.cache.Client.Run(t.Context(), spoil, []string{key})
		require.NoError(t, err)
		before := h.keys()
		w := httptest.NewRecorder()
		err = x.service.answer(w, httptest.NewRequestWithContext(credential.With(t.Context(),
			credential.Caller{Kind: credential.User, User: x.member, Role: "tries-calls"}), "POST", tryPath, strings.NewReader(asking(chat, anApp))))
		if err != nil || !strings.Contains(w.Body.String(), `"outcome":"allowed"`) {
			failed++
		}
		unchanged(t, before, h.keys())
		_, err = h.cache.Client.Run(t.Context(), mend, []string{key}, was)
		require.NoError(t, err)
	}
	assert.Greater(t, failed, 2)
}

// One open route that is due gets the next call. A try says so, and the turn is still there for the call.
func TestTry_TakesNoTurn(t *testing.T) {
	h := newHarness(t, options{})
	for range 5 {
		_, err := h.g.Health.Report(t.Context(), "rte_a", health.Result{FirstByte: -1, Total: -1})
		require.NoError(t, err)
	}
	x := h.trier()
	assert.Equal(t, "rte_b", x.try(asking(chat, anApp)).Candidates[0].Route)
	_, err := h.cache.Run(t.Context(), expire, []string{"huginn:route:{rte_a}"})
	require.NoError(t, err)
	for range 3 {
		assert.Equal(t, "rte_a", x.try(asking(chat, anApp)).Candidates[0].Route)
	}
	h.refresh()
	require.Equal(t, 200, h.status(t))
	assert.Len(t, h.a.Asked(), 1)
}
