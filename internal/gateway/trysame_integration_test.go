//go:build integration

package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"

	"github.com/iRavenIO/huginn/internal/apitest"
	"github.com/iRavenIO/huginn/internal/choose"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver/fake"
	"github.com/iRavenIO/huginn/internal/health"
)

// maker makes installations and calls.
type maker struct {
	*rand.Rand
	n   int
	now time.Time
}

func (m maker) one(in int) bool { return m.IntN(in) == 0 }

func pick[T any](m maker, list ...T) T { return list[m.IntN(len(list))] }

func (m maker) amount() *int64 {
	if m.one(3) {
		return nil
	}
	v := pick[int64](m, 0, 1, 2, 60, 5000, 5000, 1<<40, 1<<40, 1<<40)
	return &v
}

// person is who calls: what is published of a user and the key.
type person struct {
	user, key string
	fields    map[string]any
}

const secondGroup = "grp_01hbbbbbbbbbbbbbbbbbbbbbbb"

// inside is where a provider may not stand while odin.net.allow_private is off.
const inside = "https://10.1.2.3"

// installation gives the rows anything they may hold. The ids of what has a state are of this one alone.
func (m maker) installation(rows *domain.Rows, p person, loopback [2]string) {
	id := func(kind string, n int) string { return fmt.Sprintf("%s_%dx%d", kind, m.n, n) }
	doors := []string{"openai_chat", "openai_responses", "embeddings", "native", "anthropic_messages"}
	for i := range rows.Providers {
		x := &rows.Providers[i]
		if x.BaseURL = loopback[i]; m.one(15) {
			x.BaseURL = inside
		}
		x.RPM, x.TPM, x.BudgetCredit, x.BudgetWindow, x.Enabled = nil, nil, nil, nil, !m.one(12)
		if m.one(4) {
			x.RPM, x.TPM = m.amount(), m.amount()
		}
		if m.one(4) {
			window := "day"
			x.BudgetCredit, x.BudgetWindow = m.amount(), &window
			if x.BudgetCredit == nil {
				x.BudgetWindow = nil
			}
		}
	}
	rows.Prices = nil
	for i, upstream := range []string{"up-alpha", "up-beta"} {
		for _, unit := range []string{"input_token", "output_token"} {
			if unit == "input_token" || !m.one(10) {
				rows.Prices = append(rows.Prices, domain.Price{ID: ids.New("prc"), ProviderID: rows.Providers[i].ID, UpstreamModel: upstream,
					Unit: unit, Credits: 1 + m.Int64N(4), Per: 1})
				if m.one(4) { // a question of so many tokens costs more, or less
					rows.Prices = append(rows.Prices, domain.Price{ID: ids.New("prc"), ProviderID: rows.Providers[i].ID, UpstreamModel: upstream,
						Unit: unit, Credits: 1 + m.Int64N(200), Per: 1, TierFrom: pick[int64](m, 5, 20, 40)})
				}
			}
		}
	}
	rows.Models, rows.Routes, rows.Names = nil, nil, nil
	for n, slug := range []string{"the-model", "the-other", "the-judge"} {
		x := domain.Model{ID: id("mdl", n), Slug: slug, Doors: doors, ContextTokens: 1000000, OutputTokens: pick[int64](m, 0, 20, 1000),
			Policy: pick(m, choose.Policies...), WeightsVersion: int64(m.n), Retries: m.Int64N(2), Enabled: n == 2 || !m.one(12)}
		if n < 2 && m.one(4) {
			x.Doors = []string{pick(m, doors...)}
		}
		rows.Models = append(rows.Models, x)
		side := m.IntN(2)
		for r := range 1 + m.IntN(3) {
			at := (side + r) % 2
			rows.Routes = append(rows.Routes, domain.Route{ID: fmt.Sprintf("%s_%d", id("rte", n), r), ModelID: x.ID,
				ProviderID: rows.Providers[at].ID, UpstreamModel: []string{"up-alpha", "up-beta"}[at], Priority: m.Int64N(3),
				Weight: m.Int64N(3), Enabled: !m.one(10)})
		}
	}
	for n, name := range []string{"house", "other", "judge"} {
		x := domain.Name{ID: id("nam", n), Name: name, Policy: pick(m, choose.Policies...), WeightsVersion: int64(m.n), Enabled: !m.one(12),
			VisibleTo:    json.RawMessage(pick(m, `"all"`, `"all"`, `["`+grp+`"]`, `["`+grp+`","`+secondGroup+`"]`)),
			CacheEnabled: m.one(3), CacheTTL: 60, CacheScope: pick(m, "user", "shared")}
		x.Models = []domain.NameModel{{Model: id("mdl", n), Priority: m.Int64N(3), Weight: m.Int64N(3)}}
		if n < 2 && m.one(2) {
			x.Models = append(x.Models, domain.NameModel{Model: id("mdl", 1-n), Priority: m.Int64N(3), Weight: 1})
		}
		rows.Names = append(rows.Names, x)
	}

	rows.Rules = nil
	for n := range m.IntN(4) {
		when := pick(m, `{"field":"name","op":"in","value":["house","other"]}`, `{"field":"name","op":"eq","value":"other"}`, `{"field":"caller","op":"eq","value":"user_key"}`,
			`{"field":"caller","op":"eq","value":"key"}`, `{"field":"user.role","op":"eq","value":"steers"}`, `{"field":"user.groups","op":"in","value":["`+grp+`"]}`,
			`{"field":"user.attr.plan","op":"eq","value":"gold"}`, `{"field":"stream","op":"eq","value":true}`, `{"field":"has_tools","op":"eq","value":true}`,
			`{"field":"input_tokens","op":"gt","value":10}`, `{"field":"tag.team","op":"eq","value":"red"}`, `{"field":"user.role","op":"exists","value":true}`,
			`{"field":"door","op":"eq","value":"openai_chat"}`)
		then := pick(m, `{"refuse":"no"}`, `{"use_name":"other"}`, `{"use_name":"the-other"}`, `{"use_policy":"cheapest"}`, `{"use_policy":"split"}`, `{"use_policy":"priority"}`)
		rows.Rules = append(rows.Rules, ruled(id("rul", n), int64(n), "["+when+"]", then))
	}

	rows.Guards = nil
	for n := range m.IntN(4) {
		g := guarded(id("grd", n), int64(n), pick(m, "input", "input", "output"), pick(m, "refuse", "mask", "flag"), "hold",
			pick(m, emails, `{"detector":"regex","patterns":["x+y|x"]}`, emails+`,{"detector":"words","words":["please"]}`))
		if m.one(3) {
			g.Names = []string{pick(m, rows.Names[0].ID, rows.Names[1].ID)}
		}
		if m.one(8) {
			g.Kind = "of a newer program"
		}
		if m.one(5) {
			g = modelGuard(g.ID, g.Position, "input", pick(m, "refuse", "flag"), "hold", pick(m, "refuse", "allow"), pick(m, "last_user_message", "all_messages"))
		}
		rows.Guards = append(rows.Guards, g)
	}

	rows.Ceilings = []domain.Ceiling{{ID: "cel_a", SubjectKind: "installation", Window: "month", Limit: 1 << 45, WarnPercent: 80, Enabled: true}}
	for n, kind := range []string{"group", "user", "user_default", "key", "key_default"} {
		if !m.one(4) {
			continue
		}
		limit := m.amount()
		if limit == nil {
			continue
		}
		subject := map[string]string{"group": grp, "user": p.user, "key": p.key}[kind]
		x := domain.Ceiling{ID: id("cel", n), SubjectKind: kind, SubjectID: subject,
			Window: pick(m, "day", "week", "month"), Limit: *limit, WarnPercent: 80, Enabled: !m.one(5)}
		if m.one(2) { // raised until a time, which may be over
			raised, until := x.Limit+pick[int64](m, 1, 5000, 1<<30), m.now.Add(pick(m, -time.Hour, time.Hour, time.Hour))
			x.RaisedCredit, x.RaisedUntil = &raised, &until
		}
		rows.Ceilings = append(rows.Ceilings, x)
	}
	rows.Limits = nil
	for n, kind := range []string{"installation", "user", "user_default", "key", "key_default"} {
		if m.one(8) {
			subject := map[string]string{"user": p.user, "key": p.key}[kind]
			rows.Limits = append(rows.Limits, domain.Limit{ID: id("lim", n), SubjectKind: kind, SubjectID: subject, RPM: m.amount(), TPM: m.amount(), Concurrent: m.amount()})
		}
	}
}

// open takes away what stops most calls on their way, so that a provider that fails is asked. Prices, policies,
// budgets, ceilings and the health of the routes stay.
func (m maker) open(rows *domain.Rows, loopback [2]string) {
	rows.Rules, rows.Guards, rows.Limits = nil, nil, nil
	for i := range rows.Providers {
		rows.Providers[i].Enabled, rows.Providers[i].BaseURL = true, loopback[i]
	}
	for i := range rows.Models {
		rows.Models[i].Enabled, rows.Models[i].Doors = true, []string{"openai_chat"}
	}
	for i := range rows.Routes {
		rows.Routes[i].Enabled, rows.Routes[i].Weight = true, max(rows.Routes[i].Weight, 1)
	}
	for i := range rows.Names {
		rows.Names[i].Enabled, rows.Names[i].VisibleTo = true, json.RawMessage(`"all"`)
	}
}

// question is one call as it is sent for real and as it is tried.
type question struct {
	door, driver, path, url, body string
	header                        map[string]string
	tags                          map[string]string
}

func (m maker) question() question {
	word := pick(m, "hello", "to "+marker+" please", "to "+marker+" please", "xxxy", strings.Repeat("long ", 40))
	name := pick(m, "house", "house", "house", "house", "house", "other", "other", "the-model", "the-other", "gone")
	members := []string{`"model":"` + name + `"`}
	if m.one(3) {
		members = append(members, `"stream":`+pick(m, "true", "true", "false"))
	}
	q := question{header: map[string]string{}, tags: map[string]string{}}
	most := pick(m, "", `10`, `1`)
	if m.one(8) {
		most = pick(m, `4000000000000000`, `-1`, `"many"`)
	}
	switch q.door = pick(m, "openai_chat", "openai_chat", "openai_chat", "openai_responses", "embeddings", "anthropic_messages", "native"); q.door {
	case "openai_chat":
		q.url = path
		members = append(members, `"messages":[{"role":"system","content":"be kind"},{"role":"user","content":"`+word+`"}]`)
		if m.one(6) {
			members = append(members, `"tools":[{"type":"function","function":{"name":"f","parameters":{}}}]`)
		}
		if m.one(8) {
			members = append(members, `"n":`+pick(m, "2", "0", "100000"))
		}
		if most != "" {
			members = append(members, `"max_tokens":`+most)
		}
	case "openai_responses":
		q.url = "/huginn/v1/responses"
		members = append(members, `"input":`+pick(m, `"`+word+`"`, `[{"role":"user","content":"`+word+`"}]`))
	case "embeddings":
		q.url = "/huginn/v1/embeddings"
		members = append(members, `"input":`+pick(m, `"`+word+`"`, `"`+word+`"`, `["`+word+`","b"]`, `["`+word+`","b"]`, `7`))
	case "anthropic_messages":
		q.url = "/huginn/v1/messages"
		if most == "" {
			most = "20"
		}
		members = append(members, `"max_tokens":`+most, `"messages":[{"role":"user","content":"`+word+`"}]`)
	case "native":
		q.driver, q.path = "fake", pick(m, "completions", "completions", "completions", "moderations", "moderations", "batches")
		q.url = "/huginn/p/fake/" + q.path
		members = append(members, pick(m, `"prompt"`, `"input"`)+`:"`+word+`"`)
	}
	m.Shuffle(len(members), func(i, j int) { members[i], members[j] = members[j], members[i] })
	q.body = "{" + strings.Join(members, ", ") + "}"
	if m.one(25) {
		q.body = pick(m, `[]`, `{"messages":[]}`, `{"model":7}`, `{"model":"house"}`)
	}
	if m.one(4) {
		q.tags["team"] = pick(m, "red", "blue")
	}
	if m.one(5) {
		k := pick(m, "Odin-Policy", "Odin-Model", "Odin-Provider", "Odin-No-Fallback", "Odin-Cache")
		q.header[k] = map[string]string{"Odin-Policy": pick(m, "cheapest", "split", "none"), "Odin-Model": pick(m, "the-model", "the-other", "gone"),
			"Odin-Provider": pick(m, "alpha", "beta", "gone"), "Odin-No-Fallback": pick(m, "1", "0"), "Odin-Cache": "no-store"}[k]
	}
	return q
}

// now is a try past the count of tries a minute.
func (x *trier) now(body string) (out said) {
	x.t.Helper()
	r := httptest.NewRequestWithContext(credential.With(x.t.Context(), credential.Caller{Kind: credential.User, User: x.member, Role: "tries-calls"}),
		"POST", tryPath, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+x.token)
	w := httptest.NewRecorder()
	require.NoError(x.t, x.service.answer(w, r), body)
	apitest.Answer(x.t, "POST", tryPath, w.Code, w.Body.Bytes())
	require.NoError(x.t, json.Unmarshal(w.Body.Bytes(), &out))
	return out
}

// answersAll is a provider that answers whatever it is asked, in the shape of the path.
func answersAll(a fake.Asked) fake.Answer {
	var asked struct {
		Stream bool `json:"stream"`
	}
	_ = json.Unmarshal(a.Body, &asked)
	switch {
	case bytes.Contains(a.Body, []byte("judge it")):
		return says(passes)
	case strings.HasSuffix(a.Path, "embeddings"):
		return fake.Answer{Body: `{"data":[{"embedding":[1]}],"usage":{"prompt_tokens":1}}`}
	case strings.HasSuffix(a.Path, "responses") && asked.Stream:
		return fake.Answer{Events: []string{`{"type":"response.completed","response":{"status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}}}`}}
	case strings.HasSuffix(a.Path, "responses"):
		return fake.Answer{Body: `{"status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}}`}
	case strings.HasSuffix(a.Path, "moderations"):
		return fake.Answer{Body: `{"results":[]}`}
	case asked.Stream:
		return fake.Answer{Events: append([]string{`{"model":"up","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}`}, usageTail...)}
	}
	return fake.Answer{Body: ok}
}

// What a try says is what the gateway then does with the same call: whether it is refused, with which status,
// code and details, by which rule, whether a mask changed the question, and which route is asked first. And it
// leaves every key of the cache as it was, each with its end, whether the call passes or is refused.
//
// "allowed" is about the way to the first provider. One that fails is asked first all the same, and the next one
// after it. The gateway reads the health of the routes before the try and not again before the call, as it does
// every second.
//
// What it cannot make: pictures, sound and files; the drivers of real providers (TestTry_RealDrivers_TellNoText
// reaches them); a provider that is slow or breaks off; other calls between the try and the call, or a view of the
// health that is older than the try's; and the tenth of the calls that "fastest" orders by priority, where only
// the outcome is compared.
func TestTry_SameAsGateway(t *testing.T) {
	clk := testkit.Clock(time.Date(2026, 3, 11, 12, 0, 0, 0, time.UTC))
	h := newHarness(t, options{clock: clk, web: testkit.Cache(testkit.Clock(time.Now()))})
	h.meter.ProviderTime = clk.Now
	loopback := h.g.dial
	h.g.dial = func(allow, plain bool) dialFunc {
		return func(ctx context.Context, network, address string) (net.Conn, error) {
			if strings.HasPrefix(address, strings.TrimPrefix(inside, "https://")) {
				return dialer(allow, plain)(ctx, network, address)
			}
			return loopback(allow, plain)(ctx, network, address)
		}
	}
	x := h.trier()
	judge := New(Config{}).reach
	x.service.Gateway.reach = func(ctx context.Context, address string, allow bool) error {
		if strings.HasPrefix(address, inside) {
			return judge(ctx, address, allow)
		}
		return nil
	}
	m := maker{Rand: rand.New(rand.NewPCG(30, 31))}
	outcomes, codes, made := map[string]int{}, map[string]int{}, map[string]int{}
	for m.n = range 800 {
		clk.Add(time.Duration(m.IntN(25)) * time.Second)
		m.now = clk.Now()
		failing := ""
		for i, s := range []*fake.Server{h.a, h.b} {
			s.Otherwise(answersAll)
			if failing == "" && m.one(4) {
				failing = []string{"prv_a", "prv_b"}[i]
				status := pick(m, 400, 401, 401, 429, 429, 500, 503)
				s.Otherwise(func(fake.Asked) fake.Answer { return fake.Answer{Status: status, Body: `{"error":{"message":"no"}}`} })
			}
		}
		kind := pick(m, "user", "user", "app", "user_key", "user_key", "key", "key")
		p := person{fields: map[string]any{"role": pick(m, "steers", "steers-some", "reader"), "groups": pick(m, []string{}, []string{grp}, []string{grp, secondGroup})}}
		if m.one(2) {
			p.fields["attrs"] = map[string]string{"plan": pick(m, "gold", "tin")}
		}
		acting := kind != "key" || m.one(2)
		if acting {
			p.user = h.user(t, p.fields)
		} else {
			p.user = ids.New("usr") // only for the rows
		}
		scopes := []string{"huginn.call"}
		switch {
		case m.one(15):
			scopes = []string{"openid"}
		case kind == "key" && acting && !m.one(10):
			scopes = append(scopes, "act_for_user")
		case (kind == "user_key" || kind == "key") && m.one(4):
			scopes = append(scopes, override)
			if m.one(2) {
				scopes = append(scopes, anyModel)
			}
		}
		claims := map[string]any{"sub": p.user}
		for k, v := range p.fields {
			claims[k] = v
		}
		caller := map[string]any{"kind": kind}
		var token string
		var header []string
		switch kind {
		case "user":
			token = h.issuer.Token(t, claims)
		case "app":
			token = h.issuer.AppToken(t, claims, scopes...)
		case "user_key":
			token = h.apiKey(t, map[string]any{"user": p.user, "groups": p.fields["groups"]}, scopes...)
		case "key":
			token = h.apiKey(t, nil, scopes...)
			if acting {
				header = append(header, "Odin-User", p.user)
			}
		}
		if acting {
			caller["user"] = p.user
		}
		p.key = ids.New("key")
		if strings.HasPrefix(token, "odk_") {
			p.key = "key_" + token[4:30]
			caller["key"] = p.key
		}
		if kind != "user" {
			caller["scopes"] = scopes
		}

		// `as` describes who calls. Beside a user's name it stands in the place of the record, which says something
		// else while the try runs. Without one it is somebody who used nothing, so there is no second round.
		rounds, decoy, known := 1+m.IntN(2), acting && m.one(3), p
		if decoy {
			made["as"]++
			caller["as"] = p.fields
			if kind != "key" && m.one(2) {
				// A key belongs to somebody, so without a user there is none to name.
				delete(caller, "user")
				delete(caller, "key")
				known.user, known.key, rounds = ids.New("usr"), ids.New("key"), 1
			}
		}

		open := failing != "" && !m.one(4)
		h.publish(func(rows *domain.Rows) {
			m.installation(rows, known, [2]string{h.a.URL, h.b.URL})
			if open {
				m.open(rows, [2]string{h.a.URL, h.b.URL})
			}
		})
		index := h.g.Catalogue()
		require.EqualValues(t, m.n+2, index.Catalogue.Version, "the catalogue was refused")
		var routes []string
		for _, y := range index.Catalogue.Models {
			for _, r := range y.Routes {
				routes = append(routes, r.ID)
				if m.one(8) {
					for range 5 {
						_, err := h.g.Health.Report(t.Context(), r.ID, health.Result{FirstByte: -1, Total: -1})
						require.NoError(t, err)
					}
					if m.one(2) {
						_, err := h.cache.Run(t.Context(), expire, []string{"huginn:route:{" + r.ID + "}"})
						require.NoError(t, err)
					}
				} else if m.one(3) {
					took := time.Duration(1+m.IntN(500)) * time.Millisecond
					_, err := h.g.Health.Report(t.Context(), r.ID, health.Result{OK: true, FirstByte: took, Total: took})
					require.NoError(t, err)
				}
			}
		}

		q := m.question()
		if open {
			q = question{door: "openai_chat", url: path, body: `{"model":"house","max_tokens":10,"messages":[{"role":"user","content":"hello"}]}`}
		}
		for k, v := range q.header {
			header = append(header, k, v)
		}
		for k, v := range q.tags {
			header = append(header, "odin-tag-"+k, v)
		}
		ask := map[string]any{"door": q.door, "body": json.RawMessage(q.body), "caller": caller, "headers": q.header, "tags": q.tags}
		if q.door == "native" {
			ask["driver"], ask["path"] = q.driver, q.path
		}
		// json.Marshal would take the spaces out of the body, which the gateway counts.
		asked := strings.Replace(string(asJSON(t, ask)), string(compact(t, q.body)), q.body, 1)

		for round := range rounds {
			what := fmt.Sprintf("case %d.%d: %s %v failing %q %s", m.n, round, asJSON(t, caller), q, failing, asJSON(t, index.Catalogue))
			require.NoError(t, h.g.Health.Refresh(t.Context(), routes))
			before := h.keys()
			if decoy {
				h.issuer.User(t, p.user, map[string]any{"role": "reader", "groups": []string{grp, secondGroup}, "attrs": map[string]string{"plan": "decoy"}})
			}
			got := x.now(asked)
			if decoy {
				h.issuer.User(t, p.user, p.fields)
			}
			unchanged(t, before, h.keys())

			seen, asks := len(h.records()), [2]int{len(h.a.Asked()), len(h.b.Asked())}
			resp := h.request(t.Context(), token, q.url, q.body, header...)
			body := read(t, resp)
			h.g.calls.Wait()
			h.g.tracesUnderWay.Wait()
			row := map[string]any{}
			for _, r := range h.records()[seen:] {
				if r["door"] != "guard" {
					row = r
				}
			}

			outcomes[got.Outcome]++
			hit := resp.Header.Get("Odin-Cache") == "hit"
			if hit {
				require.Equal(t, "possible", got.Cache, what)
			}
			rule := ""
			if got.Rule != nil {
				rule = got.Rule.ID
			}
			require.Equal(t, resp.Header.Get("Odin-Rule"), rule, what)
			switch got.Outcome {
			case "allowed":
				require.Nil(t, got.Error, what)
				if first := got.first(); failing == "" || hit {
					require.Equal(t, 200, resp.StatusCode, "%s: %s", what, body)
				} else if first.Provider == failing && !slices.Contains(got.DependsOn, "draw") {
					server, before := h.a, asks[0]
					if failing == "prv_b" {
						server, before = h.b, asks[1]
					}
					require.Greater(t, len(server.Asked()), before, what)
					made["first fails"]++
					if resp.StatusCode == 200 {
						made["next serves"]++
						require.True(t, slices.ContainsFunc(got.Candidates, func(c mayServe) bool { return c.Route == row["route"] && !c.First }), what)
					}
				}
			case "refused":
				require.NotEqual(t, 200, resp.StatusCode, "%s: %s", what, body)
				if len(got.DependsOn) == 0 || slices.Equal(got.DependsOn, []string{"cache"}) {
					require.Equal(t, resp.StatusCode, got.Error.Status, "%s: %s", what, body)
					var e struct {
						Error struct {
							Details json.RawMessage `json:"details"`
						} `json:"error"`
					}
					require.NoError(t, json.Unmarshal([]byte(body), &e), what)
					require.Contains(t, body, got.Error.Code, what)
					if len(e.Error.Details) > 0 && string(e.Error.Details) != "null" && string(e.Error.Details) != "{}" {
						require.JSONEq(t, string(e.Error.Details), string(got.Error.Details), what)
					}
					codes[got.Error.Code]++
				}
			case "unknown":
				require.NotEmpty(t, got.DependsOn, what)
				if resp.StatusCode != 200 && !slices.Contains(got.DependsOn, "model_guard") {
					codes["unknown"]++
				}
			default:
				require.Fail(t, "no outcome", what)
			}
			if slices.Contains(got.DependsOn, "address") {
				made["address"]++
			}
			if resp.StatusCode != http.StatusOK || hit || slices.Contains(got.DependsOn, "draw") || slices.Contains(got.DependsOn, "address") {
				continue
			}
			c := got.first()
			require.NotEmpty(t, c.Route, what)
			if c.Provider == failing {
				continue
			}
			require.Equal(t, []any{c.Model, c.Provider, c.Route}, []any{row["model"], row["provider"], row["route"]}, what)
			// The provider got the question as the masks left it.
			sent := append(h.a.Asked()[asks[0]:], h.b.Asked()[asks[1]:]...)
			sent = slices.DeleteFunc(sent, func(a fake.Asked) bool { return bytes.Contains(a.Body, []byte("judge it")) })
			require.Len(t, sent, 1, what)
			if strings.Contains(q.body, marker) && !got.QuestionChanged {
				require.Contains(t, string(sent[0].Body), marker, what)
			}
			if got.QuestionChanged {
				codes["masked"]++
				require.NotContains(t, string(sent[0].Body), `"`+wordOf(q.body)+`"`, what)
			}
		}
	}
	t.Log(outcomes, codes, made)
	for _, what := range []string{"as", "first fails", "next serves", "address"} {
		assert.Greater(t, made[what], 5, what)
	}
	for _, o := range []string{"allowed", "refused", "unknown"} {
		assert.Greater(t, outcomes[o], 20, o)
	}
	for _, c := range []string{"forbidden", "invalid_request", "rate_limited", "rule_refused", "override_not_allowed", "name_not_found",
		"guard_refused", "model_unavailable", "ceiling_reached", "masked"} {
		assert.NotZero(t, codes[c], c)
	}
}

// wordOf is the text that the generated question asks with.
func wordOf(body string) string {
	for _, w := range []string{"to " + marker + " please", "xxxy"} {
		if strings.Contains(body, w) {
			return w
		}
	}
	return "\x00"
}

func asJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return b
}

func compact(t *testing.T, body string) []byte {
	t.Helper()
	var b bytes.Buffer
	require.NoError(t, json.Compact(&b, []byte(body)))
	return b.Bytes()
}
