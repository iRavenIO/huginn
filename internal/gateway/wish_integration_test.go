//go:build integration

package gateway

import (
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/authz"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver/fake"
)

// The roles of the program are registered by package app, which these tests do not import.
func init() { authz.RegisterRole("developer", override, anyModel) }

// send makes a chat call with a key or token and one header.
func (h *harness) send(key, body string, header ...string) (int, string) {
	h.t.Helper()
	resp := h.request(h.t.Context(), key, path, body, header...)
	return resp.StatusCode, read(h.t, resp)
}

func (h *harness) overKey(scopes ...string) string {
	return h.apiKey(h.t, nil, append([]string{"huginn.call", "huginn.route.override"}, scopes...)...)
}

var oneOfEach = [][2]string{{"odin-policy", "priority"}, {"odin-model", "the-model"}, {"odin-provider", "beta"}, {"odin-no-fallback", "1"}}

func TestWish_WithoutRight_403(t *testing.T) {
	h := newHarness(t, options{})
	const user = "usr_01haaaaaaaaaaaaaaaaaaaaaaa"
	for who, credential := range map[string]string{
		"key":     h.key,
		"own key": h.apiKey(t, map[string]any{"user": user}, "huginn.call"),
		"reader":  h.issuer.Token(t, map[string]any{"role": "reader"}),
		"app":     h.issuer.AppToken(t, map[string]any{"role": "developer"}, "huginn.call"),
	} {
		for _, w := range oneOfEach {
			status, body := h.send(credential, chat, w[0], w[1])
			assert.Equal(t, 403, status, "%s %s %s", who, w[0], body)
			assert.Contains(t, body, "override_not_allowed", who)
		}
	}
	assert.Empty(t, h.a.Asked())
	assert.Empty(t, h.b.Asked())
	h.once(0)
	// An empty header is one that was not sent, and a member holds the right by role.
	status, body := h.send(h.key, chat, "odin-model", "", "odin-policy", "", "odin-provider", "", "odin-no-fallback", "")
	assert.Equal(t, 200, status, body)
	status, body = h.send(h.issuer.Token(t, map[string]any{"role": "developer"}), chat, "odin-provider", "beta")
	assert.Equal(t, 200, status, body)
	assert.Len(t, h.b.Asked(), 1)
}

func TestWish_Policy(t *testing.T) {
	h := newHarness(t, options{policy: "priority", edit: func(rows *domain.Rows) {
		for i := range rows.Prices {
			if rows.Prices[i].ProviderID == "prv_b" {
				rows.Prices[i].Credits = 0
			}
		}
	}})
	status, body := h.send(h.overKey(), chat, "odin-policy", "cheapest")
	require.Equal(t, 200, status, body)
	assert.Len(t, h.b.Asked(), 1)
	status, body = h.send(h.overKey(), chat, "odin-policy", "random")
	assert.Equal(t, 400, status, body)
	assert.Contains(t, body, `"field":"odin-policy"`)
}

func TestWish_Model(t *testing.T) {
	h := newHarness(t, options{edit: func(rows *domain.Rows) {
		secondName(rows)
		rows.Names[0].Models = append(rows.Names[0].Models, domain.NameModel{Model: "mdl_b", Priority: 2, Weight: 1})
	}})
	key := h.overKey()
	status, body := h.send(key, chat, "odin-model", "the-other")
	require.Equal(t, 200, status, body)
	assert.Empty(t, h.a.Asked())
	assert.Len(t, h.b.Asked(), 1)
	assert.Contains(t, body, `"model":"house"`)
}

func TestAnyModel_NeedsSecondScope(t *testing.T) {
	h := newHarness(t, options{edit: func(rows *domain.Rows) {
		secondName(rows)
		rows.Models = append(rows.Models, domain.Model{ID: "mdl_c", Slug: "switched-off", Doors: rows.Models[0].Doors, Policy: "priority"})
	}})
	one := h.overKey()
	status, there := h.send(one, chat, "odin-model", "the-other")
	require.Equal(t, 403, status, there)
	assert.Contains(t, there, "override_not_allowed")
	for _, slug := range []string{"no-such-model", "switched-off"} {
		status, body := h.send(one, chat, "odin-model", slug)
		assert.Equal(t, 403, status, body)
		assert.Equal(t, there, body, "nobody learns what there is")
	}
	assert.Empty(t, h.b.Asked())

	both := h.overKey("huginn.route.any_model")
	status, body := h.send(both, chat, "odin-model", "the-other")
	require.Equal(t, 200, status, body)
	assert.Contains(t, body, `"model":"house"`)
	require.Len(t, h.b.Asked(), 1)
	assert.Contains(t, string(h.b.Asked()[0].Body), `"model":"up-beta"`)
	assert.Equal(t, "house", h.once(1)[0]["name"], "the asked name's ceilings and guards go on applying")
	for _, slug := range []string{"no-such-model", "switched-off"} {
		status, body := h.send(both, chat, "odin-model", slug)
		assert.Equal(t, 503, status, body)
		assert.Contains(t, body, "model_unavailable")
	}
	// The asked name must still be one the caller may use.
	status, body = h.send(both, strings.Replace(chat, "house", "nothing", 1), "odin-model", "the-other")
	assert.Equal(t, 404, status, body)
}

func TestWish_Provider(t *testing.T) {
	h := newHarness(t, options{edit: func(rows *domain.Rows) {
		rows.Providers = append(rows.Providers, domain.Provider{ID: "prv_c", Driver: "fake", Name: "gamma", BaseURL: rows.Providers[1].BaseURL, SecretSealed: "secret-gamma"})
		rows.Routes = append(rows.Routes, domain.Route{ID: "rte_g", ModelID: "mdl_a", ProviderID: "prv_c", UpstreamModel: "up-gamma", Priority: 3, Weight: 1, Enabled: true})
	}})
	key := h.overKey()
	status, body := h.send(key, chat, "odin-provider", "beta")
	require.Equal(t, 200, status, body)
	assert.Empty(t, h.a.Asked())
	assert.Len(t, h.b.Asked(), 1)
	status, off := h.send(key, chat, "odin-provider", "gamma")
	assert.Equal(t, 503, status, off)
	assert.Contains(t, off, "model_unavailable")
	status, unknown := h.send(key, chat, "odin-provider", "nobody")
	assert.Equal(t, 503, status, unknown)
	assert.Equal(t, off, unknown)
}

func TestWish_NoFallback(t *testing.T) {
	h := newHarness(t, options{})
	h.a.Script(fake.Answer{Status: 500, Body: `{}`})
	key := h.overKey()
	status, body := h.send(key, chat, "odin-no-fallback", "1")
	assert.Equal(t, 502, status, body)
	assert.Empty(t, h.b.Asked())
	for _, v := range []string{"0", "true", "yes"} {
		status, body := h.send(key, chat, "odin-no-fallback", v)
		assert.Equal(t, 400, status, body)
		assert.Contains(t, body, `"field":"odin-no-fallback"`)
	}
}

// Every door takes a wish, and a call that a wish pinned adds nothing to the counters of a split.
func TestWish_AllDoors_SplitUntouched(t *testing.T) {
	h := newHarness(t, options{policy: "split"})
	key := h.overKey()
	ok := `{"model":"up-beta","choices":[{"message":{"content":"yo"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`
	calls := []struct{ url, body, answer string }{
		{path, chat, ok},
		{"/huginn/v1/responses", `{"model":"house","input":"hi"}`, `{"model":"up-beta","output":[],"usage":{"input_tokens":1,"output_tokens":1}}`},
		{"/huginn/v1/messages", `{"model":"house","max_tokens":20,"messages":[{"role":"user","content":"hi"}]}`, ok},
		{"/huginn/v1/embeddings", `{"model":"house","input":"hi"}`, `{"model":"up-beta","data":[],"usage":{"prompt_tokens":1}}`},
		{"/huginn/p/fake/completions", `{"model":"house","prompt":"hi"}`, ok},
	}
	served := func() map[string]int64 {
		h.g.calls.Wait()
		out, err := h.g.Health.Served(t.Context(), "mdl_a", 0)
		require.NoError(t, err)
		return out
	}
	for _, wish := range [][2]string{{"odin-provider", "beta"}, {"odin-model", "the-model"}} {
		for _, c := range calls {
			if wish[0] == "odin-model" {
				h.a.Script(fake.Answer{Body: c.answer})
			}
			h.b.Script(fake.Answer{Body: c.answer})
			resp := h.request(t.Context(), key, c.url, c.body, wish[0], wish[1])
			body := read(t, resp)
			require.Equal(t, 200, resp.StatusCode, "%s %s %s", wish[0], c.url, body)
			assert.Empty(t, served(), "%s %s", wish[0], c.url)
		}
		if wish[0] == "odin-provider" {
			assert.Len(t, h.b.Asked(), len(calls))
			assert.Empty(t, h.a.Asked())
		}
	}
	// A call without a wish is counted.
	status, body := h.send(key, chat)
	require.Equal(t, 200, status, body)
	assert.NotEmpty(t, served())
}

func TestTags_Max8_ValueMax64(t *testing.T) {
	h := newHarness(t, options{})
	var eight []string
	for i := range 8 {
		eight = append(eight, "odin-tag-t"+strconv.Itoa(i), strings.Repeat("v", 64))
	}
	status, body := h.send(h.key, chat, eight...)
	require.Equal(t, 200, status, body)
	assert.Len(t, h.once(1)[0]["tags"], 8)
	status, body = h.send(h.key, chat, append(eight, "odin-tag-t8", "v")...)
	assert.Equal(t, 400, status, body)
	assert.Contains(t, body, `"field":"odin-tag-t8"`)
	status, body = h.send(h.key, chat, "odin-tag-long", strings.Repeat("v", 65))
	assert.Equal(t, 400, status, body)
}

func TestInvalidTraceHeaderIgnored(t *testing.T) {
	h := newHarness(t, options{})
	h.capture(map[string]any{"saga.capture": "facts"})
	bad := strings.Repeat("x", 65)
	status, body := h.send(h.key, chat, "odin-trace-id", bad, "odin-parent-id", "a b", "odin-session-id", "é", "odin-prompt", "no-version",
		"odin-cache", "something")
	require.Equal(t, 200, status, body)
	rec := h.traces()[0]
	assert.Equal(t, rec.Span, rec.Trace)
	assert.Empty(t, rec.Parent+rec.Session+rec.PromptName)
}

// What arrives at a provider, for every driver and each of its doors: nothing that the caller put on the
// request but what a driver is made to send on.
func TestTraceHeaders_NeverReachProvider(t *testing.T) {
	const mark = "from-the-caller"
	sent := []string{}
	for _, name := range []string{"odin-trace", "odin-trace-id", "odin-parent-id", "odin-session-id", "odin-prompt", "odin-policy",
		"odin-provider", "odin-model", "odin-no-fallback", "odin-cache", "odin-tag-team", "odin-something", "cookie", "x-forwarded-for",
		"x-forwarded-host", "x-forwarded-proto", "forwarded", "x-real-ip", "via", "referer", "origin", "user-agent", "x-other"} {
		value := mark
		switch name {
		case "odin-policy":
			value = "priority"
		case "odin-provider":
			value = "alpha"
		case "odin-model":
			value = "the-model"
		case "odin-no-fallback":
			value = "1"
		case "odin-trace":
			value = "off"
		}
		sent = append(sent, name, value)
	}
	chatBody := `{"model":"house","max_tokens":20,"messages":[{"role":"user","content":"hi"}]}`
	messages := `{"model":"house","max_tokens":20,"messages":[{"role":"user","content":"hi"}]}`
	doors := map[string][2]string{
		"openai_chat":        {path, chatBody},
		"openai_responses":   {"/huginn/v1/responses", `{"model":"house","input":"hi"}`},
		"embeddings":         {"/huginn/v1/embeddings", `{"model":"house","input":"hi"}`},
		"anthropic_messages": {"/huginn/v1/messages", messages},
	}
	always := []string{"Accept-Encoding", "Content-Length", "Content-Type", "User-Agent"}
	for _, d := range []struct {
		driver  string
		doors   []string
		headers []string // beside always
		native  [2]string
		also    []string // headers of the native path
	}{
		{"openai", []string{"openai_chat", "openai_responses", "embeddings", "anthropic_messages"}, []string{"Accept", "Authorization"},
			[2]string{"completions", `{"model":"house","prompt":"hi"}`}, nil},
		{"anthropic", []string{"openai_chat", "anthropic_messages"}, []string{"Anthropic-Version", "X-Api-Key"},
			[2]string{"v1/messages", messages}, nil},
		{"gemini", []string{"openai_chat", "embeddings"}, []string{"X-Goog-Api-Key"},
			[2]string{"generateContent", natives[1].body}, nil},
		{"minimax", []string{"openai_chat", "anthropic_messages"}, []string{"Accept", "Authorization"},
			[2]string{"chat/completions", messages}, nil},
	} {
		calls := [][2]string{{"/huginn/p/" + d.driver + "/" + d.native[0], d.native[1]}}
		for _, door := range d.doors {
			calls = append(calls, doors[door])
		}
		for _, c := range calls {
			h := newHarness(t, options{driver: d.driver, doors: append([]string{"native"}, d.doors...)})
			// The first route alone, so that the driver under test is the one that is asked.
			resp := h.request(t.Context(), h.overKey(), c[0], c[1], sent...)
			body := read(t, resp)
			h.g.calls.Wait()
			require.NotEmpty(t, h.a.Asked(), "%s %s: %d %s", d.driver, c[0], resp.StatusCode, body)
			got := h.a.Asked()[0].Header
			want := slices.Sorted(slices.Values(append(slices.Clone(always), d.headers...)))
			assert.Equal(t, want, slices.Sorted(maps.Keys(got)), "%s %s", d.driver, c[0])
			for name, values := range got {
				assert.NotContains(t, strings.Join(values, " "), mark, "%s %s %s", d.driver, c[0], name)
			}
		}
	}
}

func TestWish_SameModel(t *testing.T) {
	h := newHarness(t, options{edit: func(rows *domain.Rows) {
		secondName(rows)
		rows.Models = append(rows.Models, domain.Model{ID: "mdl_c", Slug: "switched-off", Doors: rows.Models[0].Doors, Policy: "priority"})
		rows.Names[0].Models = append(rows.Names[0].Models, domain.NameModel{Model: "mdl_c", Priority: 2, Weight: 1})
		rows.Models = append(rows.Models, domain.Model{ID: "mdl_d", Slug: "outside", Doors: rows.Models[0].Doors, Policy: "priority", Enabled: true})
	}})
	key := h.apiKey(t, nil, "huginn.call", "huginn.route.same_model")
	status, body := h.send(key, chat, "odin-model", "the-model")
	require.Equal(t, 200, status, body)
	assert.Len(t, h.a.Asked(), 1)

	status, body = h.send(key, chat, "odin-model", "switched-off")
	assert.Equal(t, 503, status, body)
	assert.Contains(t, body, "model_unavailable")

	// The right to any model adds nothing without the right to override.
	more := h.apiKey(t, nil, "huginn.call", "huginn.route.same_model", "huginn.route.any_model")
	for _, credential := range []string{key, more} {
		for _, slug := range []string{"outside", "the-other", "no-such-model"} {
			status, body = h.send(credential, chat, "odin-model", slug)
			assert.Equal(t, 403, status, "%s %s", slug, body)
			assert.Contains(t, body, "override_not_allowed", slug)
		}
	}
	for _, w := range oneOfEach {
		if w[0] == "odin-model" {
			continue
		}
		status, body = h.send(key, chat, w[0], w[1])
		assert.Equal(t, 403, status, "%s %s", w[0], body)
		status, body = h.send(key, chat, w[0], w[1], "odin-model", "the-model")
		assert.Equal(t, 403, status, "%s with a model %s", w[0], body)
	}
	assert.Len(t, h.a.Asked(), 1)
	assert.Empty(t, h.b.Asked())
}
