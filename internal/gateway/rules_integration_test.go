//go:build integration

package gateway

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver/fake"
)

const grp = "grp_01haaaaaaaaaaaaaaaaaaaaaaa"

func ruled(id string, position int64, when, then string) domain.Rule {
	return domain.Rule{ID: id, Position: position, When: json.RawMessage(when), Then: json.RawMessage(then), Enabled: true}
}

// secondName adds the name "other" of a second model, served by beta only, that only a group may see.
func secondName(rows *domain.Rows) {
	rows.Models = append(rows.Models, domain.Model{ID: "mdl_b", Slug: "the-other", Doors: rows.Models[0].Doors,
		ContextTokens: 1000000, OutputTokens: 1000, Policy: "priority", Enabled: true})
	rows.Routes = append(rows.Routes, domain.Route{ID: "rte_c", ModelID: "mdl_b", ProviderID: "prv_b",
		UpstreamModel: "up-beta", Priority: 1, Weight: 1, Enabled: true})
	rows.Names = append(rows.Names, domain.Name{ID: "nam_b", Name: "other", Policy: "priority",
		VisibleTo: json.RawMessage(`["` + grp + `"]`), Enabled: true, Models: []domain.NameModel{{Model: "mdl_b", Priority: 1, Weight: 1}}})
}

// The name a rule gives is not checked for who may see it, and the answer keeps the asked one.
func TestAnswerKeepsAskedName(t *testing.T) {
	h := newHarness(t, options{edit: func(rows *domain.Rows) {
		secondName(rows)
		rows.Rules = []domain.Rule{ruled("rul_1", 10, `[{"field":"name","op":"eq","value":"house"}]`, `{"use_name":"other"}`)}
	}})
	// A key of a user who is in no group.
	h.key = h.apiKey(t, map[string]any{"user": "usr_01haaaaaaaaaaaaaaaaaaaaaaa"}, "huginn.call")
	// Without a rule a hidden name answers as a missing one.
	resp, body := h.call(strings.Replace(chat, "house", "other", 1))
	require.Equal(t, 404, resp.StatusCode, body)

	check := func(url, request string) {
		t.Helper()
		resp := h.request(t.Context(), h.key, url, request)
		body := read(t, resp)
		require.Equal(t, 200, resp.StatusCode, "%s %s", url, body)
		assert.Equal(t, "rul_1", resp.Header.Get("Odin-Rule"), url)
		assert.Contains(t, body, `"model":"house"`, url)
		assert.NotContains(t, body, "other", url)
		assert.NotContains(t, body, "up-beta", url)
	}
	ok := `{"model":"up-beta","choices":[{"message":{"content":"yo"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`
	h.b.Script(fake.Answer{Body: ok})
	check(path, chat)
	h.b.Script(fake.Answer{Events: []string{`{"model":"up-beta","choices":[{"index":0,"delta":{"content":"yo"},"finish_reason":"stop"}]}`, "[DONE]"}})
	check(path, streamed)
	h.b.Script(fake.Answer{Body: `{"model":"up-beta","output":[],"usage":{"input_tokens":1,"output_tokens":1}}`})
	check("/huginn/v1/responses", `{"model":"house","input":"hi"}`)
	h.b.Script(fake.Answer{Body: ok})
	check("/huginn/v1/messages", `{"model":"house","max_tokens":20,"messages":[{"role":"user","content":"hi"}]}`)
	h.b.Script(fake.Answer{Body: `{"model":"up-beta","data":[],"usage":{"prompt_tokens":1}}`})
	check("/huginn/v1/embeddings", `{"model":"house","input":"hi"}`)
	h.b.Script(fake.Answer{Body: ok})
	check("/huginn/p/fake/completions", `{"model":"house","prompt":"hi"}`)

	assert.Empty(t, h.a.Asked())
	for _, row := range h.once(6) {
		assert.Equal(t, "rul_1", row["rule"])
		assert.Equal(t, "other", row["name"])
	}
}

// An error of a call that a rule moved does not say where to.
func TestUseName_ErrorDoesNotNameIt(t *testing.T) {
	h := newHarness(t, options{edit: func(rows *domain.Rows) {
		secondName(rows)
		rows.Names[1].Enabled = false
		rows.Rules = []domain.Rule{ruled("rul_1", 10, `[]`, `{"use_name":"other"}`)}
	}})
	resp, body := h.call(chat)
	assert.Equal(t, 404, resp.StatusCode, body)
	assert.NotContains(t, body, "other")
	assert.Empty(t, h.b.Asked())
}

func TestUseName_NotRuledAgain(t *testing.T) {
	h := newHarness(t, options{edit: func(rows *domain.Rows) {
		secondName(rows)
		rows.Rules = []domain.Rule{
			ruled("rul_1", 10, `[{"field":"name","op":"eq","value":"house"}]`, `{"use_name":"other"}`),
			ruled("rul_2", 20, `[{"field":"name","op":"eq","value":"other"}]`, `{"refuse":"again"}`),
		}
	}})
	resp, body := h.call(chat)
	require.Equal(t, 200, resp.StatusCode, body)
	assert.Equal(t, "rul_1", resp.Header.Get("Odin-Rule"))
	assert.Len(t, h.b.Asked(), 1)
}

func TestRefuse_403(t *testing.T) {
	h := newHarness(t, options{edit: func(rows *domain.Rows) {
		rows.Rules = []domain.Rule{ruled("rul_1", 10, `[{"field":"tag.team","op":"eq","value":"red"}]`, `{"refuse":"not_your_team"}`)}
	}})
	resp, body := h.call(chat, "odin-tag-team", "red")
	require.Equal(t, 403, resp.StatusCode, body)
	assert.Contains(t, body, `"rule_refused"`)
	assert.Contains(t, body, `"reason":"not_your_team"`)
	assert.Equal(t, "rul_1", resp.Header.Get("Odin-Rule"))
	assert.Empty(t, h.a.Asked())
	h.once(0)
	resp, body = h.call(chat, "odin-tag-team", "blue")
	require.Equal(t, 200, resp.StatusCode, body)
	assert.Empty(t, resp.Header.Get("Odin-Rule"))
	row := h.once(1)[0]
	assert.Equal(t, "", row["rule"])
	assert.Equal(t, map[string]any{"team": "blue"}, row["tags"])
}

// A rule's policy takes the place of the name's; a caller's wish goes over it.
func TestRule_UsePolicyAndWish(t *testing.T) {
	h := newHarness(t, options{edit: func(rows *domain.Rows) {
		rows.Prices = append(rows.Prices, domain.Price{ID: "prc_cheap", ProviderID: "prv_b", UpstreamModel: "up-beta",
			Unit: "input_token", Credits: 0, Per: 1, ValidFrom: 1})
		for i := range rows.Prices {
			if rows.Prices[i].ProviderID == "prv_b" {
				rows.Prices[i].Credits = 0
			}
		}
		rows.Rules = []domain.Rule{ruled("rul_1", 10, `[]`, `{"use_policy":"cheapest"}`)}
	}})
	resp, body := h.call(chat)
	require.Equal(t, 200, resp.StatusCode, body)
	assert.Len(t, h.b.Asked(), 1)
	key := h.apiKey(t, nil, "huginn.call", "huginn.route.override")
	for _, wish := range [][2]string{{"odin-policy", "priority"}, {"odin-no-fallback", "1"}} {
		resp := h.request(t.Context(), key, path, chat, wish[0], wish[1])
		require.Equal(t, 200, resp.StatusCode, read(t, resp))
	}
	assert.Len(t, h.a.Asked(), 1, "the wish of a policy goes over the rule")
	assert.Len(t, h.b.Asked(), 2, "another wish leaves the rule's policy")
}

// The fields of the request and of the caller, as the gateway makes them.
func TestRules_Facts(t *testing.T) {
	refuse := func(id string, position int64, when string) domain.Rule {
		return ruled(id, position, when, `{"refuse":"`+id+`"}`)
	}
	h := newHarness(t, options{edit: func(rows *domain.Rows) {
		rows.Rules = []domain.Rule{
			refuse("images", 10, `[{"field":"has_images","op":"eq","value":true}]`),
			refuse("tools", 20, `[{"field":"has_tools","op":"eq","value":true}]`),
			refuse("long", 30, `[{"field":"input_tokens","op":"gt","value":200}]`),
			refuse("admin", 40, `[{"field":"user.role","op":"eq","value":"admin"},{"field":"user.groups","op":"in","value":["`+grp+`"]},{"field":"user.attr.plan","op":"eq","value":"pro"},{"field":"caller","op":"eq","value":"user"},{"field":"key.id","op":"exists","value":false}]`),
			refuse("own", 50, `[{"field":"caller","op":"eq","value":"user_key"},{"field":"user.role","op":"eq","value":"member"},{"field":"user.groups","op":"in","value":["`+grp+`"]}]`),
			refuse("named", 60, `[{"field":"caller","op":"eq","value":"key"},{"field":"key.id","op":"exists","value":true},{"field":"door","op":"eq","value":"embeddings"}]`),
			refuse("stream", 70, `[{"field":"stream","op":"eq","value":true}]`),
		}
	}})
	refused := func(want, key, url, body string, header ...string) {
		t.Helper()
		resp := h.request(t.Context(), key, url, body, header...)
		out := read(t, resp)
		assert.Equal(t, 403, resp.StatusCode, "%s: %s", want, out)
		assert.Contains(t, out, `"reason":"`+want+`"`)
	}
	refused("images", h.key, path, `{"model":"house","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,AAAA"}}]}]}`)
	refused("tools", h.key, path, `{"model":"house","tools":[{"type":"function","function":{"name":"f"}}],"messages":[]}`)
	refused("long", h.key, path, `{"model":"house","messages":[{"role":"user","content":"`+strings.Repeat("word ", 400)+`"}]}`)
	token := h.issuer.Token(t, map[string]any{"role": "admin", "groups": []string{grp}, "attrs": map[string]string{"plan": "pro"}})
	refused("admin", token, path, chat)
	owner := h.user(t, map[string]any{"role": "member"})
	own := h.apiKey(t, map[string]any{"user": owner, "groups": []string{grp}}, "huginn.call")
	refused("own", own, path, chat)
	acting := h.apiKey(t, nil, "huginn.call", "act_for_user")
	refused("named", acting, "/huginn/v1/embeddings", `{"model":"house","input":"hi"}`, "odin-user", h.user(t, nil))
	refused("stream", h.key, path, streamed)
	h.once(0)
}

// A rule with a field of a newer version matches nothing and stops no call.
func TestRules_UnreadableNeverStops(t *testing.T) {
	h := newHarness(t, options{edit: func(rows *domain.Rows) {
		rows.Rules = []domain.Rule{ruled("rul_1", 10, `[{"field":"moon","op":"eq","value":"full"}]`, `{"refuse":"moon"}`)}
	}})
	resp, body := h.call(chat)
	require.Equal(t, 200, resp.StatusCode, body)
	assert.Empty(t, resp.Header.Get("Odin-Rule"))
}

// Tags that are more or longer than allowed refuse the call and name the header.
func TestCall_TagsRefused(t *testing.T) {
	h := newHarness(t, options{})
	resp, body := h.call(chat, "odin-tag-team", strings.Repeat("a", 65))
	assert.Equal(t, 400, resp.StatusCode, body)
	assert.Contains(t, body, `"field":"odin-tag-team"`)
	assert.Empty(t, h.a.Asked())
	h.once(0)
}
