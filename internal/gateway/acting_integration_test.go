//go:build integration

package gateway

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"

	"github.com/iRavenIO/huginn/internal/domain"
)

// user publishes the record of a user and removes it after the test.
func (h *harness) user(t *testing.T, fields map[string]any) string {
	t.Helper()
	id := ids.New("usr")
	h.issuer.User(t, id, fields)
	t.Cleanup(func() { assert.NoError(t, h.cache.Client.Del(context.Background(), testkit.UserEntry(id))) })
	return id
}

// actingKey is an installation key that may name a user.
func (h *harness) actingKey(t *testing.T) string {
	t.Helper()
	return h.apiKey(t, nil, "huginn.call", "act_for_user")
}

func (h *harness) as(key, user, body string, header ...string) (int, string) {
	h.t.Helper()
	resp := h.request(h.t.Context(), key, path, body, append([]string{"Odin-User", user}, header...)...)
	return resp.StatusCode, read(h.t, resp)
}

func TestActing_GroupCeilingStops(t *testing.T) {
	group := ids.New("grp")
	h := newHarness(t, options{ceilings: []domain.Ceiling{{ID: "cel_g", SubjectKind: "group", SubjectID: group,
		Window: "day", Limit: 1, Enabled: true}}})
	key := h.actingKey(t)
	status, body := h.as(key, h.user(t, map[string]any{"groups": []string{group}}), chat)
	require.Equal(t, 429, status, body)
	assert.Contains(t, body, `"code":"ceiling_reached"`)
	assert.Contains(t, body, `"subject_kind":"group"`)
	assert.Empty(t, h.a.Asked())
	status, body = h.as(key, h.user(t, nil), chat)
	require.Equal(t, 200, status, body)
}

// A rule reads the role, the groups and the attributes of the user a key names; the role permits nothing.
func TestActing_RulesSeeTheUser(t *testing.T) {
	refuse := func(id string, position int64, when string) domain.Rule {
		return ruled(id, position, when, `{"refuse":"`+id+`"}`)
	}
	h := newHarness(t, options{edit: func(rows *domain.Rows) {
		rows.Rules = []domain.Rule{
			refuse("role", 10, `[{"field":"user.role","op":"eq","value":"admin"},{"field":"caller","op":"eq","value":"key"}]`),
			refuse("group", 20, `[{"field":"user.groups","op":"in","value":["`+grp+`"]}]`),
			refuse("attribute", 30, `[{"field":"user.attr.plan","op":"eq","value":"pro"}]`),
			refuse("nogroups", 40, `[{"field":"user.groups","op":"exists","value":false},{"field":"user.role","op":"exists","value":true}]`),
		}
	}})
	key := h.actingKey(t)
	for want, fields := range map[string]map[string]any{
		"role":      {"role": "admin"},
		"group":     {"role": "member", "groups": []string{grp}},
		"attribute": {"role": "member", "attrs": map[string]string{"plan": "pro"}},
	} {
		status, body := h.as(key, h.user(t, fields), chat)
		assert.Equal(t, 403, status, "%s: %s", want, body)
		assert.Contains(t, body, `"reason":"`+want+`"`)
	}
	// A user in no group has an empty list of groups, not a missing one.
	status, body := h.as(key, h.user(t, map[string]any{"role": "member"}), chat)
	require.Equal(t, 200, status, body)
	status, body = h.as(key, h.user(t, map[string]any{"role": "owner"}), chat, "Odin-Provider", "beta")
	assert.Equal(t, 403, status, body)
	assert.Contains(t, body, `"code":"override_not_allowed"`)
}

func TestActing_HiddenNames(t *testing.T) {
	h := newHarness(t, options{edit: secondName})
	key := h.actingKey(t)
	out, in := h.user(t, nil), h.user(t, map[string]any{"groups": []string{grp}})
	list := func(header ...string) string {
		resp, body := h.from("GET", "/huginn/v1/models", "", key, "", header...)
		require.Equal(t, 200, resp.StatusCode, body)
		return body
	}
	for _, name := range []string{"other", "the-other"} {
		status, body := h.as(key, out, `{"model":"`+name+`","messages":[]}`)
		assert.Equal(t, 404, status, "%s: %s", name, body)
		assert.Contains(t, body, `"code":"name_not_found"`)
	}
	assert.Empty(t, h.b.Asked())
	assert.NotContains(t, list("Odin-User", out), `"other"`)
	assert.Contains(t, list("Odin-User", in), `"other"`)
	// A key that names nobody sees every name.
	assert.Contains(t, list(), `"other"`)
	h.b.Script(answer(1))
	status, body := h.as(key, in, `{"model":"other","messages":[]}`)
	require.Equal(t, 200, status, body)
}

// Without a record the call ends before anything is counted or held.
func TestActing_UnknownUserRefused(t *testing.T) {
	h := newHarness(t, options{})
	status, body := h.as(h.actingKey(t), ids.New("usr"), chat)
	assert.Equal(t, 403, status, body)
	assert.Contains(t, body, `"code":"forbidden"`)
	assert.Empty(t, h.a.Asked())
	h.once(0)
}

func TestActing_RecordCarriesGroups(t *testing.T) {
	h := newHarness(t, options{})
	group := ids.New("grp")
	user := h.user(t, map[string]any{"groups": []string{group}})
	status, body := h.as(h.actingKey(t), user, chat)
	require.Equal(t, 200, status, body)
	row := h.once(1)[0]
	assert.Equal(t, user, row["user"])
	assert.Equal(t, []any{group}, row["groups"])
	traces := h.traces()
	require.Len(t, traces, 1)
	assert.Equal(t, []string{group}, traces[0].Groups)
}
