//go:build integration

package gateway

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/domain"
)

const appUser = "usr_0000000000000000000000000a"

// app is the token of another application that signed appUser in; the user belongs to the group.
func (h *harness) app(scopes ...string) string {
	return h.issuer.AppToken(h.t, map[string]any{"sub": appUser, "role": "owner", "groups": []string{zero}}, scopes...)
}

// What the user's group may see and spend holds for another application too, and the call says who made it.
func TestApplication_CallsForTheUser(t *testing.T) {
	h := newHarness(t, options{visibleTo: `["` + zero + `"]`})
	h.key = h.app("openid", "huginn.call")
	resp, body := h.call(chat)
	require.Equal(t, 200, resp.StatusCode, body)
	row := h.once(1)[0]
	assert.Equal(t, appUser, row["user"])
	assert.Equal(t, "cli_app", row["client"])
	assert.Equal(t, []any{zero}, row["groups"])
	traced := h.traces()
	require.Len(t, traced, 1)
	assert.Equal(t, "cli_app", traced[0].Client)
	assert.Equal(t, appUser, traced[0].User)

	res, list := h.from(http.MethodGet, "/huginn/v1/models", "", h.key, "")
	require.Equal(t, 200, res.StatusCode, list)
	assert.Contains(t, list, `"house"`)
	outside := h.issuer.AppToken(t, map[string]any{"sub": appUser}, "huginn.call")
	_, list = h.from(http.MethodGet, "/huginn/v1/models", "", outside, "")
	assert.NotContains(t, list, `"house"`)

	// The owner's role in the token gives no right to choose the route.
	resp, body = h.call(chat, "odin-provider", "beta")
	assert.Equal(t, 403, resp.StatusCode, body)
	assert.Contains(t, body, "override_not_allowed")
}

func TestApplication_StoppedByTheCeilings(t *testing.T) {
	for kind, id := range map[string]string{"user": appUser, "group": zero} {
		h := newHarness(t, options{ceilings: []domain.Ceiling{
			{ID: "cel_b", SubjectKind: kind, SubjectID: id, Window: "month", Limit: 10, WarnPercent: 80, Enabled: true}}})
		h.key = h.app("huginn.call")
		resp, body := h.call(chat)
		assert.Equal(t, 429, resp.StatusCode, "%s: %s", kind, body)
		assert.Contains(t, body, `"subject_kind":"`+kind+`"`)
		assert.Empty(t, h.a.Asked(), kind)
	}
}

func TestApplication_WithoutTheScope(t *testing.T) {
	h := newHarness(t, options{})
	token := h.app("openid", "profile", "offline_access")
	for path, method := range doors {
		res, body := h.from(method, path, "", token, chat)
		assert.Equal(t, 403, res.StatusCode, "%s: %s", path, body)
	}
	assert.Empty(t, h.a.Asked())
	assert.Empty(t, h.records())
}
