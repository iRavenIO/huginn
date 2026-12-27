//go:build integration

package gateway

import (
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver/fake"
	"github.com/iRavenIO/odin/pkg/ids"
)

// A rule on a name holds when the model is asked for by its slug, also for a caller who may not see the name.
func TestRules_SlugDoesNotStepPast(t *testing.T) {
	for name, when := range map[string]string{
		"eq": `{"field":"name","op":"eq","value":"secret"}`, "in": `{"field":"name","op":"in","value":["secret"]}`,
		"ne": `{"field":"name","op":"ne","value":"house"}`, "not_in": `{"field":"name","op":"not_in","value":["house","the-model"]}`,
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, options{edit: func(rows *domain.Rows) {
				rows.Names = append(rows.Names, domain.Name{ID: "nam_s", Name: "secret", Policy: "priority",
					VisibleTo: json.RawMessage(`["` + grp + `"]`), Enabled: true,
					Models: []domain.NameModel{{Model: "mdl_a", Priority: 1, Weight: 1}}})
				rows.Rules = []domain.Rule{ruled("rul_1", 10, `[`+when+`]`, `{"refuse":"held"}`)}
			}})
			h.key = h.apiKey(t, nil, "huginn.call")
			resp, body := h.call(strings.Replace(chat, "house", "the-model", 1))
			assert.Equal(t, 403, resp.StatusCode, body)
			assert.Contains(t, body, `"reason":"held"`)
			assert.Empty(t, h.a.Asked())
		})
	}
}

// A user's own key has the user.* fields of its user, and no permission of the role.
func TestRules_OwnKeySeesItsUser(t *testing.T) {
	refuse := func(id string, position int64, when string) domain.Rule {
		return ruled(id, position, when, `{"refuse":"`+id+`"}`)
	}
	h := newHarness(t, options{edit: func(rows *domain.Rows) {
		rows.Rules = []domain.Rule{
			refuse("role", 10, `[{"field":"user.role","op":"eq","value":"admin"},{"field":"caller","op":"eq","value":"user_key"}]`),
			refuse("group", 20, `[{"field":"user.groups","op":"in","value":["`+grp+`"]}]`),
			refuse("attribute", 30, `[{"field":"user.attr.plan","op":"eq","value":"pro"}]`),
		}
	}})
	own := func(groups []string, fields map[string]any) string {
		user := ids.New("usr")
		if fields != nil {
			h.issuer.User(t, user, fields)
		}
		return h.apiKey(t, map[string]any{"user": user, "groups": groups}, "huginn.call")
	}
	as := func(key string, header ...string) (int, string) {
		resp := h.request(t.Context(), key, path, chat, header...)
		return resp.StatusCode, read(t, resp)
	}
	for want, key := range map[string]string{
		"role":      own(nil, map[string]any{"role": "admin"}),
		"group":     own([]string{grp}, map[string]any{"role": "member", "groups": []string{grp}}),
		"attribute": own(nil, map[string]any{"attrs": map[string]string{"plan": "pro"}}),
	} {
		status, body := as(key)
		assert.Equal(t, 403, status, "%s: %s", want, body)
		assert.Contains(t, body, `"reason":"`+want+`"`)
	}
	status, body := as(own(nil, map[string]any{"role": "member"}))
	assert.Equal(t, 200, status, body)
	// Without the record the rules cannot be judged: nothing passes.
	status, body = as(own(nil, nil))
	assert.Equal(t, 403, status, body)
	assert.Contains(t, body, `"code":"forbidden"`)
	status, body = as(own(nil, map[string]any{"role": "owner"}), "Odin-Provider", "beta")
	assert.Equal(t, 403, status, body)
	assert.Contains(t, body, `"code":"override_not_allowed"`)
}

// Rules that read only the groups need no record: the key's record holds them.
func TestRules_OwnKeyGroupsNeedNoRecord(t *testing.T) {
	h := newHarness(t, options{edit: func(rows *domain.Rows) {
		rows.Rules = []domain.Rule{ruled("rul_1", 10, `[{"field":"user.groups","op":"exists","value":false}]`, `{"refuse":"never"}`)}
	}})
	key := h.apiKey(t, map[string]any{"user": ids.New("usr")}, "huginn.call")
	resp := h.request(t.Context(), key, path, chat)
	// A user in no group has an empty list.
	require.Equal(t, 200, resp.StatusCode, read(t, resp))
}

// A try that ran out of time after the request was sent counts as what was held for it, then the next is paid
// for as well.
func TestCall_TimedOutTryCountsAsTheHold(t *testing.T) {
	h := newHarness(t, options{})
	h.timeAfterAsked()
	never := make(chan struct{})
	h.a.Script(fake.Answer{Wait: never})
	h.b.Script(answer(1))
	resp, body := h.call(`{"model":"house","max_tokens":100,"messages":[{"role":"user","content":"hello"}]}`)
	require.Equal(t, 200, resp.StatusCode, body)
	row := h.once(1)[0]
	assert.GreaterOrEqual(t, row["credits"], float64(200+3))
}

// timeAfterAsked makes the time of the first try run out once its request has reached alpha.
func (h *harness) timeAfterAsked() {
	after, first := h.g.after, atomic.Bool{}
	h.g.after = func(d time.Duration) (<-chan time.Time, func()) {
		if d != 10*time.Minute || first.Swap(true) {
			return after(d)
		}
		out, stop := make(chan time.Time, 1), make(chan struct{})
		go func() {
			for len(h.a.Asked()) == 0 {
				select {
				case <-stop:
					return
				default:
					time.Sleep(time.Millisecond)
				}
			}
			out <- time.Time{}
		}()
		return out, sync.OnceFunc(func() { close(stop) })
	}
}
