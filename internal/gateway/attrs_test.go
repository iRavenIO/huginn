package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/testkit"

	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/rules"
)

type noSettings struct{ Settings }

func (noSettings) Bool(string) bool { return false }

// byToken runs the step of the rules for a signed-in user's token. record is what the cache holds of the user.
func byToken(t *testing.T, then string, attrs map[string]string, record string, down bool) (*call, error) {
	t.Helper()
	list, unread := rules.Compile([]domain.Rule{{ID: "rul_1",
		When: json.RawMessage(`[{"field":"user.attr.plan","op":"eq","value":"basic"}]`), Then: json.RawMessage(then)}})
	require.Empty(t, unread)
	kept := testkit.Cache(testkit.Clock(time.Now()))
	if record != "" {
		require.NoError(t, kept.Set(t.Context(), cache.Key("heimdall", "user", "usr_1"), record, 0))
	}
	kept.SetDown(down)
	users := credential.NewVerifier(credential.Config{BaseURL: "https://odin.test", Tenant: "tnt_1"}, kept, clock.System{})
	c := &call{g: &Gateway{}, w: httptest.NewRecorder(), r: httptest.NewRequest(http.MethodPost, "/", nil),
		ctx: context.Background(), index: &catalog.Index{Rules: list},
		caller: credential.Caller{Kind: credential.User, User: "usr_1", Role: "member", Attrs: attrs}}
	c.g.Settings, c.g.Users = noSettings{}, users.Published
	return c, c.rules()
}

// A token leaves its attributes out when they would make it too long. The rules judge by the published record then.
func TestRules_TokenWithoutAttributes(t *testing.T) {
	const basic = `{"v":1,"role":"member","attrs":{"plan":"basic"}}`
	refused := func(t *testing.T, err error) (string, any) {
		t.Helper()
		var e *errs.Error
		require.ErrorAs(t, err, &e)
		return e.Code, e.Details["reason"]
	}

	t.Run("a refusal", func(t *testing.T) {
		_, err := byToken(t, `{"refuse":"basic_plan"}`, nil, basic, false)
		code, reason := refused(t, err)
		assert.Equal(t, "rule_refused", code)
		assert.Equal(t, "basic_plan", reason)
	})
	t.Run("a route", func(t *testing.T) {
		c, err := byToken(t, `{"use_name":"small"}`, nil, basic, false)
		require.NoError(t, err)
		assert.Equal(t, "small", c.useName)
	})
	t.Run("a policy", func(t *testing.T) {
		c, err := byToken(t, `{"use_policy":"cheapest"}`, nil, basic, false)
		require.NoError(t, err)
		assert.Equal(t, "cheapest", c.wishes.Policy)
	})

	for _, record := range []string{"", "{", `{"v":99,"attrs":{"plan":"basic"}}`} {
		_, err := byToken(t, `{"use_name":"small"}`, nil, record, false)
		code, reason := refused(t, err)
		assert.Equal(t, "forbidden", code, record)
		assert.Equal(t, "no_user_record", reason, record)
	}
	_, err := byToken(t, `{"use_name":"small"}`, nil, basic, true)
	code, _ := refused(t, err)
	assert.Equal(t, "cache_unavailable", code)

	// A user who has none goes on, and a token that holds them is taken at its word.
	c, err := byToken(t, `{"use_name":"small"}`, nil, `{"v":1,"role":"member"}`, false)
	require.NoError(t, err)
	assert.Empty(t, c.useName)
	c, err = byToken(t, `{"use_name":"small"}`, map[string]string{"plan": "pro"}, "", true)
	require.NoError(t, err)
	assert.Empty(t, c.useName)
}
