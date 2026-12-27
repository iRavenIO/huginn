//go:build integration

package inspect

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"

	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/domain"
)

func init() { authz.RegisterRole("guardian", read, "huginn.guards.write") }

const verdict = `{"choices":[{"index":0,"message":{"role":"assistant","content":"{\"allow\":false,\"reason\":\"rude\"}"},` +
	`"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":2}}`

// guardTry is a harness whose catalogue has a model guard, and the try of it as the catalog service mounts it.
func guardTry(t *testing.T) (*harness, func(token, body string) (int, string), string) {
	t.Helper()
	h := newHarness(t)
	h.answer = func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, verdict)
	}
	h.rows.rows.Providers[0].Enabled = true
	id := ids.New(domain.PrefixGuard)
	h.rows.rows.Names = []domain.Name{{ID: "nam_g", Name: "judge", Policy: "priority", Enabled: true,
		Models: []domain.NameModel{{Model: "mdl_a", Priority: 1, Weight: 1}}}}
	h.rows.rows.Guards = []domain.Guard{{ID: id, Title: "judge", Kind: "model", Stage: "input", Action: "refuse",
		StreamMode: "hold", OnError: "refuse", Enabled: true, Names: []string{},
		Config: json.RawMessage(`{"name":"judge","instruction":"judge it","send":"all_messages"}`)}}
	// The limit counts per minute of the clock: a clock that runs could start the next minute in the middle of a test.
	rt := authz.NewRouter(authz.Deps{Limits: httpx.Limits{Product: h.issuer.Tenant, Cache: testkit.Stack(t).Cache(), Clock: still(time.Now())},
		BaseURL: h.issuer.Base, InstallState: func(context.Context) (string, error) { return "installed", nil },
		Verifier: h.issuer.Verifier()})
	(&catalog.Service{Store: h.rows, Drivers: h.s.Drivers, TryModel: h.s.TryGuard}).Register(rt)
	public := rt.Public()
	try := func(token, body string) (int, string) {
		req := httptest.NewRequest(http.MethodPost, "/huginn/v1/admin/guards/"+id+"/try", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		public.ServeHTTP(w, req)
		return w.Code, w.Body.String()
	}
	return h, try, id
}

func TestModelGuardTry_AnswersTheVerdictAndCostsItsGuardCredits(t *testing.T) {
	h, try, _ := guardTry(t)
	admin := h.member(t, "guardian")
	status, body := try(admin, `{"text":"a marker text"}`)
	require.Equal(t, 200, status, body)
	assert.JSONEq(t, `{"allow":false,"reason":"rude","credits":7}`, body)
	records := h.records(t)
	require.Len(t, records, 1)
	assert.Equal(t, "guard", records[0]["door"])
	assert.Equal(t, "judge", records[0]["name"])
	assert.EqualValues(t, 0, records[0]["credits"])
	assert.EqualValues(t, 7, records[0]["guard_credits"])
	record, _ := json.Marshal(records[0])
	assert.NotContains(t, string(record), "marker")
	assert.EqualValues(t, 7, h.counted(t).Settled)
}

func TestModelGuardTry_NeedsGuardsWrite(t *testing.T) {
	h, try, _ := guardTry(t)
	status, body := try(h.member(t, "reader"), `{"text":"x"}`)
	require.Equal(t, 403, status, body)
	assert.Empty(t, h.asked)
}

func TestModelGuardTry_FullCeilingSendsNothing(t *testing.T) {
	h, try, _ := guardTry(t)
	h.limited(1)
	status, body := try(h.member(t, "guardian"), `{"text":"x"}`)
	require.Equal(t, 429, status, body)
	assert.Contains(t, body, "ceiling_reached")
	assert.Empty(t, h.asked)
}

func TestModelGuardTry_TenAMinuteForAMember(t *testing.T) {
	h, try, _ := guardTry(t)
	admin := h.member(t, "guardian")
	for range 10 {
		status, body := try(admin, `{"text":"x"}`)
		require.Equal(t, 200, status, body)
	}
	status, body := try(admin, `{"text":"x"}`)
	require.Equal(t, 429, status, body)
	assert.Contains(t, body, "rate_limited")
	assert.Len(t, h.asked, 10)
}
