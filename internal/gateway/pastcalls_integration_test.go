//go:build integration

package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/testkit"

	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver/fake"
	"github.com/iRavenIO/huginn/internal/pastcalls"
	"github.com/iRavenIO/huginn/internal/store"
)

func init() { authz.RegisterRole("tries-guards", "huginn.guards.write") }

type savedRows struct {
	store.Store
	rows domain.Rows
}

func (s savedRows) Load(context.Context) (domain.Rows, error) { return s.rows, nil }

// tried gives what a try of the guard says of the call that the gateway recorded: its effect and its detector,
// or why it was not tried.
func (h *harness) tried(rec traceRecord, stage, action, mode string) (effect, detector, skip string) {
	t := h.t
	t.Helper()
	saga := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/saga/v1/traces":
			_ = json.NewEncoder(w).Encode(map[string]any{"traces": []any{map[string]any{"trace": "one", "calls": 1}}})
		case "/saga/v1/trace-counts":
			_, _ = w.Write([]byte(`{"all":1}`))
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"spans": []any{rec}, "content": true})
		}
	}))
	defer saga.Close()
	now := testkit.Clock(time.Now())
	c := testkit.Cache(now)
	saved := &catalog.Service{Store: savedRows{rows: domain.Rows{Names: []domain.Name{{ID: "nam_a", Name: "house", Enabled: true}}}}, Clock: now}
	past := &pastcalls.Service{Catalog: saved, Drivers: h.g.Drivers, Queue: testkit.Queue(h.issuer.Tenant, now), Clock: now, BaseURL: saga.URL}
	rt := authz.NewRouter(authz.Deps{Limits: httpx.Limits{Product: "huginn", Cache: c, Clock: now}, BaseURL: h.issuer.Base,
		InstallState: func(context.Context) (string, error) { return "installed", nil }, Verifier: h.issuer.Verifier()})
	past.Register(rt)
	r := httptest.NewRequest("POST", "/huginn/v1/admin/guards/try-past", strings.NewReader(`{"guard":{"kind":"pattern","stage":"`+stage+
		`","action":"`+action+`","stream_mode":"`+mode+`","config":{"detectors":[`+emails+`]}}}`))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer "+h.issuer.Token(t, map[string]any{"role": "tries-guards"}))
	w := httptest.NewRecorder()
	rt.Public().ServeHTTP(w, r)
	require.Equal(t, 200, w.Code, w.Body.String())
	var out pastcalls.Answer
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
	for why := range out.NotTried {
		return "", "", why
	}
	if len(out.Calls) == 0 {
		return "", "", ""
	}
	return out.Calls[0].Effect, out.Calls[0].Detector, ""
}

// What a try says of a call is what the gateway does with that call once the guard is saved: on every door,
// for each action, for the question and the answer, whole and as a stream.
func TestPastGuard_SameAsGateway(t *testing.T) {
	type both struct {
		each
		stage  string
		answer fake.Answer
		stream bool
	}
	var list []both
	for _, e := range inputs() {
		list = append(list, both{e, "input", answerFor(e), false})
		clean := e
		clean.name, clean.request = e.name+" without a find", strings.ReplaceAll(e.request, marker, "nobody")
		list = append(list, both{clean, "input", answerFor(e), false})
	}
	for _, r := range replies() {
		list = append(list, both{r.each, "output", r.answer, r.stream})
		list = append(list, both{each{r.name + " without a find", r.path, r.driver, r.request}, "output", answerFor(r.each), r.stream})
	}
	for _, x := range list {
		for _, action := range []string{"refuse", "mask", "flag"} {
			t.Run(x.stage+" "+x.name+" "+action, func(t *testing.T) {
				// The past call, before there was a guard.
				h := with(t, options{driver: x.driver})
				h.a.Script(x.answer)
				resp, body := h.sendTo(x.each)
				require.Equal(t, 200, resp.StatusCode, body)
				_, before := h.traced()
				require.Len(t, before, 1)
				effect, detector, skip := h.tried(before[0], x.stage, action, "hold")
				if before[0].Door == "native" {
					assert.Equal(t, "not_readable", skip)
					return
				}
				require.Empty(t, skip)

				// The same call with the guard.
				h = with(t, options{driver: x.driver}, guarded("grd_1", 10, x.stage, action, "hold", emails))
				h.a.Script(x.answer)
				h.sendTo(x.each)
				_, after := h.traced()
				require.Len(t, after, 1)
				if effect == "" {
					assert.Empty(t, after[0].Guards)
					return
				}
				require.NotEmpty(t, after[0].Guards)
				fired := after[0].Guards[0].(map[string]any)
				assert.Equal(t, fired["action"], effect)
				assert.Equal(t, fired["detector"], detector)
			})
		}
	}
}
