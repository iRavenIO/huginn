package app

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/testkit"
)

// Another application that signed a user in reaches the gateway and the user's own usage, with huginn.call, and
// nothing of the panel, whatever else its token holds.
func TestRouter_AnotherApplication(t *testing.T) {
	clk := testkit.Clock(time.Now())
	issuer := testkit.NewIssuer(t, testkit.Cache(clk), clk)
	var routes []authz.Route
	for _, service := range Services {
		p := &program{service: service}
		routes = append(routes, p.router().Routes()...)
	}
	every := []string{"openid", "huginn.call"}
	for _, r := range routes {
		every = append(every, r.Rule.Permission, r.Rule.UserScope)
	}
	every = slices.DeleteFunc(every, func(s string) bool { return s == "" })
	slices.Sort(every)
	every = slices.Compact(every)

	caller := func(scopes ...string) (c credential.Caller) {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Header.Set("Authorization", "Bearer "+issuer.AppToken(t, map[string]any{"role": "owner"}, scopes...))
		issuer.Verifier().Middleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			c = credential.From(r.Context())
		})).ServeHTTP(httptest.NewRecorder(), req)
		require.True(t, c.App)
		return c
	}
	all := caller(every...)
	without := caller(slices.DeleteFunc(slices.Clone(every), func(s string) bool { return s == "huginn.call" })...)
	var open []string
	closed := 0
	for _, r := range routes {
		if r.Rule.AllowAnonymous {
			continue
		}
		require.Error(t, r.Rule.Decide(without), r.Pattern)
		if r.Rule.Decide(all) == nil {
			open = append(open, r.Pattern)
		} else {
			closed++
		}
	}
	slices.Sort(open)
	require.Equal(t, []string{"GET /huginn/v1/models", "GET /huginn/v1/usage/me", "POST /huginn/p/{driver}/{path...}",
		"POST /huginn/v1/chat/completions", "POST /huginn/v1/embeddings", "POST /huginn/v1/messages", "POST /huginn/v1/responses"}, open)
	require.Positive(t, closed)
}
