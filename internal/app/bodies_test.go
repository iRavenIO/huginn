package app

import (
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/install"
	"github.com/iRavenIO/odin/pkg/testkit"

	"github.com/iRavenIO/huginn/internal/domain"
)

// noBody are the routes that read no body in this test, and why.
var noBody = map[string]string{
	"POST /huginn/v1/chat/completions":    "a door: it reads after the catalogue, which is not there; it sets the time of a call (TestBody_ThatNeverArrivesIsEnded)",
	"POST /huginn/v1/responses":           "a door",
	"POST /huginn/v1/embeddings":          "a door",
	"POST /huginn/v1/messages":            "a door",
	"POST /huginn/p/{driver}/{path...}":   "a door",
	"POST /huginn/v1/jobs":                "a door: a job takes the path of a call",
	"POST /huginn/v1/files/{id}/complete": "it has no body",
}

// stalled is a connection whose body begins and never ends.
type stalled struct {
	*httptest.ResponseRecorder
	until []time.Time
	// read says that something waited for the body, and late that there was no end to it.
	read, late bool
	endless    bool
	taken      int64
}

func (s *stalled) SetReadDeadline(t time.Time) error { s.until = append(s.until, t); return nil }

func (s *stalled) Read(p []byte) (int, error) {
	s.read = true
	s.late = s.late || len(s.until) == 0 || s.until[len(s.until)-1].IsZero()
	if !s.endless {
		return 0, os.ErrDeadlineExceeded
	}
	for i := range p {
		p[i] = ' '
	}
	s.taken += int64(len(p))
	return len(p), nil
}

// Every route of every service that reads a body gives it a time to arrive in, before anything reads it, and
// takes no more of it than its bound.
func TestBodies_EveryRoute(t *testing.T) {
	clk := testkit.Clock(time.Now())
	stores := testkit.Cache(clk)
	issuer := testkit.NewIssuer(t, stores, clk)
	state, err := json.Marshal(install.State{Form: install.Form, State: install.Installed})
	require.NoError(t, err)
	require.NoError(t, stores.Set(t.Context(), cache.Key("odin", "install"), string(state), 0))
	prefixes := map[string]string{"providers": domain.PrefixProvider, "models": domain.PrefixModel, "routes": domain.PrefixRoute, "prices": domain.PrefixPrice,
		"names": domain.PrefixName, "rules": domain.PrefixRule, "guards": domain.PrefixGuard, "ceilings": domain.PrefixCeiling, "limits": domain.PrefixLimit,
		"files": domain.PrefixFile, "jobs": domain.PrefixJob}
	id := regexp.MustCompile(`([a-z]+)/\{id\}`)
	seen := map[string]bool{}
	for _, service := range Services {
		p := &program{service: service, boot: boot{baseURL: issuer.Base, tenant: issuer.Tenant}, cache: stores, install: install.NewReader(stores, clk)}
		rt := p.router()
		public := p.public(rt)
		for _, route := range rt.Routes() {
			method, path, _ := strings.Cut(route.Pattern, " ")
			if method == http.MethodGet {
				continue
			}
			path = id.ReplaceAllStringFunc(path, func(s string) string {
				kind, _, _ := strings.Cut(s, "/")
				require.NotEmpty(t, prefixes[kind], route.Pattern)
				return kind + "/" + ids.New(prefixes[kind])
			})
			path = strings.NewReplacer("{driver}", "openai", "{path...}", "v1/x").Replace(path)
			// A member of its own for each route: some routes share a count of tries a minute.
			token := issuer.Token(t, map[string]any{"role": "owner", "sub": ids.New("usr")})
			for _, key := range []string{"", ids.New("idm")} {
				for _, endless := range []bool{false, true} {
					conn := &stalled{ResponseRecorder: httptest.NewRecorder(), endless: endless}
					r := httptest.NewRequestWithContext(t.Context(), method, path, io.NopCloser(conn))
					r.Header.Set("Authorization", "Bearer "+token)
					r.Header.Set("Content-Type", "application/json")
					if key != "" {
						r.Header.Set("Idempotency-Key", key)
					}
					public.ServeHTTP(conn, r)
					if assert.Len(t, conn.until, 1, "%s: the body has no time to arrive in", route.Pattern) {
						left := time.Until(conn.until[0])
						assert.True(t, left > 0 && left <= time.Minute, "%s: %s", route.Pattern, left)
					}
					assert.False(t, conn.late, "%s waited for a body without an end", route.Pattern)
					assert.LessOrEqual(t, conn.taken, int64(2<<20), "%s took a body without a bound", route.Pattern)
					if method == http.MethodDelete {
						assert.False(t, conn.read, route.Pattern)
						continue
					}
					_, without := noBody[route.Pattern]
					assert.Equal(t, !without, conn.read, "%s: status %d %s", route.Pattern, conn.Code, conn.Body)
					if conn.read {
						assert.Equal(t, http.StatusBadRequest, conn.Code, route.Pattern)
						seen[route.Pattern] = true
					}
				}
			}
		}
	}
	require.Greater(t, len(seen), 25, "%s", slices.Sorted(maps.Keys(seen)))
}
