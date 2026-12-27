//go:build integration

package gateway

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/testkit"

	"github.com/iRavenIO/huginn/internal/driver/fake"
)

const (
	listed   = "https://app.example.test"
	unlisted = "https://other.example.test"
	allowed  = "Access-Control-Allow-Origin"
)

// doors are the routes an application's script calls.
var doors = map[string]string{
	"/huginn/v1/chat/completions": http.MethodPost,
	"/huginn/v1/responses":        http.MethodPost,
	"/huginn/v1/embeddings":       http.MethodPost,
	"/huginn/v1/messages":         http.MethodPost,
	"/huginn/p/fake/v1/thing":     http.MethodPost,
	"/huginn/v1/models":           http.MethodGet,
}

// counting tells how often a limit counted.
type counting struct {
	*testkit.FakeCache
	counts *atomic.Int64
}

func (c counting) Incr(ctx context.Context, key string, life time.Duration) (int64, error) {
	c.counts.Add(1)
	return c.FakeCache.Incr(ctx, key, life)
}

// browser is a harness whose list of origins holds listed, or is not there at all.
func browser(t *testing.T, record bool) (*harness, counting) {
	t.Helper()
	web := counting{testkit.Cache(testkit.Clock(time.Now())), &atomic.Int64{}}
	if record {
		require.NoError(t, web.Set(t.Context(), httpx.OriginsKey(), `{"origins":["`+listed+`"]}`, 0))
	}
	return newHarness(t, options{web: web}), web
}

// from makes a request as a browser does for a script of the origin, and reads it whole.
func (h *harness) from(method, path, origin, key, body string, header ...string) (*http.Response, string) {
	h.t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, h.srv.URL+path, strings.NewReader(body))
	require.NoError(h.t, err)
	req.Header.Set("Origin", origin)
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	res, err := http.DefaultClient.Do(req)
	require.NoError(h.t, err)
	b, err := io.ReadAll(res.Body)
	require.NoError(h.t, res.Body.Close())
	require.NoError(h.t, err)
	return res, string(b)
}

func (h *harness) preflight(path, method, origin string) *http.Response {
	h.t.Helper()
	res, _ := h.from(http.MethodOptions, path, origin, "", "", "Access-Control-Request-Method", method,
		"Access-Control-Request-Headers", "authorization, content-type")
	return res
}

// A preflight is answered from the list alone: no key is read, no provider is asked, no trace is made and no
// limit counts.
func TestOrigins_Preflight(t *testing.T) {
	h, web := browser(t, true)
	for path, method := range doors {
		res := h.preflight(path, method, listed)
		assert.Equal(t, http.StatusNoContent, res.StatusCode, path)
		assert.Equal(t, listed, res.Header.Get(allowed), path)
		assert.Equal(t, method, res.Header.Get("Access-Control-Allow-Methods"), path)
		assert.Contains(t, res.Header.Get("Access-Control-Allow-Headers"), "authorization", path)
		assert.Contains(t, res.Header.Get("Vary"), "Access-Control-Request-Headers", path)

		res = h.preflight(path, method, unlisted)
		assert.Empty(t, res.Header.Get(allowed), path)
		assert.Empty(t, res.Header.Get("Access-Control-Allow-Headers"), path)
		assert.Contains(t, res.Header.Get("Vary"), "Origin", path)
	}
	assert.Empty(t, h.a.Asked())
	assert.Empty(t, h.b.Asked())
	assert.Empty(t, h.records())
	assert.Zero(t, h.counted())
	assert.Zero(t, web.counts.Load(), "a limit counted")
	// The same cache counts a call, so the count above says something.
	res, _ := h.from(http.MethodPost, path, listed, h.key, chat)
	require.Equal(t, 200, res.StatusCode)
	assert.Positive(t, web.counts.Load())
}

// Every answer of a door says to a listed origin that its script may read it, and to another one nothing: an
// answer, a stream, a refusal, a fault and a timeout.
func TestOrigins_EveryAnswer(t *testing.T) {
	for origin, want := range map[string]string{listed: listed, unlisted: ""} {
		// A provider's answer that a call did not take stays in its script, so each origin has its own.
		h, _ := browser(t, true)
		check := func(what string, status int, res *http.Response) {
			t.Helper()
			require.Equal(t, status, res.StatusCode, "%s from %s", what, origin)
			assert.Equal(t, want, res.Header.Get(allowed), "%s from %s", what, origin)
			assert.Contains(t, res.Header.Values("Vary"), "Origin", what)
			assert.Empty(t, res.Header.Get("Access-Control-Allow-Credentials"), what)
			if want == "" {
				assert.Empty(t, res.Header.Get("Access-Control-Expose-Headers"), what)
			} else {
				assert.Contains(t, res.Header.Get("Access-Control-Expose-Headers"), "odin-request-id", what)
			}
		}
		res, _ := h.from(http.MethodPost, path, origin, h.key, chat)
		check("an answer", 200, res)

		h.a.Script(fake.Answer{Events: append(events("one", "two"), "[DONE]")})
		res, body := h.from(http.MethodPost, path, origin, h.key, streamed)
		check("a stream", 200, res)
		assert.Contains(t, res.Header.Get("Content-Type"), "text/event-stream")
		assert.Contains(t, body, `"content":"one"`)
		assert.Contains(t, body, "data: [DONE]")

		res, _ = h.from(http.MethodPost, path, origin, "odk_not_a_key", chat)
		check("a refusal", 401, res)

		h.a.Script(fake.Answer{Status: 401})
		h.b.Script(fake.Answer{Status: 307})
		res, _ = h.from(http.MethodPost, path, origin, h.key, chat)
		check("a fault", 502, res)

		h.whole.Store(true)
		never := make(chan struct{})
		h.a.Script(fake.Answer{Wait: never})
		h.b.Script(fake.Answer{Wait: never})
		res, _ = h.from(http.MethodPost, path, origin, h.key, chat)
		check("a timeout", 504, res)
	}
}

func TestOrigins_NoRecordAllowsNone(t *testing.T) {
	h, _ := browser(t, false)
	for path, method := range doors {
		assert.Empty(t, h.preflight(path, method, listed).Header.Get(allowed), path)
	}
	res, _ := h.from(http.MethodPost, path, listed, h.key, chat)
	require.Equal(t, 200, res.StatusCode)
	assert.Empty(t, res.Header.Get(allowed))
}

// The libraries of OpenAI and of Anthropic, run in a page, ask in their preflight for what follows: the names that
// openai 7.80.0 and @anthropic-ai/sdk 0.71.2 set in buildHeaders (src/client.ts) and getPlatformHeaders
// (src/internal/detect-platform.ts), as a browser writes them: lower case, sorted, without accept, which needs no
// leave. Neither sends its own user-agent in this list; a browser that does is not let through by it.
func TestOrigins_PreflightOfTheUsualLibraries(t *testing.T) {
	h, _ := browser(t, true)
	stainless := "x-stainless-arch,x-stainless-helper-method,x-stainless-lang,x-stainless-os," +
		"x-stainless-package-version,x-stainless-retry-count,x-stainless-runtime,x-stainless-runtime-version," +
		"x-stainless-timeout"
	for _, c := range []struct{ library, path, asks string }{
		{"openai", "/huginn/v1/chat/completions", "authorization,content-type,openai-organization,openai-project," + stainless},
		{"openai", "/huginn/v1/responses", "authorization,content-type," + stainless},
		{"anthropic", "/huginn/p/fake/v1/messages", "anthropic-beta,anthropic-dangerous-direct-browser-access," +
			"anthropic-version,authorization,content-type," + stainless},
	} {
		res, _ := h.from(http.MethodOptions, c.path, listed, "", "", "Access-Control-Request-Method", http.MethodPost,
			"Access-Control-Request-Headers", c.asks)
		assert.Equal(t, http.StatusNoContent, res.StatusCode, c.library)
		assert.Equal(t, listed, res.Header.Get(allowed), c.library)
		assert.Equal(t, strings.Split(c.asks, ","), strings.Split(res.Header.Get("Access-Control-Allow-Headers"), ", "), c.library)
	}
}
