package gateway

import (
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"

	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/driver/anthropic"
	"github.com/iRavenIO/huginn/internal/driver/gemini"
	"github.com/iRavenIO/huginn/internal/driver/openai"
	"github.com/iRavenIO/huginn/internal/meterkeys"
)

// isCode tells whether a text is the code of an error.
func isCode(s string) (ok bool) {
	defer func() { ok = recover() == nil }()
	errs.New(s)
	return true
}

// Every code that stands in the packages of a call has a row, also one that is put together before errs.New.
func TestRetry_EveryCodeHasARow(t *testing.T) {
	found := 0
	for _, folder := range []string{".", "../choose", "../driver", "../driver/*", "../guards", "../meterkeys", "../xlate", "../respcache", "../rules"} {
		files, err := filepath.Glob(folder + "/*.go")
		require.NoError(t, err)
		for _, name := range files {
			if strings.HasSuffix(name, "_test.go") || strings.HasSuffix(name, "/retry.go") || name == "retry.go" {
				continue
			}
			f, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
			require.NoError(t, err)
			ast.Inspect(f, func(n ast.Node) bool {
				if l, ok := n.(*ast.BasicLit); ok && l.Kind == token.STRING {
					if s, err := strconv.Unquote(l.Value); err == nil && isCode(s) {
						found++
						assert.Contains(t, retries, s, name)
					}
				}
				return true
			})
		}
	}
	assert.Greater(t, found, 50)
	for code, retry := range retries {
		assert.True(t, isCode(code), code)
		assert.Contains(t, []string{retryNo, retryYes, retryAfter}, retry, code)
	}
}

type still struct{ clock.Clock }

var noon = time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)

func (still) Now() time.Time { return noon }

func TestRetry_Advice(t *testing.T) {
	full := func(kind string, in time.Duration) *meterkeys.Cell {
		return &meterkeys.Cell{Kind: kind, ResetsAt: noon.Add(in)}
	}
	for name, x := range map[string]struct {
		code    string
		details map[string]any
		again   again
		full    *meterkeys.Cell
		retry   string
		after   int
	}{
		"a bad request":                     {code: "invalid_request", retry: retryNo, after: 1},
		"a body that did not arrive":        {code: "invalid_request", again: again{retry: retryYes}, retry: retryYes, after: 1},
		"a limit a minute":                  {code: "rate_limited", details: map[string]any{"retry_after": 17}, retry: retryAfter, after: 17},
		"the meter":                         {code: "meter_unavailable", retry: retryAfter, after: 1},
		"every route open":                  {code: "model_unavailable", again: again{after: 30}, retry: retryAfter, after: 30},
		"no route for it":                   {code: "model_unavailable", again: again{retry: retryNo}, retry: retryNo, after: 1},
		"a month that ends in an hour":      {code: "ceiling_reached", full: full("installation", time.Hour), retry: retryAfter, after: 3600},
		"a month that ends in two days":     {code: "ceiling_reached", full: full("installation", 48*time.Hour), retry: retryNo, after: 1},
		"a window that has ended by now":    {code: "ceiling_reached", full: full("user", -time.Second), retry: retryAfter, after: 1},
		"a run, whose ceiling has no end":   {code: "ceiling_reached", full: full(meterkeys.KindRun, time.Hour), retry: retryNo, after: 1},
		"a ceiling without a known counter": {code: "ceiling_reached", retry: retryNo, after: 1},
	} {
		c := &call{g: &Gateway{Clock: still{}}, again: x.again, full: x.full}
		retry, after := c.advise(errs.New(x.code, x.details))
		assert.Equal(t, x.retry, retry, name)
		assert.Equal(t, x.after, after, name)
	}
}

func TestRetry_OfAProvider(t *testing.T) {
	for _, x := range []struct {
		status int
		wait   string
		want   again
	}{
		{400, "9", again{retry: retryNo}}, {422, "", again{retry: retryNo}},
		{408, "", again{retry: retryAfter, after: 1}}, {429, "9", again{retry: retryAfter, after: 9}},
		{500, "-3", again{retry: retryAfter, after: 1}}, {529, "Fri, 02 Jan 2027 12:00:00 GMT", again{retry: retryAfter, after: 1}},
	} {
		assert.Equal(t, x.want, ofProvider(x.status, x.wait), "%d %s", x.status, x.wait)
	}
}

// The sign-in refuses before there is a call.
func TestRetry_BeforeTheCall(t *testing.T) {
	ask := func(path string, status int, wait string) http.Header {
		w := httptest.NewRecorder()
		APIKey(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if wait != "" {
				w.Header().Set("Retry-After", wait)
			}
			w.WriteHeader(status)
		})).ServeHTTP(w, httptest.NewRequest("POST", path, nil))
		return w.Result().Header
	}
	for _, x := range []struct {
		path               string
		status             int
		wait               string
		retry, after, done string
	}{
		{callDoors[0].path, 401, "", "no", "", "0"}, {callDoors[0].path, 503, "", "after", "1", "0"}, {callDoors[0].path, 429, "40", "after", "40", "0"},
		{"/huginn/p/openai/v1/x", 403, "", "no", "", "0"}, {modelsPath, 401, "", "no", "", "0"},
		{callDoors[0].path, 200, "", "", "", ""}, {"/huginn/v1/names", 401, "", "", "", ""},
	} {
		h := ask(x.path, x.status, x.wait)
		assert.Equal(t, []string{x.retry, x.after, x.done}, []string{h.Get("Odin-Retry"), h.Get("Retry-After"), h.Get("Odin-Tried")}, "%s %d", x.path, x.status)
	}
}

// The last event of a stream holds the three values in the details of its error, in the shape of every door.
func TestRetry_InAStream(t *testing.T) {
	g := &Gateway{Clock: still{}, Drivers: driver.NewRegistry(openai.New(), anthropic.New(), gemini.New())}
	for _, door := range []driver.Door{driver.DoorOpenAIChat, driver.DoorOpenAIResponses, driver.DoorAnthropicMessages} {
		c := &call{g: g, req: driver.Request{Door: door}, tries: []map[string]any{{}, {}}}
		c.tr.tries = []traceTry{{Route: "rte_a"}, {Route: "rte_b"}}
		e := errs.New("upstream_error")
		body := string(c.errorBody(c.inStream(e)))
		assert.Contains(t, body, `"details":{"retry":"after","retry_after":1,"tried":2,"tried_others":true}`, door)
		assert.Empty(t, e.Details, "the error itself stays as it was")
		assert.Equal(t, retryAfter, c.retry)
	}
}
