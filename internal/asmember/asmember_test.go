package asmember

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A client of a member's token can do no more than the reads that it was made for.
func TestClient_OnlyTheNamedReads(t *testing.T) {
	seen := 0
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { assert.Fail(t, "another host was asked") }))
	t.Cleanup(other.Close)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen++
		if r.URL.Query().Has("away") {
			http.Redirect(w, r, other.URL+"/base/a", http.StatusTemporaryRedirect)
		}
	}))
	t.Cleanup(s.Close)
	c, err := Client(s.URL+"/base/", 1, func(path string) bool { return path == "/a" })
	require.NoError(t, err)
	t.Cleanup(c.CloseIdleConnections)
	try := func(method, address, body string) (int, error) {
		r, err := http.NewRequestWithContext(t.Context(), method, address, strings.NewReader(body))
		require.NoError(t, err)
		if body == "" {
			r.Body = nil
		}
		resp, err := c.Do(r)
		if err != nil {
			return 0, err
		}
		return resp.StatusCode, resp.Body.Close()
	}
	status, err := try("GET", s.URL+"/base/a", "")
	require.NoError(t, err)
	assert.Equal(t, 200, status)
	status, err = try("GET", s.URL+"/base/a?away", "")
	require.NoError(t, err)
	assert.Equal(t, 307, status, "a redirect is not followed")
	base, _ := url.Parse(s.URL)
	for _, x := range [][3]string{{"POST", "/base/a", ""}, {"HEAD", "/base/a", ""}, {"DELETE", "/base/a", ""}, {"GET", "/base/a", "a body"},
		{"GET", "/a", ""}, {"GET", "/base/b", ""}, {"GET", "/base/a/", ""}, {"GET", "/base/a/../b", ""}, {"GET", "/base/%61", ""}} {
		_, err = try(x[0], s.URL+x[1], x[2])
		require.ErrorIs(t, err, ErrNotAllowed, x)
	}
	for _, address := range []string{"http://localhost:" + base.Port() + "/base/a", "https://" + base.Host + "/base/a", other.URL + "/base/a", "http://u@" + base.Host + "/base/a"} {
		_, err = try("GET", address, "")
		require.ErrorIs(t, err, ErrNotAllowed, address)
	}
	assert.Equal(t, 2, seen)
	assert.Nil(t, c.Transport.(*only).next.Proxy, "no proxy of the environment gets the token")
	for _, bad := range []string{"", "huginn", "ftp://a", "http://", ":"} {
		_, err := Client(bad, 1, nil)
		assert.Error(t, err, bad)
	}
}

func TestToken(t *testing.T) {
	for header, want := range map[string]string{"": "", "Bearer": "", "Basic abc": "", "Bearer abc": "abc", "bearer abc": "abc"} {
		r := httptest.NewRequest("GET", "/", nil)
		r.Header.Set("Authorization", header)
		assert.Equal(t, want, Token(r), header)
	}
}
