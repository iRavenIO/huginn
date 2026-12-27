package arrive

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// conn notes until when it may be read.
type conn struct {
	*httptest.ResponseRecorder
	until []time.Time
}

func (c *conn) SetReadDeadline(t time.Time) error { c.until = append(c.until, t); return nil }

func TestWithin_EndsWhenTheBodyIsThere(t *testing.T) {
	for name, x := range map[string]struct {
		body  io.Reader
		reads int64
		want  []bool // whether each time that is set is an end
	}{
		"read to its end":    {strings.NewReader("abc"), 10, []bool{true, false}},
		"refused in between": {strings.NewReader("abc"), 2, []bool{true}},
		"not read":           {strings.NewReader("abc"), 0, []bool{true}},
		"none":               {http.NoBody, 10, nil},
		"nil":                {nil, 10, nil},
	} {
		c := &conn{ResponseRecorder: httptest.NewRecorder()}
		Within(time.Minute, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, x.reads))
			_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, x.reads-3))
		})).ServeHTTP(c, httptest.NewRequest("POST", "/", x.body))
		var got []bool
		for _, at := range c.until {
			got = append(got, !at.IsZero())
		}
		assert.Equal(t, x.want, got, name)
	}
}

// On a real connection a body that stops half way is given up, and so is the connection.
func TestWithin_StalledBody(t *testing.T) {
	refused := make(chan error, 1)
	s := httptest.NewServer(Within(50*time.Millisecond, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, err := io.ReadAll(r.Body)
		refused <- err
		w.WriteHeader(http.StatusBadRequest)
	})))
	t.Cleanup(s.Close)
	c, err := net.Dial("tcp", s.Listener.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	require.NoError(t, c.SetDeadline(time.Now().Add(30*time.Second)))
	_, err = io.WriteString(c, "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 100\r\n\r\nabc")
	require.NoError(t, err)
	answer, err := io.ReadAll(c)
	require.NoError(t, err, "the connection was held open")
	assert.Contains(t, string(answer), "400 Bad Request")
	var late net.Error
	require.ErrorAs(t, <-refused, &late)
	assert.True(t, late.Timeout())
}
