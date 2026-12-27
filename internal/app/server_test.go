package app

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A connection that sends no next request is ended, and an answer that streams for longer than that is not cut.
func TestNewServer_IdleEndsAndAStreamDoesNot(t *testing.T) {
	was := idleFor
	idleFor = 100 * time.Millisecond
	t.Cleanup(func() { idleFor = was })
	s := newServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for range 6 {
			_, _ = io.WriteString(w, "piece\n")
			_ = http.NewResponseController(w).Flush()
			if r.URL.Path == "/stream" {
				time.Sleep(80 * time.Millisecond)
			}
		}
	}))
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = s.Serve(l) }()
	t.Cleanup(func() { _ = s.Close() })
	c, err := net.Dial("tcp", l.Addr().String())
	require.NoError(t, err)
	defer func() { _ = c.Close() }()
	require.NoError(t, c.SetDeadline(time.Now().Add(5*time.Second)))
	read := bufio.NewReader(c)
	for _, path := range []string{"/stream", "/short"} {
		_, err = io.WriteString(c, "GET "+path+" HTTP/1.1\r\nHost: x\r\n\r\n")
		require.NoError(t, err)
		resp, err := http.ReadResponse(read, nil)
		require.NoError(t, err)
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		assert.Len(t, body, 36, path)
	}
	_, err = read.ReadByte()
	assert.ErrorIs(t, err, io.EOF, "the idle connection is closed by the server")
}
