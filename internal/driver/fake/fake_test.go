package fake

import (
	"context"
	"net/http"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/driver"
)

// left counts the goroutines that serve or use an HTTP connection.
func left() bool {
	buf := make([]byte, 1<<20)
	s := string(buf[:runtime.Stack(buf, true)])
	return strings.Contains(s, "persistConn") || strings.Contains(s, "net/http.(*conn).serve") || strings.Contains(s, "driver/openai.")
}

func TestCancel_StopsTheCallAndLeavesNoGoroutine(t *testing.T) {
	s := NewServer()
	defer s.Close()
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	s.Script(Answer{Events: []string{`{"choices":[{"delta":{"content":"a"}}]}`}, Stall: true})
	d := NewDriver()
	req := driver.Request{Door: driver.DoorOpenAIChat, Stream: true, Body: []byte(`{"model":"a","stream":true}`)}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out, err := d.Build(ctx, req, s.Target("up"))
	require.NoError(t, err)
	resp, err := client.Do(out)
	require.NoError(t, err)
	a, err := d.Read(req, resp)
	require.NoError(t, err)
	_, text, done, err := a.Next()
	require.NoError(t, err)
	require.Equal(t, "a", text)
	require.False(t, done)
	cancel()
	_, _, done, err = a.Next()
	require.True(t, done)
	require.Equal(t, context.Canceled, err)
	require.True(t, a.Usage().Estimated)
	require.NoError(t, a.Close())
	// The stalled handler ends only when the connection is closed. A leak spins until the run's limit.
	for left() {
		runtime.Gosched()
	}
}

func TestServer_ScriptedAnswers(t *testing.T) {
	s := NewServer()
	defer s.Close()
	d := NewDriver()
	require.Equal(t, "fake", d.Name())
	require.Equal(t, []string{"fake"}, driver.NewRegistry(d).Names())
	wait := make(chan struct{})
	close(wait)
	s.Script(Answer{Status: 500, Body: "{}", Wait: wait}, Answer{Events: []string{"[DONE]"}, Cut: true})
	req := driver.Request{Door: driver.DoorOpenAIChat, Body: []byte(`{"model":"a"}`)}
	for _, want := range []driver.Outcome{driver.RetrySameRoute, driver.OK, driver.OK} {
		out, err := d.Build(context.Background(), req, s.Target("up"))
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(out)
		require.NoError(t, err)
		require.Equal(t, want, d.Classify(resp, nil))
		require.NoError(t, resp.Body.Close())
	}
	require.Len(t, s.Asked(), 3)
	require.JSONEq(t, `{"model":"up"}`, string(s.Asked()[0].Body))
}
