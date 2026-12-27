//go:build integration

package gateway

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/driver/fake"
)

const completions = "/huginn/p/fake/completions"

// textTokens is what the gateway counts for the input of a native body.
func textTokens(body string) int64 { return driver.CharTokens(int64(len(body))) }

// heldFor is what is held while the provider works on a call.
func (h *harness) heldFor(url, body string) int64 {
	h.t.Helper()
	release := make(chan struct{})
	h.a.Script(fake.Answer{Wait: release})
	before := len(h.a.Asked())
	status := make(chan int, 1)
	go func() {
		resp := h.request(h.t.Context(), h.key, url, body)
		_ = read(h.t, resp)
		status <- resp.StatusCode
	}()
	for len(h.a.Asked()) == before {
		select {
		case s := <-status:
			h.t.Fatalf("answered %d before the provider was asked", s)
		default:
			runtime.Gosched()
		}
	}
	held := h.counted().Held
	close(release)
	require.Equal(h.t, 200, <-status)
	h.g.calls.Wait()
	return held
}

func TestHold_CoversEveryAnswer(t *testing.T) {
	h := newHarness(t, options{})
	// The output of the model is 1000 tokens, at 2 credits each; the default is 100.
	for _, c := range []struct {
		url, body string
		output    int64
	}{
		{path, `{"model":"house","n":3,"messages":[]}`, 300},
		{path, `{"model":"house","n":2,"max_tokens":5000,"messages":[]}`, 2000},
		{completions, `{"model":"house","prompt":"a","max_tokens":1e3}`, 1000},
		{completions, `{"model":"house","prompt":"a","max_tokens":10,"n":4}`, 40},
		{completions, `{"model":"house","prompt":"a","max_tokens":10,"n":2,"best_of":5}`, 50},
		{completions, `{"model":"house","prompt":["a","b","c"],"max_tokens":10,"n":2}`, 60},
		{completions, `{"model":"house","prompt":[1,2,3],"max_tokens":10}`, 10},
		{completions, `{"model":"house","prompt":[[1],[2]],"max_tokens":10}`, 20},
	} {
		input := textTokens(c.body)
		if c.url == path {
			e, err := fake.NewDriver().Estimate(driver.Request{Door: driver.DoorOpenAIChat, Body: []byte(c.body)})
			require.NoError(t, err)
			input = e.InputTokens
		}
		assert.Equal(t, input+2*c.output, h.heldFor(c.url, c.body), c.body)
	}
	for _, body := range []string{`{"model":"house","max_tokens":"9"}`, `{"model":"house","max_tokens":-1}`,
		`{"model":"house","n":0}`, `{"model":"house","best_of":true}`} {
		resp := h.request(t.Context(), h.key, completions, body)
		assert.Equal(t, 400, resp.StatusCode, body+read(t, resp))
	}
}

func TestHold_FiveCallsAtOnceStayUnderTheCeiling(t *testing.T) {
	h := newHarness(t, options{limit: 1000})
	body := `{"model":"house","prompt":"a","max_tokens":50,"n":4}`
	release := make(chan struct{})
	for range 5 {
		h.a.Script(fake.Answer{Wait: release, Body: `{"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":200}}`})
	}
	var done sync.WaitGroup
	var mu sync.Mutex
	statuses := map[int]int{}
	for range 5 {
		done.Go(func() {
			resp := h.request(t.Context(), h.key, completions, body)
			_ = read(t, resp)
			mu.Lock()
			statuses[resp.StatusCode]++
			mu.Unlock()
		})
	}
	// Every call is either refused or waits at the provider.
	for {
		mu.Lock()
		refused := statuses[429]
		mu.Unlock()
		if len(h.a.Asked())+refused == 5 {
			break
		}
		runtime.Gosched()
	}
	close(release)
	done.Wait()
	h.g.calls.Wait()
	assert.LessOrEqual(t, h.counted().Settled, int64(1000), statuses)
}

// send writes a request on its own connection, which the test closes when it likes.
func (h *harness) raw(length int, body string) net.Conn {
	h.t.Helper()
	conn, err := net.Dial("tcp", h.srv.Listener.Addr().String())
	require.NoError(h.t, err)
	h.t.Cleanup(func() { _ = conn.Close() })
	_, err = fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer %s\r\nContent-Length: %d\r\n\r\n%s",
		path, h.key, length, body)
	require.NoError(h.t, err)
	return conn
}

func estimated(t *testing.T, body string) int64 {
	e, err := fake.NewDriver().Estimate(driver.Request{Door: driver.DoorOpenAIChat, Body: []byte(body)})
	require.NoError(t, err)
	return e.InputTokens
}

func TestCut_WithoutUsage_CostsWhatIsHeld(t *testing.T) {
	t.Run("the caller closes the connection", func(t *testing.T) {
		h := newHarness(t, options{})
		h.a.Script(fake.Answer{Events: events("part"), Stall: true})
		conn := h.raw(len(streamed), streamed)
		lines := bufio.NewReader(conn)
		for {
			line, err := lines.ReadString('\n')
			require.NoError(t, err)
			if strings.Contains(line, "part") {
				break
			}
		}
		require.NoError(t, conn.Close())
		row := h.settledOnce()
		assert.EqualValues(t, estimated(t, streamed)+200, row["credits"])
		assert.EqualValues(t, 1, row["estimated"])
	})
	t.Run("the caller closes before the answer", func(t *testing.T) {
		h := newHarness(t, options{})
		h.a.Script(fake.Answer{Wait: make(chan struct{})})
		conn := h.raw(len(chat), chat)
		for len(h.a.Asked()) == 0 {
			runtime.Gosched()
		}
		require.NoError(t, conn.Close())
		assert.EqualValues(t, estimated(t, chat)+200, h.settledOnce()["credits"])
	})
	t.Run("an answer that ends without usage keeps the estimate of what was seen", func(t *testing.T) {
		h := newHarness(t, options{})
		h.a.Script(fake.Answer{Body: `{"choices":[{"message":{"content":"abcdef"}}]}`})
		resp, body := h.call(chat)
		require.Equal(t, 200, resp.StatusCode, body)
		assert.EqualValues(t, estimated(t, chat)+4, h.once(1)[0]["credits"])
	})
}

// settledOnce waits for the record of the one call whose caller has left.
func (h *harness) settledOnce() map[string]any {
	h.t.Helper()
	for len(h.queue.Sent(Settled)) == 0 {
		runtime.Gosched()
	}
	return h.once(1)[0]
}

func (h *harness) running() int {
	h.g.mu.Lock()
	defer h.g.mu.Unlock()
	return h.g.inflight
}

func (h *harness) rooms() (request, answer int64) {
	h.g.mu.Lock()
	defer h.g.mu.Unlock()
	return h.g.bytes, h.g.answers
}

func TestBody_RoomIsTakenAsItArrives(t *testing.T) {
	h := newHarness(t, options{})
	h.g.maxBytes = int64(len(chat)) + 10
	conn := h.raw(len(chat), "")
	for h.running() == 0 {
		runtime.Gosched()
	}
	resp, body := h.call(chat)
	assert.Equal(t, 200, resp.StatusCode, body)
	require.NoError(t, conn.Close())
	h.g.calls.Wait()
	request, _ := h.rooms()
	assert.Zero(t, request)
}

func TestBody_ThatNeverArrivesIsEnded(t *testing.T) {
	h := newHarness(t, options{})
	h.g.bodyWait = 100 * time.Millisecond
	conn := h.raw(1000, `{"model":`)
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost, URL: &url.URL{Path: path}})
	require.NoError(t, err)
	assert.Equal(t, 400, resp.StatusCode, read(t, resp))
	h.g.calls.Wait()
	request, _ := h.rooms()
	assert.Zero(t, request)
	assert.Empty(t, h.a.Asked())
}

func TestBody_SlowAndHonestIsTaken(t *testing.T) {
	h := newHarness(t, options{})
	conn := h.raw(len(chat), "")
	for i := 0; i < len(chat); i += 7 {
		_, err := io.WriteString(conn, chat[i:min(i+7, len(chat))])
		require.NoError(t, err)
		runtime.Gosched()
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost, URL: &url.URL{Path: path}})
	require.NoError(t, err)
	assert.Equal(t, 200, resp.StatusCode, read(t, resp))
	h.once(1)
}

func TestAnswer_RoomIsBounded(t *testing.T) {
	h := newHarness(t, options{})
	h.g.maxAnswers = 40
	resp, body := h.call(chat)
	assert.Equal(t, 429, resp.StatusCode, body)
	assert.Contains(t, body, "rate_limited")
	var row map[string]any = h.once(1)[0]
	assert.EqualValues(t, estimated(t, chat)+200, row["credits"])
	_, answer := h.rooms()
	assert.Zero(t, answer)

	h.g.maxAnswers = 1 << 20
	resp, body = h.call(chat)
	require.Equal(t, 200, resp.StatusCode, body)
	assert.True(t, json.Valid([]byte(body)))
	h.g.calls.Wait()
	_, answer = h.rooms()
	assert.Zero(t, answer)
}

func TestSlug_NeedsANameThatShowsItOrTheRight(t *testing.T) {
	h := newHarness(t, options{visibleTo: `["` + zero + `"]`})
	slug := strings.Replace(chat, "house", "the-model", 1)
	ask := func(token, body string) (int, string) {
		resp := h.request(t.Context(), token, path, body)
		return resp.StatusCode, read(t, resp)
	}
	outsider := h.issuer.Token(t, map[string]any{"role": "reader"})
	status, hidden := ask(outsider, slug)
	assert.Equal(t, 404, status, hidden)
	_, missing := ask(outsider, strings.Replace(chat, "house", "nothing", 1))
	assert.Equal(t, missing, hidden)
	for _, token := range []string{
		h.issuer.Token(t, map[string]any{"role": "reader", "groups": []string{zero}}),
		h.issuer.Key(t, "huginn.call", "huginn.route.any_model"),
		h.key, // an installation key without a user sees every name
	} {
		status, body := ask(token, slug)
		assert.Equal(t, 200, status, body)
	}
}
