//go:build integration

package gateway

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/domain"
)

// raised is a harness whose installation may spend limit, and until an hour from the clock's now, raise.
func raisedHarness(t *testing.T, limit, raise int64) (*harness, *manual) {
	t.Helper()
	clk := atSecond(10)
	until := clk.Now().Add(time.Hour)
	h := newHarness(t, options{limit: limit, clock: clk, edit: func(rows *domain.Rows) {
		rows.Ceilings[0].RaisedCredit, rows.Ceilings[0].RaisedUntil = &raise, &until
	}})
	return h, clk
}

// However many calls come at once, what is spent and held stays within the raised limit, and passes the
// ordinary one.
func TestRaise_UnderFullLoad(t *testing.T) {
	const limit, atOnce, each = 400, 200, 3
	require.Greater(t, atOnce*each, limit, "the calls at once would not pass the limit, if nothing held them")
	h, _ := raisedHarness(t, 40, limit)
	// The machine's queue for new connections holds 128. More of them at once and it resets some, whatever the
	// server does, so the calls share 100.
	transport := &http.Transport{MaxConnsPerHost: 100, MaxIdleConnsPerHost: 100}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}
	send := func() (int, error) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, h.srv.URL+path, strings.NewReader(little))
		if err != nil {
			return 0, err
		}
		req.Header.Set("Authorization", "Bearer "+h.key)
		resp, err := client.Do(req)
		if err != nil {
			return 0, err
		}
		_, err = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode, errors.Join(err, resp.Body.Close())
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	answers := map[int]int{}
	call := func() {
		status, err := send()
		mu.Lock()
		defer mu.Unlock()
		assert.NoError(t, err)
		answers[status]++
	}
	for range atOnce {
		wg.Go(call)
	}
	// What is spent and held is read as one, again and again while the calls run.
	done, watched := make(chan struct{}), make(chan int)
	go func() {
		n := 0
		defer func() { watched <- n }()
		for {
			got := h.counted()
			assert.LessOrEqual(t, got.Settled+got.Held, int64(limit))
			n++
			select {
			case <-done:
				return
			default:
			}
		}
	}()
	wg.Wait()
	close(done)
	t.Logf("%d answers with 200 and %d with 429 of the calls at once; read %d times", answers[200], answers[429], <-watched)
	h.g.calls.Wait()
	got := h.counted()
	assert.Zero(t, got.Held)
	assert.EqualValues(t, each*answers[200], got.Settled, "each call costs what this test counts with")
	for range 200 {
		call()
	}
	h.g.calls.Wait()
	got = h.counted()
	assert.Zero(t, got.Held)
	assert.LessOrEqual(t, got.Settled, int64(limit))
	assert.Greater(t, got.Settled, int64(40))
	assert.Positive(t, answers[429])
	assert.Equal(t, atOnce+200, answers[200]+answers[429])
}

// The raise ends at its moment, for every copy, with no write and no timer.
func TestRaise_EndsAtItsMoment(t *testing.T) {
	h, clk := raisedHarness(t, 1, 1000)
	other := h.second(t)
	both := func(want int) {
		t.Helper()
		for _, copy := range []*harness{h, other} {
			resp, body := copy.call(little)
			assert.Equal(t, want, resp.StatusCode, body)
			copy.g.calls.Wait()
		}
	}
	clk.add(time.Hour - time.Millisecond)
	both(200)
	clk.add(time.Millisecond)
	both(429)
	require.Zero(t, h.counted().Held)
}
