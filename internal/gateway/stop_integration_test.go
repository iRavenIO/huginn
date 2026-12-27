//go:build integration

package gateway

import (
	"bytes"
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"

	"github.com/iRavenIO/huginn/internal/meterkeys"
)

// refusing tells when a publish was refused.
type refusing struct {
	queue.Publisher
	refused chan struct{}
}

func (r refusing) Publish(ctx context.Context, subject string, actor queue.Actor, data any) error {
	err := r.Publisher.Publish(ctx, subject, actor, data)
	if err != nil {
		select {
		case r.refused <- struct{}{}:
		default:
		}
	}
	return err
}

// A service that stops while the queue is down goes on trying for as long as it has, so that a queue that
// comes back meanwhile takes the records.
func TestStop_TriesAgainWhileThereIsTime(t *testing.T) {
	h := newHarness(t, options{})
	refused := make(chan struct{}, 1)
	h.g.Queue = refusing{h.queue, refused}
	h.queue.SetDown(true)
	resp, body := h.call(chat)
	require.Equal(t, 200, resp.StatusCode, body)
	<-refused // by the call itself

	calls, cancel := context.WithDeadline(context.Background(), time.Now().Add(20*time.Second))
	defer cancel()
	done := make(chan struct{})
	go func() { h.g.Stop(calls, time.Second); close(done) }()
	<-refused // by the stop
	h.queue.SetDown(false)
	<-done
	assert.Zero(t, h.g.Waiting())
	assert.Zero(t, h.g.Lost())
	h.once(1)
}

// What the queue did not take in time is parked, and published once the queue is there.
func TestStop_ParksWhatTheQueueDidNotTake(t *testing.T) {
	h := newHarness(t, options{})
	h.queue.SetDown(true)
	for range 2 {
		resp, body := h.call(chat)
		require.Equal(t, 200, resp.StatusCode, body)
	}
	over, cancel := context.WithCancel(context.Background())
	cancel()
	h.g.Stop(over, time.Millisecond)
	assert.Zero(t, h.g.Lost())
	parked, err := h.g.Meter.Parked(t.Context(), 0)
	require.NoError(t, err)
	require.Len(t, parked, 2)
	for _, record := range parked {
		assert.NotContains(t, record, "hello")
	}

	h.queue.SetDown(false)
	h.g.publishParked(t.Context())
	h.once(2)
	parked, err = h.g.Meter.Parked(t.Context(), 0)
	require.NoError(t, err)
	assert.Empty(t, parked)
}

// With the queue and the cache both away something is lost, and told: how many, and what they cost.
func TestStop_TellsWhatIsLost(t *testing.T) {
	h := newHarness(t, options{})
	broken := &switching{Client: h.cache}
	var err error
	h.g.Meter, err = meterkeys.New(broken, clock.System{})
	require.NoError(t, err)
	var logs bytes.Buffer
	logx.Setup(&logs, "huginn", false)
	t.Cleanup(func() { logx.Setup(os.Stdout, "", false) })
	h.queue.SetDown(true)
	for range 2 {
		resp, body := h.call(chat)
		require.Equal(t, 200, resp.StatusCode, body)
	}
	broken.down.Store(true)
	over, cancel := context.WithCancel(context.Background())
	cancel()
	h.g.Stop(over, time.Millisecond)
	assert.Equal(t, 2, h.g.Lost())
	assert.Contains(t, logs.String(), `"msg":"gateway.settlement_lost"`)
	assert.Contains(t, logs.String(), `"msg":"gateway.records_lost","service":"huginn","count":2`)
	assert.Contains(t, logs.String(), `"msg":"gateway.credits_lost"`)
	assert.NotContains(t, logs.String(), "hello")
}
