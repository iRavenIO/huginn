//go:build integration

package gateway

import (
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/driver/fake"
	"github.com/iRavenIO/huginn/internal/meterkeys"
)

const runPrompt = `{"model":"house","prompt":"a","max_tokens":50,"n":4}`

func (h *harness) ofRun(key, tag string, header ...string) (int, string) {
	h.t.Helper()
	resp := h.request(h.t.Context(), key, completions, runPrompt, append([]string{"odin-tag-run", tag}, header...)...)
	return resp.StatusCode, read(h.t, resp)
}

func (h *harness) spends(n int) {
	for range n {
		h.a.Script(fake.Answer{Body: `{"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":200}}`})
	}
}

func (h *harness) runCounted(owner, tag string) (meterkeys.Cell, meterkeys.Amounts) {
	h.t.Helper()
	h.g.calls.Wait()
	cell, ok, err := h.meter.Run(h.t.Context(), owner, tag, 0, true)
	require.NoError(h.t, err)
	require.True(h.t, ok)
	amounts, err := h.meter.State(h.t.Context(), []meterkeys.Cell{cell})
	require.NoError(h.t, err)
	return cell, amounts[0]
}

func TestRun_HeldAgainstItsCeiling(t *testing.T) {
	h := newHarness(t, options{})
	h.spends(20)
	const one, two = "usr_01haaaaaaaaaaaaaaaaaaaaaaa", "usr_01hbbbbbbbbbbbbbbbbbbbbbbb"
	key := h.apiKey(t, map[string]any{"user": one}, "huginn.call", "huginn.ceiling.run")
	without := h.apiKey(t, map[string]any{"user": one}, "huginn.call")
	other := h.apiKey(t, map[string]any{"user": two}, "huginn.call")

	status, body := h.ofRun(key, "first", "odin-run-ceiling", "1000")
	require.Equal(t, 200, status, body)
	// A later amount is not taken, and a call without the header is held all the same.
	var stopped string
	for range 8 {
		status, body = h.ofRun(key, "first", "odin-run-ceiling", "100000000")
		if status != 200 {
			stopped = body
			break
		}
	}
	assert.Equal(t, 429, status, stopped)
	assert.Contains(t, stopped, `"code":"ceiling_reached"`)
	assert.Contains(t, stopped, `"subject_kind":"run"`)
	status, body = h.ofRun(without, "first")
	assert.Equal(t, 429, status, "another key of the user: "+body)
	cell, amounts := h.runCounted(one, "first")
	assert.Equal(t, int64(1000), cell.Limit)
	assert.LessOrEqual(t, amounts.Settled, int64(1000))
	assert.Positive(t, amounts.Settled)
	assert.Zero(t, amounts.Held)

	status, body = h.ofRun(without, "second")
	assert.Equal(t, 200, status, "another run: "+body)
	status, body = h.ofRun(other, "first")
	assert.Equal(t, 200, status, "another user's run of the same name: "+body)
}

func TestRun_FourAtOnce(t *testing.T) {
	h := newHarness(t, options{})
	key := h.apiKey(t, nil, "huginn.call", "huginn.ceiling.run")
	release := make(chan struct{})
	for range 5 {
		h.a.Script(fake.Answer{Wait: release, Body: `{"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":200}}`})
	}
	// The ceiling is there before the four, so that none of them is the first.
	_, made, err := h.meter.Run(t.Context(), keyID(key), "one", 700, false)
	require.NoError(t, err)
	require.True(t, made)
	var done sync.WaitGroup
	var mu sync.Mutex
	statuses := map[int]int{}
	for range 4 {
		done.Go(func() {
			status, _ := h.ofRun(key, "one")
			mu.Lock()
			statuses[status]++
			mu.Unlock()
		})
	}
	for {
		mu.Lock()
		refused := statuses[429]
		mu.Unlock()
		if len(h.a.Asked())+refused == 4 || t.Context().Err() != nil {
			break
		}
		runtime.Gosched()
	}
	close(release)
	done.Wait()
	_, amounts := h.runCounted(keyID(key), "one")
	assert.LessOrEqual(t, amounts.Settled, int64(700), statuses)
	assert.Positive(t, statuses[200], statuses)
	assert.Positive(t, statuses[429], statuses)
}

func TestRun_Header(t *testing.T) {
	h := newHarness(t, options{limit: 1000})
	h.spends(4)
	key := h.apiKey(t, nil, "huginn.call", "huginn.ceiling.run")

	status, body := h.ofRun(h.key, "mine", "odin-run-ceiling", "1")
	assert.Equal(t, 403, status, body)
	assert.Contains(t, body, `"code":"forbidden"`)
	status, body = h.ofRun(h.key, "mine")
	assert.Equal(t, 200, status, "no ceiling was made: "+body)

	for _, value := range []string{"0", "-1", "1.5", "many"} {
		status, body = h.ofRun(key, "mine", "odin-run-ceiling", value)
		assert.Equal(t, 400, status, "%s %s", value, body)
		assert.Contains(t, body, `"field":"odin-run-ceiling"`)
	}
	status, body = h.send(key, chat, "odin-run-ceiling", "5")
	assert.Equal(t, 400, status, body)
	assert.Contains(t, body, `"field":"odin-tag-run"`)

	// The ceilings of the installation hold as before, however high the run's is.
	status, body = h.ofRun(key, "high", "odin-run-ceiling", "100000000")
	for range 8 {
		if status != 200 {
			break
		}
		h.spends(1)
		status, body = h.ofRun(key, "high")
	}
	assert.Equal(t, 429, status, body)
	assert.Contains(t, body, `"subject_kind":"installation"`)
}

func TestRun_CellLastsADayAfterTheLastCall(t *testing.T) {
	h := newHarness(t, options{})
	cell, made, err := h.meter.Run(t.Context(), "usr_x", "kept", 10, false)
	require.NoError(t, err)
	require.True(t, made)
	assert.WithinDuration(t, time.Now().Add(meterkeys.RunLife), cell.ResetsAt, time.Minute)
	cell, made, err = h.meter.Run(t.Context(), "usr_x", "kept", 20, false)
	require.NoError(t, err)
	require.True(t, made)
	assert.Equal(t, int64(10), cell.Limit, "the first holds")
	_, made, err = h.meter.Run(t.Context(), "usr_x", "looked", 20, true)
	require.NoError(t, err)
	assert.True(t, made, "a look tells what a call would be held in")
	_, made, err = h.meter.Run(t.Context(), "usr_x", "looked", 0, false)
	require.NoError(t, err)
	assert.False(t, made, "a look writes nothing")
}

func TestRun_Try(t *testing.T) {
	h := newHarness(t, options{})
	x := h.trier()
	const tags = `"tags":{"run":"tried"}`
	user := h.user(t, nil)
	_, made, err := h.meter.Run(t.Context(), user, "tried", 3, false)
	require.NoError(t, err)
	require.True(t, made)
	mine := `{"kind":"user","user":"` + user + `"}`
	before := h.keys()
	got := x.try(asking(chat, mine, tags))
	require.Equal(t, "ceiling_reached", got.Error.Code)
	var run bool
	for _, c := range got.Ceilings {
		if c.SubjectKind == "run" {
			run = true
			assert.True(t, c.Stops)
			assert.Equal(t, int64(3), c.Limit)
			assert.Empty(t, c.SubjectID)
		}
	}
	assert.True(t, run)

	// A try tells what the header of a first call would do, and makes no ceiling.
	const right = `{"kind":"key","scopes":["huginn.call","huginn.ceiling.run"]}`
	header := func(v string) string { return `"headers":{"odin-run-ceiling":"` + v + `"}` }
	got = x.try(asking(chat, right, `"tags":{"run":"new"}`, header("3")))
	assert.Equal(t, "ceiling_reached", got.Error.Code)
	got = x.try(asking(chat, anApp, `"tags":{"run":"new"}`, header("3")))
	assert.Equal(t, "forbidden", got.Error.Code)
	got = x.try(asking(chat, right, `"tags":{"run":"new"}`, header("many")))
	assert.Equal(t, "invalid_request", got.Error.Code)
	assert.Contains(t, string(got.Error.Details), "odin-run-ceiling")
	got = x.try(asking(chat, right, header("3")))
	assert.Contains(t, string(got.Error.Details), "odin-tag-run")
	unchanged(t, before, h.keys())
}

// A run with a credential of its own is known by it. It and the runs that it started spend from one ceiling.
func TestRun_WithACredential(t *testing.T) {
	h := newHarness(t, options{})
	h.spends(20)
	const user, service, other = "usr_01haaaaaaaaaaaaaaaaaaaaaaa", "kcl_01haaaaaaaaaaaaaaaaaaaaaaa", "kcl_01hbbbbbbbbbbbbbbbbbbbbbbb"
	h.issuer.User(t, user, nil)
	run := h.issuer.Run(t, user, "slr_1", map[string]any{"service": service}, "huginn.call", "huginn.ceiling.run")
	child := h.issuer.Run(t, user, "slr_2", map[string]any{"service": service, "parent": "slr_1", "parent_grant": "rgr_01arz3ndektsv4rrffq69g5fav"},
		"huginn.call")

	status, body := h.ofRun(run, "any", "odin-run-ceiling", "1000")
	require.Equal(t, 200, status, body)
	status, body = h.ofRun(child, "own", "odin-run-ceiling", "100000000")
	require.Equal(t, 403, status, "it has no right to a ceiling: "+body)
	for range 8 {
		if status, body = h.ofRun(child, "own"); status != 200 {
			break
		}
	}
	require.Equal(t, 429, status, body)
	require.Contains(t, body, `"subject_kind":"run"`)
	status, _ = h.ofRun(run, "another word")
	require.Equal(t, 429, status)

	status, body = h.ofRun(h.issuer.Run(t, user, "slr_3", map[string]any{"service": service}, "huginn.call"), "any")
	require.Equal(t, 200, status, "another run: "+body)
	status, body = h.ofRun(h.issuer.Run(t, user, "slr_1", map[string]any{"service": other}, "huginn.call"), "any")
	require.Equal(t, 200, status, "the run of the same name at another service: "+body)
	status, body = h.ofRun(h.issuer.Run(t, user, "slr_4", nil, "muninn.user"), "any")
	require.Equal(t, 403, status, body)

	h.g.calls.Wait()
	rows := h.records()
	require.NotEmpty(t, rows)
	require.Equal(t, []any{user, "", service, "user_key"}, []any{rows[0]["user"], rows[0]["key"], rows[0]["client"], rows[0]["caller"]})
}
