//go:build integration

package gateway

import (
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/driver/fake"
	"github.com/iRavenIO/huginn/internal/meterkeys"
	"github.com/iRavenIO/odin/pkg/credential"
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
	run, err := h.meter.Run(h.t.Context(), owner, tag, 0, true)
	require.NoError(h.t, err)
	cell := run.Cell
	require.Positive(h.t, cell.Limit)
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
	_, made, err := capped(h.meter.Run(t.Context(), keyID(key), "one", 700, false))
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
	assert.Contains(t, body, `"permission":"huginn.ceiling.run"`)
	assert.Empty(t, h.a.Asked(), "it is not served without a ceiling")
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
	cell, made, err := capped(h.meter.Run(t.Context(), "usr_x", "kept", 10, false))
	require.NoError(t, err)
	require.True(t, made)
	assert.WithinDuration(t, time.Now().Add(meterkeys.RunLife), cell.ResetsAt, time.Minute)
	cell, made, err = capped(h.meter.Run(t.Context(), "usr_x", "kept", 20, false))
	require.NoError(t, err)
	require.True(t, made)
	assert.Equal(t, int64(10), cell.Limit, "the first holds")
	_, made, err = capped(h.meter.Run(t.Context(), "usr_x", "looked", 20, true))
	require.NoError(t, err)
	assert.True(t, made, "a look tells what a call would be held in")
	_, made, err = capped(h.meter.Run(t.Context(), "usr_x", "looked", 0, false))
	require.NoError(t, err)
	assert.False(t, made, "a look writes nothing")
}

func TestRun_Try(t *testing.T) {
	h := newHarness(t, options{})
	x := h.trier()
	const tags = `"tags":{"run":"tried"}`
	user := h.user(t, nil)
	_, made, err := capped(h.meter.Run(t.Context(), user, "tried", 3, false))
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

// capped gives the cell of a run and whether it has a ceiling.
func capped(run meterkeys.RunState, err error) (meterkeys.Cell, bool, error) {
	return run.Cell, run.Cell.Limit > 0, err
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

// Every answer to a call of a run with a ceiling says the amount and what is left of it.
func TestRun_ToldBack(t *testing.T) {
	h := cachedName(t, "shared", options{}, guarded("grd_1", 10, "input", "refuse", "hold", `{"detector":"words","words":["forbidden"]}`))
	h.a.Script(saying("one"), streamAnswer("two"))
	key := h.apiKey(t, nil, "huginn.call", "huginn.ceiling.run")
	const all = 1000000
	told := func(tag, body string, header ...string) (resp *http.Response, answer string, left int64) {
		t.Helper()
		resp = h.request(t.Context(), key, path, body, append([]string{"odin-tag-run", tag}, header...)...)
		answer = read(t, resp)
		require.Equal(t, strconv.Itoa(all), resp.Header.Get("Odin-Run-Ceiling-In-Force"), answer)
		left, err := strconv.ParseInt(resp.Header.Get("Odin-Run-Ceiling-Left"), 10, 64)
		require.NoError(t, err)
		return resp, answer, left
	}
	first := []string{"odin-run-ceiling", strconv.Itoa(all)}

	resp, answer, left := told("one", chat, first...)
	require.Equal(t, 200, resp.StatusCode, answer)
	assert.Less(t, left, int64(all), "what this call holds is not left")
	_, amounts := h.runCounted(keyID(key), "one")
	assert.Positive(t, amounts.Settled)

	resp, _, left = told("one", chat)
	assert.Equal(t, "hit", resp.Header.Get("Odin-Cache"))
	assert.Equal(t, all-amounts.Settled, left, "a kept answer costs nothing")
	resp, _, left = told("two", chat, first...)
	assert.Equal(t, "hit", resp.Header.Get("Odin-Cache"))
	assert.EqualValues(t, all, left)

	resp, answer, left = told("one", streamed)
	require.Equal(t, 200, resp.StatusCode, answer)
	assert.Less(t, left, all-amounts.Settled)
	_, amounts = h.runCounted(keyID(key), "one")
	resp, answer, left = told("one", strings.Replace(chat, "hello", "forbidden", 1))
	assert.Equal(t, 400, resp.StatusCode, answer)
	assert.Equal(t, all-amounts.Settled, left, "a refusal says it too")

	resp = h.request(t.Context(), key, path, chat)
	_ = read(t, resp)
	assert.Empty(t, resp.Header.Get("Odin-Run-Ceiling-In-Force"), "a call without a run")
	assert.Empty(t, resp.Header.Get("Odin-Run-Ceiling-Left"))

	h.g.calls.Wait()
	cell, _ := h.runCounted(keyID(key), "one")
	row := h.records()[0]
	assert.Equal(t, cell.ID, row["run"])
	assert.EqualValues(t, all, row["run_ceiling"])
}

// What a guard asks a model is held against the ceiling of the run of the guarded call.
func TestRun_AGuardsCallCounts(t *testing.T) {
	h := judged(t, options{}, onInput("refuse", "refuse"))
	h.b.Script(says(passes))
	key := h.apiKey(t, nil, "huginn.call", "huginn.ceiling.run")
	status, body := h.ofRun(key, "small", "odin-run-ceiling", "1")
	require.Equal(t, 429, status, body)
	assert.Contains(t, body, `"subject_kind":"run"`)
	assert.Empty(t, h.b.Asked())

	status, body = h.send(key, chat, "odin-tag-run", "large", "odin-run-ceiling", "1000000")
	require.Equal(t, 200, status, body)
	_, amounts := h.runCounted(keyID(key), "large")
	calls, guards := h.rowsByDoor(t)
	var spent, judging float64
	for _, r := range calls {
		spent += r["credits"].(float64)
	}
	for _, r := range guards {
		judging += r["guard_credits"].(float64)
	}
	assert.Positive(t, judging)
	assert.EqualValues(t, spent+judging, amounts.Settled)
}

// What the service that began a run has fixed for it holds for the run and for every run that it started.
func TestRun_WithAFrame(t *testing.T) {
	h := newHarness(t, options{})
	const user, service = "usr_01haaaaaaaaaaaaaaaaaaaaaaa", "kcl_01haaaaaaaaaaaaaaaaaaaaaaa"
	h.issuer.User(t, user, nil)
	of := func(run string, scopes ...string) string {
		return h.issuer.Run(t, user, run, map[string]any{"service": service}, append(scopes, "huginn.call")...)
	}
	child := func(run string) string {
		return h.issuer.Run(t, user, run, map[string]any{"service": service, "parent": "slr_1", "parent_grant": "rgr_01arz3ndektsv4rrffq69g5fav"}, "huginn.call")
	}
	frame := func(run string, f meterkeys.Frame) {
		require.NoError(t, h.meter.SetFrame(t.Context(), meterkeys.RunID(meterkeys.OfService(service, run)), f))
	}

	held := func(run string) int64 {
		got, err := h.meter.Run(t.Context(), credential.Run, service+"\x00"+run, 0, true)
		require.NoError(t, err)
		amounts, err := h.meter.State(t.Context(), []meterkeys.Cell{got.Cell})
		require.NoError(t, err)
		return amounts[0].Held
	}
	first, release := make(chan struct{}), make(chan struct{})
	h.a.Script(fake.Answer{Wait: first, Body: `{"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":200}}`})
	for range 10 {
		h.a.Script(fake.Answer{Wait: release, Body: `{"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":200}}`})
	}

	// What one call holds.
	frame("slr_0", meterkeys.Frame{Credits: 1 << 30})
	var done sync.WaitGroup
	done.Go(func() { h.ofRun(of("slr_0"), "any") })
	for len(h.a.Asked()) == 0 && t.Context().Err() == nil {
		runtime.Gosched()
	}
	one := held("slr_0")
	close(first)
	done.Wait()
	require.Positive(t, one)

	// Ten lines at once from a run and two children, each of which holds a fifth of the ceiling: five pass.
	frame("slr_1", meterkeys.Frame{Credits: 5 * one})
	frame("slr_2", meterkeys.Frame{Credits: 1 << 30}) // that of a child counts for nothing
	lines := []string{of("slr_1"), child("slr_2"), child("slr_3")}
	var mu sync.Mutex
	statuses := map[int]int{}
	for n := range 10 {
		done.Go(func() {
			status, _ := h.ofRun(lines[n%3], "any")
			mu.Lock()
			statuses[status]++
			mu.Unlock()
		})
	}
	for t.Context().Err() == nil {
		mu.Lock()
		refused := statuses[429]
		mu.Unlock()
		if len(h.a.Asked())-1+refused == 10 {
			break
		}
		runtime.Gosched()
	}
	close(release)
	done.Wait()
	require.Equal(t, map[int]int{200: 5, 429: 5}, statuses)

	// The header is served with the amount of the frame alone.
	h.spends(1)
	status, body := h.ofRun(of("slr_0", "huginn.ceiling.run"), "any", "odin-run-ceiling", strconv.Itoa(1<<30))
	require.Equal(t, 200, status, body)
	status, body = h.ofRun(of("slr_0", "huginn.ceiling.run"), "any", "odin-run-ceiling", "5")
	require.Equal(t, 409, status, body)
	require.Contains(t, body, "frame_fixed")

	// Only the routes of the frame serve, and without one left the answer says why.
	frame("slr_5", meterkeys.Frame{Only: []string{"beta/*"}})
	before := len(h.b.Asked())
	h.b.Script(fake.Answer{Body: `{"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":2}}`})
	status, body = h.ofRun(of("slr_5"), "any")
	require.Equal(t, 200, status, body)
	require.Len(t, h.b.Asked(), before+1)
	frame("slr_6", meterkeys.Frame{Only: []string{"gamma/*"}})
	status, body = h.ofRun(of("slr_6"), "any")
	require.Equal(t, 503, status, body)
	require.Contains(t, body, `"reason":"frame"`)

	h.g.calls.Wait()
	found := false
	for _, row := range h.records() {
		if row["run"] == meterkeys.RunID(credential.Run, service+"\x00slr_5") {
			found = true
			require.EqualValues(t, 0, row["run_ceiling"])
		}
	}
	require.True(t, found, "the record of a run without a ceiling names it too")
}
