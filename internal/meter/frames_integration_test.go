//go:build integration

package meter

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/vor/tell"

	"github.com/iRavenIO/huginn/internal/ledger"
	"github.com/iRavenIO/huginn/internal/ledger/ledgertest"
	"github.com/iRavenIO/huginn/internal/meterkeys"
)

// frames makes the table of the migration under a name of the test.
func (h *harness) frames(t *testing.T, env *testkit.Env, table string) *Frames {
	t.Helper()
	db, err := rq.Open(env.Var("ODIN_HUGINN_DB_URL"))
	require.NoError(t, err)
	var text string
	for _, part := range []string{"0006_run_frame.sql", "0007_run_frame_told.sql"} {
		one, err := os.ReadFile("../../migrations/" + part)
		require.NoError(t, err)
		text += string(one)
	}
	for _, one := range strings.Split(strings.ReplaceAll(text, "huginn_run_frame", table), ";\n") {
		if strings.TrimSpace(one) != "" {
			_, err := db.Exec(context.Background(), rq.Stmt{SQL: one})
			require.NoError(t, err)
		}
	}
	t.Cleanup(func() {
		_, err := db.Exec(context.Background(), rq.Stmt{SQL: "DROP TABLE " + table})
		assert.NoError(t, err)
	})
	return &Frames{DB: db, Tenant: h.issuer.Tenant, table: table}
}

const (
	starter      = "kcl_01haaaaaaaaaaaaaaaaaaaaaaa"
	otherStarter = "kcl_01hbbbbbbbbbbbbbbbbbbbbbbb"
)

func frameOf(run string) string { return "/huginn/v1/runs/" + run + "/frame" }

func refusal(answer map[string]any) any {
	e, _ := answer["error"].(map[string]any)
	return e["code"]
}

// seen gives what a gateway reads of a run.
func (h *harness) seen(t *testing.T, service, run string) meterkeys.RunState {
	t.Helper()
	owner, tag := meterkeys.OfService(service, run)
	got, err := h.keys.Run(t.Context(), owner, tag, 0, false)
	require.NoError(t, err)
	return got
}

func TestFrame_TheFirstHolds(t *testing.T) {
	h := newHarness(t)
	require.NoError(t, h.s.Rebuild(t.Context()))
	key := h.issuer.KeyWith(t, map[string]any{"client": starter}, frameRight)
	put := func(token, run, body string) (int, map[string]any) {
		return h.get(t, http.MethodPut, frameOf(run), token, body)
	}

	status, got := put(key, "slr_1", `{"credits":500,"only":["local/*","a/b","a/b"]}`)
	require.Equal(t, http.StatusCreated, status, got)
	assert.Equal(t, []any{"slr_1", starter, 500.0, "[a/b local/*]"}, []any{got["run"], got["service"], got["credits"], fmt.Sprint(got["only"])})
	state := h.seen(t, starter, "slr_1")
	assert.EqualValues(t, 500, state.Cell.Limit)
	assert.Equal(t, &meterkeys.Frame{Credits: 500, Only: []string{"a/b", "local/*"}}, state.Frame)

	// The same again, also in another order, and after the cache lost it.
	require.NoError(t, h.keys.DropFrame(t.Context(), state.Cell.ID))
	require.Nil(t, h.seen(t, starter, "slr_1").Frame)
	status, got = put(key, "slr_1", `{"only":["a/b","local/*"],"credits":500}`)
	require.Equal(t, http.StatusOK, status, got)
	require.NotNil(t, h.seen(t, starter, "slr_1").Frame)
	for _, body := range []string{`{"credits":501,"only":["a/b","local/*"]}`, `{"credits":500}`, `{}`} {
		status, got = put(key, "slr_1", body)
		assert.Equal(t, http.StatusConflict, status, body)
		assert.Equal(t, "frame_fixed", refusal(got), body)
	}

	// The run of the same name at another service is another one.
	status, got = put(h.issuer.KeyWith(t, map[string]any{"client": otherStarter}, frameRight), "slr_1", `{"only":["x/*"]}`)
	require.Equal(t, http.StatusCreated, status, got)
	assert.Nil(t, got["credits"])
	state = h.seen(t, otherStarter, "slr_1")
	assert.Zero(t, state.Cell.Limit)
	assert.Equal(t, []string{"x/*"}, state.Frame.Only)

	for body, field := range map[string]string{`{"calls":4}`: "calls", `{"need":["inside"]}`: "need", `{"credits":0}`: "credits", `{"credits":-1}`: "credits",
		`{"only":["a"]}`: "only", `{"only":["a b/c"]}`: "only", `{"only":[` + strings.Repeat(`"a/b",`, 32) + `"a/b"]}`: "only"} {
		status, got = put(key, "slr_2", body)
		assert.Equal(t, http.StatusBadRequest, status, body)
		e, _ := got["error"].(map[string]any)
		details, _ := e["details"].(map[string]any)
		assert.Equal(t, field, details["field"], body)
	}
	assert.Nil(t, h.seen(t, starter, "slr_2").Frame, "nothing is kept of what is refused")
	for what, token := range map[string]string{"without the right": h.issuer.KeyWith(t, map[string]any{"client": starter}, "huginn.call"),
		"a key of no client": h.issuer.Key(t, frameRight), "a person": h.issuer.Token(t, map[string]any{"role": "admin"}),
		"the run itself": h.issuer.Run(t, "usr_01haaaaaaaaaaaaaaaaaaaaaaa", "slr_2", map[string]any{"service": starter}, frameRight)} {
		status, got = put(token, "slr_2", `{"credits":5}`)
		assert.Equal(t, http.StatusForbidden, status, "%s: %v", what, got)
	}
}

// The frame and what its run has spent come back after the cache lost its data, also after a pause of days.
func TestFrame_OutlivesTheCache(t *testing.T) {
	h := newHarness(t)
	ctx := t.Context()
	require.NoError(t, h.s.Rebuild(ctx))
	key := h.issuer.KeyWith(t, map[string]any{"client": starter}, frameRight)
	for run, body := range map[string]string{"slr_1": `{"credits":100}`, "slr_2": `{"only":["a/*"]}`} {
		status, got := h.get(t, http.MethodPut, frameOf(run), key, body)
		require.Equal(t, http.StatusCreated, status, got)
	}
	const user = "usr_01haaaaaaaaaaaaaaaaaaaaaaa"
	one, two := h.seen(t, starter, "slr_1").Cell, h.seen(t, starter, "slr_2").Cell
	h.record(t, use{call: "cal_1", user: user, model: "mdl_a", run: one.ID, ceiling: 100, credits: 30, guard: 5},
		use{call: "cal_2", user: user, model: "mdl_b", run: one.ID, ceiling: 100, credits: 5},
		use{call: "cal_3", user: user, model: "mdl_b", run: two.ID, credits: 7})
	h.publish(t, use{call: "cal_4", user: user, model: "mdl_b", run: one.ID, ceiling: 100, credits: 10})

	stem := strings.TrimSuffix(h.keys.ReadyKey(), "ready")
	for _, name := range []string{"ready", "frame:" + one.ID, "frame:" + two.ID, "cell:" + one.Name()} {
		require.NoError(t, h.cache.Del(ctx, stem+name))
	}
	owner, tag := meterkeys.OfService(starter, "slr_1")
	_, err := h.keys.Run(ctx, owner, tag, 0, false)
	require.ErrorIs(t, err, meterkeys.ErrNotReady, "no call passes without its frame")
	require.NoError(t, h.s.Rebuild(ctx))
	state := h.seen(t, starter, "slr_1")
	assert.Equal(t, []int64{100, 50}, []int64{state.Cell.Limit, state.Used})
	assert.Equal(t, []string{"a/*"}, h.seen(t, starter, "slr_2").Frame.Only)

	status, got := h.get(t, http.MethodGet, frameOf("slr_1"), key, "")
	require.Equal(t, http.StatusOK, status, got)
	assert.Equal(t, []any{100.0, 50.0, 0.0, 2.0}, []any{got["credits"], got["spent_credits"], got["held_credits"], got["calls"]})
	assert.Equal(t, "[map[calls:1 credits:35 id:mdl_a] map[calls:1 credits:5 id:mdl_b]]", fmt.Sprint(got["by_model"]))
	mine, stranger := h.issuer.Token(t, map[string]any{"sub": user}), h.issuer.Token(t, nil)
	status, got = h.get(t, http.MethodGet, frameOf("slr_2"), mine, "")
	require.Equal(t, http.StatusOK, status, got)
	assert.Equal(t, 7.0, got["spent_credits"])
	status, _ = h.get(t, http.MethodGet, frameOf("slr_2"), stranger, "")
	assert.Equal(t, http.StatusNotFound, status)
	status, _ = h.get(t, http.MethodGet, frameOf("slr_9"), key, "")
	assert.Equal(t, http.StatusNotFound, status)
}

// The ledger knows the frame of a run before it holds, once that its ceiling refused a call, and what the run used once it is over.
func TestFrame_ToldToTheLedger(t *testing.T) {
	h := newHarness(t)
	ctx, b := t.Context(), &ledgertest.Book{}
	h.s.Ledger = ledger.Ledger{Teller: b, Installation: "tnt_one"}
	require.NoError(t, h.s.Rebuild(ctx))
	key := h.issuer.KeyWith(t, map[string]any{"client": starter}, frameRight)
	put := func(run, body string) (int, map[string]any) { return h.get(t, http.MethodPut, frameOf(run), key, body) }

	b.Refuse = errs.New(tell.NotRecorded)
	status, got := put("slr_1", `{"credits":100}`)
	require.Equal(t, http.StatusServiceUnavailable, status, got)
	require.Equal(t, tell.NotRecorded, refusal(got))
	left, err := h.s.Frames.read(ctx, rq.Strong, "1 = 1")
	require.NoError(t, err)
	require.Empty(t, left, "what cannot be recorded is not done")
	b.Refuse = nil
	for i, want := range []int{http.StatusCreated, http.StatusOK} {
		status, got = put("slr_1", `{"credits":100}`)
		require.Equal(t, want, status, i, got)
	}
	status, _ = put("slr_1", `{"credits":200}`)
	require.Equal(t, http.StatusConflict, status)
	require.Len(t, b.Acts(), 1, "a frame that is there already is no act")

	one := h.seen(t, starter, "slr_1").Cell
	refused := func(call string) use {
		return use{call: call, model: "mdl_a", run: one.ID, ceiling: 100, refused: true, refusedBy: "run:" + one.ID + ":run"}
	}
	h.record(t, use{call: "cal_1", model: "mdl_a", run: one.ID, ceiling: 100, credits: 90, guard: 5, tokens: 7}, refused("cal_2"), refused("cal_3"))
	h.record(t, refused("cal_4"))
	require.Len(t, b.Acts(), 2, "once for each run")
	require.NoError(t, h.s.tellUsed(ctx))
	require.Len(t, b.Acts(), 2, "the run may still go on")
	h.clock.Advance(25 * time.Hour)
	for range 2 {
		require.NoError(t, h.s.tellUsed(ctx))
	}
	acts := b.Acts()
	require.Len(t, acts, 3)
	for i, parts := range [][]string{{`"action":"frame.fixed"`, `"credits":100`, `"id":"slr_1"`, `"service":"` + starter + `"`, `"kind":"key"`},
		{`"action":"frame.reached"`, `"source_id":"reached.` + one.ID + `"`}, {`"action":"run.used"`, `"calls":1`, `"credits":95`, `"model":"mdl_a"`, `"kind":"system"`}} {
		text, err := ledgertest.Text(acts[i].Event)
		require.NoError(t, err)
		for _, part := range parts {
			require.Contains(t, text, part)
		}
	}
}

// A frame goes thirty days after the last call of its run.
func TestFrame_Ends(t *testing.T) {
	h := newHarness(t)
	ctx, now := t.Context(), h.clock.Now()
	require.NoError(t, h.s.Rebuild(ctx))
	for _, run := range []string{"old", "used"} {
		x := frame{id: meterkeys.RunID(meterkeys.OfService(starter, run)), Service: starter, Run: run, Frame: meterkeys.Frame{Credits: 9}}
		_, made, err := h.s.Frames.add(ctx, x, "key_x", now.Add(-31*24*time.Hour))
		require.NoError(t, err)
		require.True(t, made)
		require.NoError(t, h.keys.SetFrame(ctx, x.id, x.Frame))
	}
	used := meterkeys.RunID(meterkeys.OfService(starter, "used"))
	for range 2 {
		require.NoError(t, h.s.Frames.called(ctx, []string{used, used}, now))
	}
	require.NoError(t, h.s.endFrames(ctx))
	assert.Nil(t, h.seen(t, starter, "old").Frame)
	assert.NotNil(t, h.seen(t, starter, "used").Frame)
	left, err := h.s.Frames.read(ctx, rq.Strong, "1 = 1")
	require.NoError(t, err)
	require.Len(t, left, 1)
	assert.Equal(t, used, left[0].id)
}
