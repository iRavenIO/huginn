//go:build integration

package gateway

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/domain"
)

// rows are the records of usage, after what was gathered is told as at a time that far ahead.
func (h *harness) rowsAfter(ahead time.Duration) []map[string]any {
	h.g.calls.Wait()
	h.g.tellGathered(h.g.Clock.Now().Add(ahead), false)
	return h.records()
}

func TestRefused_ByARule_HasATraceAndARecord(t *testing.T) {
	h := newHarness(t, options{edit: func(rows *domain.Rows) {
		rows.Rules = []domain.Rule{ruled("rul_1", 10, `[]`, `{"refuse":"not_now"}`)}
	}})
	h.capture(map[string]any{"saga.capture": "content"})
	resp, body := h.call(chat)
	require.Equal(t, 403, resp.StatusCode, body)

	got := h.traces()
	require.Len(t, got, 1)
	r := got[0]
	assert.Equal(t, []any{"error", "rule_refused", "rul_1", "house", true, uint32(1)},
		[]any{r.Status, r.Code, r.Rule, r.Name, r.Withheld, r.StandsFor})
	assert.Empty(t, r.Input)
	assert.Empty(t, r.Output)
	assert.Zero(t, r.HeldCredits)
	rows := h.rowsAfter(0)
	require.Len(t, rows, 1)
	assert.Equal(t, []any{"refused", "rule_refused", "house", 0.0, 1.0},
		[]any{rows[0]["status"], rows[0]["error_code"], rows[0]["name"], rows[0]["credits"], rows[0]["stands_for"]})
}

func TestRefused_ByAGuardOnTheQuestion(t *testing.T) {
	h := with(t, options{}, guarded("grd_1", 10, "input", "refuse", "hold", emails))
	resp, body := h.call(`{"model":"house","messages":[{"role":"user","content":` + text("mail") + `}]}`)
	require.Equal(t, 400, resp.StatusCode, body)
	all, got := h.traced()
	require.Len(t, got, 1)
	assert.Contains(t, all, `"stage":"input"`)
	assert.True(t, got[0].Withheld)
	assert.NotContains(t, all, "zq7marker")
}

func TestRefused_ByACeiling_SaysWhichKindAndWindow(t *testing.T) {
	h := newHarness(t, options{limit: 10})
	resp, body := h.call(chat)
	require.Equal(t, 429, resp.StatusCode, body)
	got := h.traces()
	require.Len(t, got, 1)
	require.NotNil(t, got[0].Ceiling)
	assert.Equal(t, traceCeiling{"installation", "month"}, *got[0].Ceiling)
	assert.True(t, got[0].Withheld)
	assert.Equal(t, "installation:-:month", h.rowsAfter(0)[0]["refused_by"])
}

// A flood is one trace and one record a minute for each caller, name and code, and every call is counted.
func TestRefused_AFloodIsGathered(t *testing.T) {
	h := newHarness(t, options{limit: 10})
	for range 5 {
		resp, body := h.call(chat)
		require.Equal(t, 429, resp.StatusCode, body)
	}
	require.Len(t, h.traces(), 1)
	require.Len(t, h.rowsAfter(0), 1)

	rows := h.rowsAfter(2 * time.Minute)
	require.Len(t, rows, 2)
	assert.ElementsMatch(t, []any{1.0, 4.0}, []any{rows[0]["stands_for"], rows[1]["stands_for"]})
	got := h.traces()
	require.Len(t, got, 2)
	assert.ElementsMatch(t, []uint32{1, 4}, []uint32{got[0].StandsFor, got[1].StandsFor})
	// Nothing more was left out, so nothing more is told.
	require.Len(t, h.rowsAfter(4*time.Minute), 2)
}

func TestRefused_TraceOff_StillCounted(t *testing.T) {
	h := newHarness(t, options{limit: 10})
	resp, body := h.call(chat, "odin-trace", "off")
	require.Equal(t, 429, resp.StatusCode, body)
	assert.Empty(t, h.traces())
	assert.Len(t, h.rowsAfter(0), 1)
}

func TestRefused_NoCredential_LeavesNothing(t *testing.T) {
	h := newHarness(t, options{})
	resp := h.request(t.Context(), "odk_none", path, chat)
	require.Equal(t, 401, resp.StatusCode)
	assert.Empty(t, h.traces())
	assert.Empty(t, h.rowsAfter(0))
}

// A call that held an amount says how much, and is not counted as one refused with nothing held.
func TestTrace_SaysWhatWasHeld(t *testing.T) {
	h := newHarness(t, options{})
	resp, body := h.call(chat)
	require.Equal(t, 200, resp.StatusCode, body)
	got := h.traces()
	require.Len(t, got, 1)
	assert.Positive(t, got[0].HeldCredits)
	assert.False(t, got[0].Withheld)
	assert.Zero(t, got[0].StandsFor)
	assert.Equal(t, 0.0, h.records()[0]["stands_for"])
}
