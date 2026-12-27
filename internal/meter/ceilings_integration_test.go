//go:build integration

package meter

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/alerts"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/meterkeys"
)

func (h *harness) cleared(t *testing.T) (keys []string) {
	for _, m := range h.queue.Sent("odin.huginn.alert.cleared") {
		var d struct{ Key string }
		require.NoError(t, json.Unmarshal(m.Data, &d))
		keys = append(keys, d.Key)
	}
	return keys
}

// Every copy of the meter looks; one tells, once, when the ceiling is raised, removed or a new window began.
func TestAlerts_CeilingCleared(t *testing.T) {
	ctx := context.Background()
	for name, change := range map[string]func(*harness){
		"a new window": func(h *harness) { h.clock.Advance(2 * 24 * time.Hour) },
		"raised":       func(h *harness) { h.rows.rows.Ceilings[0].Limit = 200 },
		"removed":      func(h *harness) { h.rows.rows.Ceilings = nil },
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.open(t)
			h.rows.rows.Ceilings = []domain.Ceiling{{ID: "cel_u", SubjectKind: "user_default", Window: "day", Limit: 100, Enabled: true}}
			cells, err := meterkeys.SubjectCells(meterkeys.FromRows(time.UTC, h.rows.rows.Ceilings, nil), "user", "usr_1", h.clock.Now())
			require.NoError(t, err)
			require.Len(t, cells, 1)
			_, err = h.reserve(t, "gwi_1", 100, cells).Settle(ctx, 100)
			require.NoError(t, err)
			require.True(t, h.keys.Raise(ctx, alerts.CeilingReached, "user:usr_1", 0))
			second := &Service{Meter: h.keys, Catalog: h.s.Catalog, Queue: h.queue, Clock: h.clock, Zone: h.s.Zone}

			require.NoError(t, h.s.ClearCeilings(ctx))
			assert.Empty(t, h.cleared(t), "still over")
			change(h)
			require.NoError(t, h.s.ClearCeilings(ctx))
			require.NoError(t, second.ClearCeilings(ctx))
			assert.Equal(t, []string{"huginn.ceiling.reached.usr_1"}, h.cleared(t))
		})
	}
}

// Two copies clear a reached ceiling that was raised; the new limit, crossed in the same window, is due again,
// once. While nothing was cleared nothing is due twice.
func TestAlerts_CeilingRaisedAgainAfterClear(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	h.open(t)
	ceiling := func(limit int64) []meterkeys.Cell {
		h.rows.rows.Ceilings = []domain.Ceiling{{ID: "cel_u", SubjectKind: "user", SubjectID: "usr_1", Window: "day", Limit: limit, Enabled: true}}
		cells, err := meterkeys.SubjectCells(meterkeys.FromRows(time.UTC, h.rows.rows.Ceilings, nil), "user", "usr_1", h.clock.Now())
		require.NoError(t, err)
		return cells
	}
	spend := func(n int64, cells []meterkeys.Cell) (due []string) {
		_, err := h.reserve(t, "gwi_1", n, cells).Settle(ctx, n)
		require.NoError(t, err)
		// Both gateway copies look after their settlement.
		for range 2 {
			found, err := h.keys.Due(ctx, cells)
			require.NoError(t, err)
			for _, w := range found {
				require.True(t, w.Level == meterkeys.LevelReached)
				h.keys.Raise(ctx, alerts.CeilingReached, "user:usr_1", 0)
				due = append(due, w.Level)
			}
		}
		return due
	}
	second := &Service{Meter: h.keys, Catalog: h.s.Catalog, Queue: h.queue, Clock: h.clock, Zone: h.s.Zone}
	pass := func() {
		require.NoError(t, h.s.ClearCeilings(ctx))
		require.NoError(t, second.ClearCeilings(ctx))
	}
	assert.Len(t, spend(100, ceiling(100)), 1)
	pass()
	assert.Empty(t, h.cleared(t))
	assert.Empty(t, spend(0, ceiling(100)))

	raised := ceiling(200)
	pass()
	assert.Equal(t, []string{"huginn.ceiling.reached.usr_1"}, h.cleared(t))
	assert.Len(t, spend(100, raised), 1)
}

// An alert that a refusal raised stays while the settled spending is at the warn mark, and goes under it.
func TestAlerts_RefusalHeldWhileNear(t *testing.T) {
	ctx := context.Background()
	for name, c := range map[string]struct {
		warn    int64
		settled int64
	}{"at its warn mark": {90, 90}, "at 80 percent without one": {0, 80}} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.open(t)
			h.rows.rows.Ceilings = []domain.Ceiling{{ID: "cel_u", SubjectKind: "user", SubjectID: "usr_1", Window: "day",
				Limit: 100, WarnPercent: c.warn, Enabled: true}}
			cells, err := meterkeys.SubjectCells(meterkeys.FromRows(time.UTC, h.rows.rows.Ceilings, nil), "user", "usr_1", h.clock.Now())
			require.NoError(t, err)
			_, err = h.reserve(t, "gwi_1", c.settled, cells).Settle(ctx, c.settled)
			require.NoError(t, err)
			w, due, err := h.keys.Refusal(ctx, cells[0])
			require.NoError(t, err)
			require.True(t, due)
			assert.Equal(t, c.settled, w.Settled)
			_, due, err = h.keys.Refusal(ctx, cells[0])
			require.NoError(t, err)
			assert.False(t, due, "once in a window")
			require.True(t, h.keys.Raise(ctx, alerts.CeilingReached, "user:usr_1", 0))

			require.NoError(t, h.s.ClearCeilings(ctx))
			assert.Empty(t, h.cleared(t))
			h.rows.rows.Ceilings[0].Limit = 200
			require.NoError(t, h.s.ClearCeilings(ctx))
			assert.Equal(t, []string{"huginn.ceiling.reached.usr_1"}, h.cleared(t))
		})
	}
}
