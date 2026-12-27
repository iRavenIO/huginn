//go:build integration

package meter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/alerts"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/meterkeys"
	"github.com/iRavenIO/odin/pkg/ch"
	"github.com/iRavenIO/odin/pkg/ids"
)

func (h *harness) raise(t *testing.T, token, id string, credits int64, until time.Time, version any) (int, map[string]any) {
	t.Helper()
	return h.get(t, "POST", "/huginn/v1/ceilings/"+id+"/raise", token, fmt.Sprintf(
		`{"raised_credits":%d,"raised_until":%q,"version":%v}`, credits, until.UTC().Format(time.RFC3339Nano), version))
}

func TestRaise_Routes(t *testing.T) {
	h := newHarness(t)
	admin := h.as(t, "admin", ids.New("usr"))
	c := ceiling("installation", "", 100)
	h.rows.rows.Ceilings = []domain.Ceiling{c}
	soon := h.clock.Now().Add(time.Hour).Truncate(time.Millisecond)

	for name, bad := range map[string]struct {
		credits int64
		until   time.Time
		field   string
	}{
		"not higher": {100, soon, "raised_credits"}, "past": {200, h.clock.Now().Add(-time.Second), "raised_until"},
		"too far": {200, h.clock.Now().Add(31*24*time.Hour + time.Minute), "raised_until"},
	} {
		status, out := h.raise(t, admin, c.ID, bad.credits, bad.until, 1)
		require.Equal(t, 400, status, "%s: %v", name, out)
		assert.Equal(t, bad.field, out["error"].(map[string]any)["details"].(map[string]any)["field"], name)
	}
	status, out := h.raise(t, h.as(t, "reader", ids.New("usr")), c.ID, 200, soon, 1)
	require.Equal(t, 403, status, "%v", out)
	status, out = h.raise(t, admin, c.ID, 200, soon, 7)
	require.Equal(t, 409, status, "%v", out)

	status, out = h.raise(t, admin, c.ID, 200, soon, 1)
	require.Equal(t, 200, status, "%v", out)
	assert.Equal(t, []any{100.0, 200.0, 2.0}, []any{out["limit_credits"], out["raised_credits"], out["version"]})
	assert.Equal(t, soon.UTC().Format(time.RFC3339Nano), out["raised_until"])

	// A lower ordinary limit leaves the raise; one at or above it takes it away. The answer says which.
	status, out = h.get(t, "PATCH", "/huginn/v1/ceilings/"+c.ID, admin, `{"limit_credits":150,"version":2}`)
	require.Equal(t, 200, status, "%v", out)
	assert.Equal(t, 200.0, out["raised_credits"])
	status, out = h.get(t, "PATCH", "/huginn/v1/ceilings/"+c.ID, admin, `{"limit_credits":200,"version":3}`)
	require.Equal(t, 200, status, "%v", out)
	assert.Contains(t, out, "raised_credits")
	assert.Nil(t, out["raised_credits"])
	assert.Nil(t, out["raised_until"])

	status, out = h.raise(t, admin, c.ID, 300, soon, 4)
	require.Equal(t, 200, status, "%v", out)
	status, out = h.get(t, "DELETE", "/huginn/v1/ceilings/"+c.ID+"/raise", admin, "")
	require.Equal(t, 200, status, "%v", out)
	assert.Nil(t, out["raised_credits"])
	assert.EqualValues(t, 6, out["version"])

	// A raise that has ended is not shown.
	status, out = h.raise(t, admin, c.ID, 300, soon, 6)
	require.Equal(t, 200, status, "%v", out)
	h.clock.Advance(2 * time.Hour)
	status, out = h.get(t, "GET", "/huginn/v1/ceilings/"+c.ID, admin, "")
	require.Equal(t, 200, status, "%v", out)
	assert.Nil(t, out["raised_credits"])
}

// The alert of a reached ceiling clears when a raise lets calls through, comes again at the raised limit, and
// comes again when the raise ends over the ordinary one.
func TestRaise_Alerts(t *testing.T) {
	ctx := context.Background()
	for name, refusedFirst := range map[string]bool{"reached by spending": false, "told by a refusal": true} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.open(t)
			c := domain.Ceiling{ID: "cel_u", SubjectKind: "user", SubjectID: "usr_1", Window: "day", Limit: 100, Enabled: true, WarnPercent: 80}
			h.rows.rows.Ceilings = []domain.Ceiling{c}
			cells := func() []meterkeys.Cell {
				out, err := meterkeys.SubjectCells(meterkeys.FromRows(time.UTC, h.rows.rows.Ceilings, nil), "user", "usr_1", h.clock.Now())
				require.NoError(t, err)
				return out
			}
			spent := int64(100)
			if refusedFirst {
				spent = 95
			}
			_, err := h.reserve(t, "gwi_1", spent, cells()).Settle(ctx, spent)
			require.NoError(t, err)
			if refusedFirst {
				_, due, err := h.keys.Refusal(ctx, cells()[0])
				require.NoError(t, err)
				require.True(t, due)
			}
			require.True(t, h.keys.Raise(ctx, alerts.CeilingReached, "user:usr_1", 0))

			high, until := int64(200), h.clock.Now().Add(time.Hour)
			h.rows.rows.Ceilings[0].RaisedCredit, h.rows.rows.Ceilings[0].RaisedUntil = &high, &until
			require.NoError(t, h.s.ClearCeilings(ctx))
			assert.Equal(t, []string{"huginn.ceiling.reached.usr_1"}, h.cleared(t))

			// The raised limit full: due again.
			more := 200 - spent
			_, err = h.reserve(t, "gwi_1", more, cells()).Settle(ctx, more)
			require.NoError(t, err)
			due, err := h.keys.Due(ctx, cells())
			require.NoError(t, err)
			levels := []string{}
			for _, w := range due {
				levels = append(levels, w.Level)
			}
			assert.Contains(t, levels, meterkeys.LevelReached)
		})
	}

}

// A raise that ends, by its time or by hand, with the spending above the ordinary limit and no call made: the
// meter's pass tells, and tells once.
func TestRaise_TheEndIsTold(t *testing.T) {
	ctx := context.Background()
	for _, byHand := range []bool{false, true} {
		h := newHarness(t)
		h.open(t)
		c := domain.Ceiling{ID: "cel_u", SubjectKind: "user", SubjectID: "usr_1", Window: "day", Limit: 100, Enabled: true, Version: 1}
		high, until := int64(200), h.clock.Now().Add(time.Minute)
		c.RaisedCredit, c.RaisedUntil = &high, &until
		h.rows.rows.Ceilings = []domain.Ceiling{c}
		cells, err := meterkeys.SubjectCells(meterkeys.FromRows(time.UTC, h.rows.rows.Ceilings, nil), "user", "usr_1", h.clock.Now())
		require.NoError(t, err)
		hold := h.reserve(t, "gwi_1", 150, cells)
		raised := func() (keys []string) {
			for _, m := range h.queue.Sent("odin.huginn.alert.raised") {
				var d struct{ Key string }
				require.NoError(t, json.Unmarshal(m.Data, &d))
				keys = append(keys, d.Key)
			}
			return keys
		}
		require.NoError(t, h.s.ClearCeilings(ctx))
		assert.Empty(t, raised())
		if byHand {
			status, out := h.get(t, "DELETE", "/huginn/v1/ceilings/cel_u/raise", h.as(t, "admin", ids.New("usr")), "")
			require.Equal(t, 200, status, "%v", out)
		} else {
			h.clock.Advance(2 * time.Minute)
		}
		// The call accepted under the raise takes no more after it, and settles as always.
		var refused *meterkeys.Refused
		if !byHand {
			require.ErrorAs(t, hold.Adjust(ctx, 1), &refused)
			assert.EqualValues(t, 100, refused.Cell.Limit)
		}
		_, err = hold.Settle(ctx, 150)
		require.NoError(t, err)
		require.NoError(t, h.s.ClearCeilings(ctx))
		require.NoError(t, h.s.ClearCeilings(ctx))
		assert.Equal(t, []string{"huginn.ceiling.reached.usr_1"}, raised(), "by hand: %v", byHand)
	}
}

func TestCeilingSpending(t *testing.T) {
	h := newHarness(t)
	admin := h.as(t, "admin", ids.New("usr"))
	group := ceiling("group", "grp_a", 1000)
	person := ceiling("user_default", "", 1000)
	key := ceiling("key", "key_01", 1000)
	h.rows.rows.Ceilings = []domain.Ceiling{group, person, key}
	var uses []use
	for i := range 12 {
		uses = append(uses, use{call: fmt.Sprintf("cal_%02d", i), user: fmt.Sprintf("usr_%02d", i), key: "key_01", group: "grp_a", credits: i + 1})
	}
	uses = append(uses, use{call: "cal_x", user: "usr_00", key: "key_02", group: "grp_b", credits: 100},
		use{call: "cal_r", user: "usr_00", group: "grp_a", refused: true, standsFor: 4, refusedBy: "group:grp_a:day"},
		use{call: "cal_s", user: "usr_00", group: "grp_a", refused: true, refusedBy: "group:grp_a:day"},
		use{call: "cal_t", user: "usr_00", group: "grp_a", refused: true, standsFor: 9, refusedBy: "installation:-:day"})
	h.record(t, uses...)
	of := func(id, query, token string) map[string]any {
		status, out := h.get(t, "GET", "/huginn/v1/ceilings/"+id+"/spending"+query, token, "")
		require.Equal(t, 200, status, "%v", out)
		return out
	}

	out := of(group.ID, "", admin)
	assert.Equal(t, group.ID, out["ceiling"].(map[string]any)["id"])
	s := out["spending"].(map[string]any)
	assert.EqualValues(t, 78, s["credits"])
	assert.EqualValues(t, 5, s["refused"])
	by := s["by_user"].(map[string]any)
	assert.Len(t, by["top"], 10)
	assert.Equal(t, map[string]any{"id": "usr_11", "credits": 12.0}, by["top"].([]any)[0])
	assert.EqualValues(t, 3, by["other_credits"])
	assert.EqualValues(t, 78, s["by_key"].(map[string]any)["top"].([]any)[0].(map[string]any)["credits"])
	assert.Equal(t, "house", s["by_name"].(map[string]any)["top"].([]any)[0].(map[string]any)["id"])

	s = of(person.ID, "?subject_id=usr_00", admin)["spending"].(map[string]any)
	assert.EqualValues(t, 101, s["credits"])
	assert.NotContains(t, s, "by_user")
	assert.Len(t, s["by_key"].(map[string]any)["top"], 3)
	s = of(key.ID, "", admin)["spending"].(map[string]any)
	assert.NotContains(t, s, "by_user")
	assert.NotContains(t, s, "by_key")
	assert.Contains(t, s, "by_name")

	status, _ := h.get(t, "GET", "/huginn/v1/ceilings/"+person.ID+"/spending", admin, "")
	assert.Equal(t, 400, status, "a default is asked for one subject")

	h.s.Trace = func(context.Context) (*ch.Conn, error) { return nil, errors.New("away") }
	out = of(group.ID, "", admin)
	assert.Equal(t, group.ID, out["ceiling"].(map[string]any)["id"])
	assert.Nil(t, out["spending"])
	assert.Equal(t, "trace_store", out["unavailable"])
}
