//go:build integration

package meter

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/ids"
)

// While copies of two releases run, the table may have a column that the older one does not know. It goes on
// writing, each value in its own column.
func TestUsage_WrittenWhenTheTableHasANewColumn(t *testing.T) {
	h := newHarness(t)
	h.record(t, use{call: "cal_1", credits: 7})
	// In the middle, so that a row written by the table's order cannot fit by chance.
	require.NoError(t, h.db.Exec(t.Context(), "ALTER TABLE "+h.table+" ADD COLUMN later String DEFAULT 'unset' AFTER tenant"))
	user := ids.New("usr")
	h.publish(t, use{call: "cal_2", user: user, key: "key_a", model: "m1", credits: 11, guard: 5, tokens: 3, standsFor: 2, refusedBy: "grd_a"})
	require.NoError(t, h.s.RecordBatch(t.Context()), "the usage is not written")

	rows, credits := h.count(t)
	assert.EqualValues(t, 2, rows)
	assert.EqualValues(t, 18, credits)
	found, err := h.db.Query(t.Context(), "SELECT at, tenant, later, user, key, name, model, provider, guard_credits, input_token, tags['team'], stands_for, refused_by FROM "+h.table+" FINAL WHERE call = 'cal_2'")
	require.NoError(t, err)
	defer func() { _ = found.Close() }()
	require.True(t, found.Next())
	var at time.Time
	var tenant, later, by, key, name, model, provider, team, refusedBy string
	var guard, input uint64
	var standsFor uint32
	require.NoError(t, found.Scan(&at, &tenant, &later, &by, &key, &name, &model, &provider, &guard, &input, &team, &standsFor, &refusedBy))
	assert.WithinDuration(t, time.Now(), at, time.Minute)
	assert.Equal(t, []any{h.s.Tenant, "unset", user, "key_a", "house", "m1", "prv_a", uint64(5), uint64(3), "a", uint32(2), "grd_a"},
		[]any{tenant, later, by, key, name, model, provider, guard, input, team, standsFor, refusedBy})
}
