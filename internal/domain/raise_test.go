package domain

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCeiling_LimitAt(t *testing.T) {
	now := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	end := now.Add(time.Hour)
	high, low := int64(200), int64(50)
	c := Ceiling{Limit: 100, RaisedCredit: &high, RaisedUntil: &end}
	for at, want := range map[time.Time]int64{now: 200, end.Add(-time.Nanosecond): 200, end: 100, end.Add(time.Hour): 100} {
		limit, raised := c.LimitAt(at)
		assert.Equal(t, want, limit, at)
		assert.Equal(t, want == 200, raised, at)
	}
	// A raise never lowers, and half a raise is none.
	for _, c := range []Ceiling{{Limit: 100, RaisedCredit: &low, RaisedUntil: &end}, {Limit: 100, RaisedCredit: &high},
		{Limit: 100, RaisedUntil: &end}} {
		limit, raised := c.LimitAt(now)
		assert.EqualValues(t, 100, limit)
		assert.False(t, raised)
	}
}

// A document from before says nothing of a raise, and one with a raise is read by a reader of before.
func TestCatalogue_RaiseAndItsAbsence(t *testing.T) {
	old, err := Decode([]byte(`{"v":1,"ceilings":[{"id":"cel_a","subject_kind":"installation","window":"day","limit_credits":9}]}`))
	require.NoError(t, err)
	limit, raised := old.Ceilings[0].LimitAt(time.Now())
	assert.EqualValues(t, 9, limit)
	assert.False(t, raised)

	end, high := time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC), int64(20)
	b, err := json.Marshal(Catalogue{V: 1, Ceilings: []Ceiling{{ID: "cel_a", Limit: 9, RaisedCredit: &high, RaisedUntil: &end}}})
	require.NoError(t, err)
	var before struct {
		V        int `json:"v"`
		Ceilings []struct {
			Limit int64 `json:"limit_credits"`
		} `json:"ceilings"`
	}
	require.NoError(t, json.Unmarshal(b, &before))
	assert.EqualValues(t, 9, before.Ceilings[0].Limit)
}
