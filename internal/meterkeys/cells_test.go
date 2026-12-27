package meterkeys

import (
	"github.com/iRavenIO/huginn/internal/domain"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/cache"
)

func names(cells []Cell) (out []string) {
	for _, c := range cells {
		out = append(out, c.name())
	}
	return out
}

func catalogue(t *testing.T) Catalogue {
	berlin, err := time.LoadLocation("Europe/Berlin")
	require.NoError(t, err)
	return Catalogue{Zone: berlin, Providers: map[string]*Budget{"prv_a": {"month", 900}, "prv_b": nil}, Ceilings: []Ceiling{
		{"key_default", "", "day", 70, 80, 0, time.Time{}},
		{"key", "key_1", "week", 60, 80, 0, time.Time{}},
		{"user_default", "", "month", 50, 80, 0, time.Time{}},
		{"user_default", "", "day", 40, 80, 0, time.Time{}},
		{"user", "usr_1", "day", 30, 80, 0, time.Time{}},
		{"user", "usr_2", "day", 1, 80, 0, time.Time{}},
		{"group", "grp_b", "day", 20, 80, 0, time.Time{}},
		{"group", "grp_a", "month", 11, 80, 0, time.Time{}},
		{"group", "grp_a", "day", 10, 80, 0, time.Time{}},
		{"group", "grp_a", "day", 12, 80, 0, time.Time{}},
		{"installation", "", "month", 3, 80, 0, time.Time{}},
		{"installation", "", "day", 2, 80, 0, time.Time{}},
	}}
}

func TestCells_OrderAndLimits(t *testing.T) {
	now := time.Date(2026, 3, 11, 12, 0, 0, 0, time.UTC)
	who := Caller{User: "usr_1", Key: "key_1", Groups: []string{"grp_b", "grp_a", "grp_b"}}
	cells, err := Cells(catalogue(t), who, "prv_a", now)
	require.NoError(t, err)
	assert.Equal(t, []string{
		"installation:-:day:20260311", "installation:-:month:20260301",
		"group:grp_a:day:20260311", "group:grp_a:month:20260301", "group:grp_b:day:20260311",
		"user:usr_1:day:20260311", "user:usr_1:month:20260301",
		"key:key_1:day:20260311", "key:key_1:week:20260309",
		"provider:prv_a:month:20260301",
	}, names(cells))
	var limits []int64
	for _, c := range cells {
		limits = append(limits, c.Limit)
	}
	assert.Equal(t, []int64{2, 3, 10, 11, 20, 30, 50, 70, 60, 900}, limits)

	cells, err = Cells(catalogue(t), Caller{Key: "key_9"}, "prv_b", now)
	require.NoError(t, err)
	assert.Equal(t, []string{"installation:-:day:20260311", "installation:-:month:20260301", "key:key_9:day:20260311"}, names(cells))
}

func TestCells_WindowsInTimezone(t *testing.T) {
	// 23:30 UTC on Sunday the 29th is Monday the 30th in Berlin, the day after the clocks changed.
	cells, err := Cells(catalogue(t), Caller{User: "usr_1", Key: "key_1"}, "prv_a", time.Date(2026, 3, 29, 23, 30, 0, 0, time.UTC))
	require.NoError(t, err)
	assert.Equal(t, []string{
		"installation:-:day:20260330", "installation:-:month:20260301",
		"user:usr_1:day:20260330", "user:usr_1:month:20260301",
		"key:key_1:day:20260330", "key:key_1:week:20260330", "provider:prv_a:month:20260301",
	}, names(cells))
	assert.Equal(t, "2026-03-30T22:00:00Z", cells[0].ResetsAt.UTC().Format(time.RFC3339))
	assert.Equal(t, "2026-03-31T22:00:00Z", cells[1].ResetsAt.UTC().Format(time.RFC3339))
}

func TestCells_Refused(t *testing.T) {
	now := time.Date(2026, 3, 11, 12, 0, 0, 0, time.UTC)
	ok := Caller{User: "usr_1"}
	refused := func(name string, cat Catalogue, who Caller, provider string, at time.Time) {
		cells, err := Cells(cat, who, provider, at)
		assert.ErrorIs(t, err, ErrArgument, name)
		assert.Nil(t, cells, name)
	}
	refused("no caller", catalogue(t), Caller{}, "prv_a", now)
	refused("no time", catalogue(t), ok, "prv_a", time.Time{})
	refused("no provider", catalogue(t), ok, "", now)
	refused("unknown provider", catalogue(t), ok, "prv_z", now)
	// Ids that would name another cell or split the list of cells.
	for _, id := range []string{"usr_2:day:20260311", "a b", "a}", "{a", "a\nb"} {
		refused(id, catalogue(t), Caller{User: id}, "prv_a", now)
		refused(id, catalogue(t), Caller{Key: id}, "prv_a", now)
		refused(id, catalogue(t), Caller{User: "usr_1", Groups: []string{id}}, "prv_a", now)
	}
	refused("empty group", catalogue(t), Caller{User: "usr_1", Groups: []string{""}}, "prv_a", now)
	for name, change := range map[string]func(*Catalogue){
		"no zone":        func(c *Catalogue) { c.Zone = nil },
		"negative limit": func(c *Catalogue) { c.Ceilings[0].Limit = -1 },
		"huge limit":     func(c *Catalogue) { c.Ceilings[0].Limit = math.MaxInt64 },
		"unknown window": func(c *Catalogue) { c.Ceilings[0].Window = "year" },
		"unknown kind":   func(c *Catalogue) { c.Ceilings[0].SubjectKind = "team" },
		"bad budget":     func(c *Catalogue) { c.Providers["prv_a"] = &Budget{"month", -5} },
	} {
		cat := catalogue(t)
		change(&cat)
		refused(name, cat, ok, "prv_a", now)
	}
}

func TestKeys_ShareOneSlot(t *testing.T) {
	m := &Meter{prefix: "huginn"}
	cell := Cell{Kind: KindUser, ID: "usr_1", Window: "day", Stamp: "20260311"}
	s := Subject{Kind: KindUser, ID: "usr_1"}
	keys := []string{m.ReadyKey(), m.holdsKey(), m.holdKey("hld_1"), m.doneKey("hld_1"), m.gwKey("gwi_1"), m.cellKey(cell),
		m.openKey(s), m.rateKey(s, 7), m.warnedKey(cell, LevelWarn)}
	require.NoError(t, cache.CheckSlots(keys))
	for _, k := range keys {
		assert.True(t, strings.HasPrefix(k, "huginn:{m}:"), k)
	}
	assert.Equal(t, "huginn:{m}:cell:user:usr_1:day:20260311", m.cellKey(cell))
}

// A raise is the limit while it lasts, and each cell keeps the ordinary one for a hold that outlives it.
func TestCells_Raise(t *testing.T) {
	now := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	end, high := now.Add(time.Hour), int64(500)
	rows := []domain.Ceiling{{SubjectKind: "installation", Window: "day", Limit: 100, RaisedCredit: &high, RaisedUntil: &end}}
	for at, want := range map[time.Time]int64{now: 500, end.Add(-time.Millisecond): 500, end: 100} {
		cells, err := SubjectCells(FromRows(time.UTC, rows, nil), KindInstallation, "-", at)
		require.NoError(t, err)
		require.Len(t, cells, 1)
		assert.Equal(t, want, cells[0].Limit, at)
		assert.Equal(t, want, cells[0].limitAt(at), at)
		assert.EqualValues(t, 100, cells[0].limitAt(end), at)
	}
}
