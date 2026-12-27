//go:build integration

package app

import (
	"testing"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/store"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/stretchr/testify/require"
)

func TestStore_CeilingsAndLimitsAreWritten(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	rows := store.SQL{DB: s.db, Tenant: s.stack.Tenant}
	before, err := rows.Load(t.Context())
	require.NoError(t, err)
	ceiling := domain.Ceiling{ID: ids.New(domain.PrefixCeiling), SubjectKind: "installation", Window: "day", Limit: 5, WarnPercent: 80, Version: 1}
	rpm := int64(3)
	limit := domain.Limit{ID: ids.New(domain.PrefixLimit), SubjectKind: "installation", RPM: &rpm, Version: 1}
	ok, err := rows.Commit(t.Context(), before.Version, store.Meta{At: 1, By: "test"}, []store.Change{
		{Table: store.Ceiling, ID: ceiling.ID, Row: ceiling}, {Table: store.Limit, ID: limit.ID, Row: limit}})
	require.NoError(t, err)
	require.True(t, ok)
	after, err := rows.Load(t.Context())
	require.NoError(t, err)
	require.Equal(t, []domain.Ceiling{ceiling}, after.Ceilings, "a ceiling that is off stays off")
	require.Equal(t, []domain.Limit{limit}, after.Limits)
}
