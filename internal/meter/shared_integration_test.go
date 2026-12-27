//go:build integration

package meter

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/ch"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"
)

// Two installations on one trace store, each with a user who has rights on its own database only. The records of one
// never reach the other, and nothing the meter sends names another database.
func TestTwoInstallations_OneTraceStore(t *testing.T) {
	north, south := newHarness(t), newHarness(t)
	env, ctx := testkit.Stack(t), context.Background()
	for _, h := range []*harness{north, south} {
		admin, password, name := h.db, ids.New("tst"), h.s.Database
		require.NoError(t, admin.Exec(ctx, "CREATE USER "+name+" IDENTIFIED WITH sha256_password BY '"+password+"'"))
		t.Cleanup(func() { assert.NoError(t, admin.Exec(ctx, "DROP USER "+name)) })
		require.NoError(t, admin.Exec(ctx, "GRANT INSERT, SELECT ON "+name+".* TO "+name))
		own, err := ch.Open(ch.Config{Address: env.Var("DEV_TRACE_STORE_NATIVE"), User: name, Password: password})
		require.NoError(t, err)
		t.Cleanup(func() { _ = own.Close() })
		h.s.Trace = func(context.Context) (*ch.Conn, error) { return own, nil }
		h.db = own
		// What the harness made is removed with the rights it was made with.
		t.Cleanup(func() { h.db = admin })
	}
	// The same call and the same user in both.
	u := use{call: "cal_1", user: "usr_0000000000000000000000000a", credits: 7}
	north.record(t, u)
	rows, _ := south.count(t)
	assert.Zero(t, rows, "the other installation's record is seen")
	u.credits = 11
	south.record(t, u)
	for h, want := range map[*harness]int{north: 7, south: 11} {
		rows, credits := h.count(t)
		assert.EqualValues(t, 1, rows)
		assert.EqualValues(t, want, credits)
		// The panel's own statements, under the rights of this user.
		status, out := h.get(t, "GET", "/huginn/v1/usage", h.as(t, "reader", ids.New("usr")), "")
		require.Equal(t, 200, status, "%v", out)
	}
	// The user of one with the name of the other is refused, to write and to read.
	south.s.Database = north.s.Database
	south.publish(t, use{call: "cal_2", credits: 1})
	require.Error(t, south.s.RecordBatch(ctx))
	_, err := south.db.Query(ctx, "SELECT count() FROM "+north.table)
	require.Error(t, err)
	rows, _ = north.count(t)
	assert.EqualValues(t, 1, rows)
}

// A service that was not told its database writes and reads nothing.
func TestTable_WithoutADatabaseIsRefused(t *testing.T) {
	for _, name := range []string{"", "a.b", "a b", "A", "a`"} {
		_, err := (&Service{Database: name}).checkedTable()
		assert.Error(t, err, name)
	}
	name, err := (&Service{Database: "north_huginn"}).checkedTable()
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(name, "north_huginn."))
}
