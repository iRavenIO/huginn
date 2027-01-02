package ledger_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"

	"github.com/iRavenIO/huginn/internal/ledger"
	"github.com/iRavenIO/huginn/internal/ledger/ledgertest"
)

func TestKeyChanged(t *testing.T) {
	b := &ledgertest.Book{}
	l := ledger.Ledger{Teller: b, Installation: "tnt_one"}
	ctx := credential.With(t.Context(), credential.Caller{Kind: credential.User, User: "usr_one"})
	refusal, lost := errs.New("version_conflict"), errors.Join(errs.New("store_unavailable"), errors.New("no answer"))
	for _, want := range []error{nil, refusal, lost} {
		require.ErrorIs(t, l.KeyChanged(ctx, "prv_one", "Ours", "openai", "changed", func() error { return want }), want)
	}
	acts := b.Acts()
	got, err := ledgertest.Text(acts[0].Event)
	require.NoError(t, err)
	for _, part := range []string{`"action":"provider_key.changed"`, `"id":"prv_one"`, `"name":"Ours"`, `"change":"changed"`, `"kind":"person"`, `"id":"usr_one"`} {
		require.Contains(t, got, part)
	}
	require.Equal(t, error(refusal), acts[1].Err, "a refusal is the end of the act")
	require.NotEqual(t, lost, acts[2].Err, "nobody knows whether the store has written")
}

func TestSpent_AnyNumberOfModels(t *testing.T) {
	b := &ledgertest.Book{}
	var by []ledger.Used
	for i := range 500 {
		by = append(by, ledger.Used{Model: fmt.Sprintf("a-model-with-a-long-name-%d", i), Calls: 1, Tokens: 2, Credits: 3})
	}
	ledger.Ledger{Teller: b, Installation: "tnt_one"}.Spent(t.Context(), ledger.Run{ID: "one", Name: "run_one", Service: "kcl_one"}, time.UnixMilli(7), by)
	got, err := ledgertest.Text(b.Acts()[0].Event)
	require.NoError(t, err)
	for _, part := range []string{`"calls":500`, `"tokens":1000`, `"credits":1500`, `"models_count":500`, `"source_id":"used.one.7"`} {
		require.Contains(t, got, part)
	}
	ledger.Ledger{}.Reached(t.Context(), ledger.Run{})
}
