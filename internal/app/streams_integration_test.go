//go:build integration

package app

import (
	"slices"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A newer service has its subjects in the shared stream. The migrate command of this program must leave them there.
func TestMigrate_KeepsTheSubjectsOfVor(t *testing.T) {
	const vor = "odin.vor.>"
	s := prepare(t)
	s.migrate(t)
	nc, err := nats.Connect(s.stack.Var("ODIN_QUEUE_URL"))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	subjects := func() jetstream.StreamConfig {
		stream, err := js.Stream(t.Context(), "EVENTS")
		require.NoError(t, err)
		return stream.CachedInfo().Config
	}
	if cfg := subjects(); !slices.Contains(cfg.Subjects, vor) {
		cfg.Subjects = append(cfg.Subjects, vor)
		_, err = js.UpdateStream(t.Context(), cfg)
		require.NoError(t, err)
	}
	s.migrate(t)
	assert.Contains(t, subjects().Subjects, vor)
}
