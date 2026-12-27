//go:build integration

package app

import (
	"context"
	"strings"
	"testing"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The programs of these tests run under the real names. What they made is removed when the test ends, also
// when it fails: the keys and consumers of Huginn that were not there before, and nothing else.
func removeWhatIsNew(t *testing.T, stack *testkit.Env, store cache.Client) {
	t.Helper()
	ctx := context.Background()
	keys := cache.NewScript("return redis.call('KEYS', 'huginn:*')")
	list := func() map[string]bool {
		v, err := store.Run(ctx, keys, nil)
		require.NoError(t, err)
		out := map[string]bool{}
		for _, k := range v.([]any) {
			out[k.(string)] = true
		}
		return out
	}
	nc, err := nats.Connect(stack.Var("ODIN_QUEUE_URL"))
	require.NoError(t, err)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	consumers := func() map[string]bool {
		out := map[string]bool{}
		s, err := js.Stream(ctx, "EVENTS")
		if err != nil {
			return out
		}
		for name := range s.ConsumerNames(ctx).Name() {
			if strings.HasPrefix(name, "huginn-") {
				out[name] = true
			}
		}
		return out
	}
	before, had := list(), consumers()
	t.Cleanup(func() {
		defer nc.Close()
		for name := range consumers() {
			if !had[name] {
				assert.NoError(t, js.DeleteConsumer(ctx, "EVENTS", name))
			}
		}
		for k := range list() {
			if !before[k] {
				assert.NoError(t, store.Del(ctx, k))
			}
		}
	})
}
