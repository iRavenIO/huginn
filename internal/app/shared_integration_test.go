//go:build integration

package app

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/instance"
	"github.com/iRavenIO/odin/pkg/testkit"

	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	routehealth "github.com/iRavenIO/huginn/internal/health"
	"github.com/iRavenIO/huginn/internal/meterkeys"
	"github.com/iRavenIO/huginn/internal/respcache"
	"github.com/iRavenIO/huginn/internal/store"
)

// installation opens the cache under a name of the test's own, with a user of the server who may touch nothing else.
func installation(t *testing.T, env *testkit.Env) (cache.Client, string) {
	t.Helper()
	ctx := context.Background()
	id := ids.New("tst")
	name, err := instance.Parse("t" + strings.ToLower(id[len(id)-14:]))
	require.NoError(t, err)
	address, password := env.Var("ODIN_CACHE_URL"), ids.New("tst")
	o, err := redis.ParseURL(address)
	require.NoError(t, err)
	admin := redis.NewClient(o)
	t.Cleanup(func() {
		assert.NoError(t, admin.Do(ctx, "ACL", "DELUSER", name.String()).Err())
		_ = admin.Close()
	})
	rule := []any{"ACL", "SETUSER", name.String(), "reset", "resetchannels", "on", ">" + password, "~" + name.CachePrefix() + "*"}
	for _, r := range cache.Rights {
		rule = append(rule, r)
	}
	require.NoError(t, admin.Do(ctx, rule...).Err())
	c, err := cache.Open(strings.Replace(address, "://", "://"+name.String()+":"+password+"@", 1), name)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c, name.CachePrefix()
}

// under lists the keys that begin with a prefix, as they are kept.
func under(t *testing.T, c cache.Client, prefix string) []string {
	t.Helper()
	v, err := c.Run(context.Background(), cache.NewScript("return redis.call('KEYS', ARGV[1])"), nil, prefix+"*")
	require.NoError(t, err)
	var out []string
	for _, k := range v.([]any) {
		out = append(out, k.(string))
	}
	slices.Sort(out)
	return out
}

type onlyRows struct {
	store.Store
	rows domain.Rows
}

func (o onlyRows) Load(context.Context) (domain.Rows, error) { return o.rows, nil }

type wall struct{ ahead time.Duration }

func (w *wall) Now() time.Time { return time.Now().Add(w.ahead) }

// Two installations on one cache. Everything of Huginn that writes there does so in both, for the same user, the same
// call and the same route; what one does then is not seen by the other, and nothing stands outside the two prefixes.
func TestTwoInstallations_OneCache(t *testing.T) {
	env, ctx := testkit.Stack(t), t.Context()
	raw := env.Cache()
	type side struct {
		cache   cache.Client
		prefix  string
		clock   *wall
		meter   *meterkeys.Meter
		health  *routehealth.Store
		answers respcache.Store
		cells   []meterkeys.Cell
		hold    *meterkeys.Hold
	}
	before := under(t, raw, "huginn:")
	const user, gw, hold = "usr_1", "gwi_1", "hld_1"
	own, shared := respcache.Key(user, "a"), respcache.Key(respcache.Shared, "b")
	start := func(version int64) *side {
		s := &side{clock: &wall{}}
		s.cache, s.prefix = installation(t, env)
		t.Cleanup(func() {
			for _, k := range under(t, raw, s.prefix) {
				assert.NoError(t, raw.Del(context.Background(), k))
			}
		})
		var err error
		s.meter, err = meterkeys.New(s.cache, s.clock)
		require.NoError(t, err)
		s.health, s.answers = routehealth.New(s.cache, product), respcache.Store{Cache: s.cache}

		ready, err := s.meter.Ready(ctx)
		require.NoError(t, err)
		require.False(t, ready, "the other installation's mark is seen")
		require.NoError(t, s.meter.Mark(ctx, "tok"))
		s.cells, err = meterkeys.Cells(meterkeys.Catalogue{Zone: time.UTC, Providers: map[string]*meterkeys.Budget{"prv_a": nil},
			Ceilings: []meterkeys.Ceiling{{SubjectKind: "user", SubjectID: user, Window: "month", Limit: 100}}},
			meterkeys.Caller{User: user}, "prv_a", s.clock.Now())
		require.NoError(t, err)
		_, done, err := s.meter.Correct(ctx, "tok", true, []meterkeys.Correction{{Cell: s.cells[0]}})
		require.NoError(t, err)
		require.True(t, done)
		require.NoError(t, s.meter.Heartbeat(ctx, gw))
		s.hold, err = s.meter.Reserve(ctx, meterkeys.Reservation{HoldID: hold, Gateway: gw, Call: "cal_1", Amount: 60, Cells: s.cells})
		require.NoError(t, err, "a hold of the other installation is counted here")

		e := respcache.Entry{Status: 200, Body: []byte(s.prefix)}
		for _, key := range []string{own, shared} {
			_, found := s.answers.Get(ctx, key)
			require.False(t, found, "the other installation's answer is given")
			require.NoError(t, s.answers.Put(ctx, key, user, e, time.Minute))
		}
		publisher := &catalog.Publisher{Store: onlyRows{rows: domain.Rows{Version: version}}, Cache: s.cache, Drivers: driver.NewRegistry(), Clock: clock.System{}}
		require.NoError(t, publisher.Publish(ctx))
		require.Equal(t, int64(0), served(t, s.health))
		require.NoError(t, s.health.Add(ctx, "nam_1", 1, "mdl_1", version))
		return s
	}
	north, south := start(9), start(4)

	// The newer document of one does not hold back the older one of the other.
	for s, version := range map[*side]int64{north: 9, south: 4} {
		doc, found, err := s.cache.Get(ctx, catalog.Key)
		require.NoError(t, err)
		require.True(t, found)
		c, err := domain.Decode([]byte(doc))
		require.NoError(t, err)
		assert.Equal(t, version, c.Version)
		assert.Equal(t, version, served(t, s.health))
	}
	for range 5 {
		_, err := north.health.Report(ctx, "rte_1", routehealth.Result{FirstByte: -1, Total: -1})
		require.NoError(t, err)
	}
	for _, s := range []*side{north, south} {
		require.NoError(t, s.health.Refresh(ctx, []string{"rte_1"}))
	}
	assert.True(t, north.health.State("rte_1").Open)
	assert.False(t, south.health.State("rte_1").Known)

	// A deleted user of one keeps the answers in the other, and is gone in the first, also from the shared ones.
	require.NoError(t, north.answers.DeleteUser(ctx, user))
	for _, key := range []string{own, shared} {
		_, found := north.answers.Get(ctx, key)
		assert.False(t, found, key)
		e, found := south.answers.Get(ctx, key)
		require.True(t, found, key)
		assert.Equal(t, south.prefix, string(e.Body))
	}

	// A rebuild finds the holds that live, under the name.
	state := func(s *side) meterkeys.Amounts {
		list, err := s.meter.State(ctx, s.cells)
		require.NoError(t, err)
		return list[0]
	}
	_, done, err := north.meter.Correct(ctx, "tok", true, []meterkeys.Correction{{Cell: north.cells[0], Sum: 5}})
	require.NoError(t, err)
	require.True(t, done)
	assert.Equal(t, meterkeys.Amounts{Settled: 5, Held: 60}, state(north))

	// The hold of a copy that died is given back, in its own installation only.
	north.clock.ahead = 2 * meterkeys.HoldLife
	n, err := north.meter.ReleaseOfLost(ctx, gw)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.Equal(t, meterkeys.Amounts{Settled: 5}, state(north))
	assert.Equal(t, meterkeys.Amounts{Held: 60}, state(south))
	released, err := south.meter.ReleaseLost(ctx, hold)
	require.NoError(t, err)
	assert.True(t, released)
	assert.Equal(t, meterkeys.Amounts{}, state(south))

	assert.Equal(t, before, under(t, raw, "huginn:"), "a key stands outside the two installations")
	for _, s := range []*side{north, south} {
		assert.NotEmpty(t, under(t, raw, s.prefix))
	}
}

func served(t *testing.T, h *routehealth.Store) int64 {
	t.Helper()
	m, err := h.Served(t.Context(), "nam_1", 1)
	require.NoError(t, err)
	return m["mdl_1"]
}
