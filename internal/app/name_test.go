package app

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/install"
	"github.com/iRavenIO/odin/pkg/testkit"
)

func TestProducts_AreReadFromTheEntry(t *testing.T) {
	for raw, want := range map[string]string{
		"": "on", `{"v":1,"state":"installed"}`: "on", `{"v":1,"products":["heimdall","odin","huginn"]}`: "off",
		`{"v":1,"products":["heimdall","odin","huginn","saga"]}`: "on", `{`: "not known",
	} {
		now := testkit.Clock(time.Now())
		store := testkit.Cache(now)
		p := &program{cache: store, install: install.NewReader(store, now)}
		if raw != "" {
			require.NoError(t, p.cache.Set(t.Context(), cache.Key("odin", "install"), raw, 0))
		}
		on, err := p.sagaOn(t.Context())
		got := map[bool]string{true: "on", false: "off"}[on]
		if err != nil {
			got = "not known"
		}
		assert.Equal(t, want, got, raw)
	}
}

func TestBoot_NeedsTheName(t *testing.T) {
	env := map[string]string{"ODIN_BASE_URL": "http://x", "ODIN_TENANT_ID": "ten_1", "ODIN_HUGINN_DB_URL": "http://x", "ODIN_CACHE_URL": "redis://x",
		"ODIN_QUEUE_URL": "nats://x", "ODIN_KEYSERVICE_URL": "http://x", "ODIN_KEYSERVICE_TOKEN_FILE": "/x"}
	for _, name := range []string{"", "North", "default", "a:b", "north"} {
		env["ODIN_NAME"] = name
		b, err := readBoot(func(k string) string { return env[k] })
		if name != "north" {
			require.ErrorContains(t, err, "ODIN_NAME", name)
			continue
		}
		require.NoError(t, err)
		p := &program{boot: b}
		assert.Equal(t, "north_huginn", p.database())
	}
}
