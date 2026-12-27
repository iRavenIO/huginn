//go:build integration

package app

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	huginn "github.com/iRavenIO/huginn"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/sealer"
	"github.com/iRavenIO/odin/pkg/settings"
	"github.com/stretchr/testify/require"
)

func TestCatalog_PrivateAddressFollowsTheSwitch(t *testing.T) {
	p := newPanel(t)
	entry := cache.Key("odin", "settings", "huginn")
	keepEntry(t, p.cache, entry)
	write := func(on bool, version int) {
		require.NoError(t, p.cache.Set(context.Background(), entry,
			fmt.Sprintf(`{"v":1,"values":{%q:{"value":%t,"version":%d}}}`, settings.AllowPrivate, on, version), 0))
	}
	write(true, 1)

	// The service as the program wires it, with the settings it follows.
	prog := &program{boot: boot{tenant: p.issuer.Tenant}, db: p.db, cache: p.cache, queue: p.queue,
		sealer: p.service.Sealer.(*sealer.Sealer), settings: huginn.Settings()}
	heard := make(chan struct{}, 4)
	prog.settings.OnChange(settings.AllowPrivate, func() { heard <- struct{}{} })
	require.NoError(t, prog.settings.Start(t.Context(), p.cache, p.queue))
	rt := authz.NewRouter(authz.Deps{
		Limits:       httpx.Limits{Product: product, Cache: p.cache, Clock: clock.System{}},
		BaseURL:      p.issuer.Base,
		InstallState: func(context.Context) (string, error) { return "installed", nil },
		Verifier:     p.issuer.Verifier(),
	})
	prog.catalog().Register(rt)
	p.handler = rt.Public()

	body := func(name, address string) string {
		return `{"driver":"openai","name":"` + name + `","base_url":"` + address + `","secret":"` + secret + `"}`
	}
	never := func() {
		for _, address := range []string{"https://127.0.0.1/v1", "https://169.254.169.254/v1"} {
			p.refused("invalid_request", "POST", "providers", body("never", address))
		}
	}
	p.ok(http.StatusCreated, "POST", "providers", body("inside", "https://10.0.0.1/v1"))
	never()

	write(false, 2)
	require.NoError(t, p.queue.Publish(t.Context(), "odin.odin.setting.changed", queue.Actor{},
		map[string]any{"name": settings.AllowPrivate, "version": 2}))
	<-heard
	p.refused("invalid_request", "POST", "providers", body("later", "https://10.0.0.2/v1"))
	never()
}
