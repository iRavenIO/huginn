// Package inspect holds the two routes of the catalog service that look at the providers: the health of the
// routes, and one small test call of a provider.
package inspect

import (
	"context"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/queue"

	"github.com/iRavenIO/huginn/internal/alerts"
	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/health"
	"github.com/iRavenIO/huginn/internal/meterkeys"
	"github.com/iRavenIO/huginn/internal/store"
)

const (
	read      = "huginn.catalog.read"
	providers = "huginn.providers.write"
	// testsAMinute bounds the test calls of one member.
	testsAMinute = 10
)

// Service holds what the routes need.
type Service struct {
	Store   store.Store
	Drivers *driver.Registry
	Sealer  catalog.Sealer
	Queue   queue.Publisher
	// Meter and Health are nil without a cache.
	Meter  *meterkeys.Meter
	Health *health.Store
	Clock  clock.Clock
	Tenant string
	Zone   func() (*time.Location, error)
	// AllowPrivate tells whether a provider may stand at a private address. Nil means that it may not.
	AllowPrivate func() bool

	// dial and bound are replaced by tests only. No setting reaches them.
	dial  func(context.Context, string, string) (net.Conn, error)
	bound func(context.Context) (context.Context, context.CancelFunc)

	mu      sync.Mutex
	waiting []*pending
	teller  *alerts.Teller
}

// Register adds the routes, each with its permission.
func (s *Service) Register(rt *authz.Router) {
	const base = "/huginn/v1/admin/"
	rt.Handle("GET "+base+"health", s.health, authz.Rule{Permission: read})
	rt.Handle("POST "+base+"providers/{id}/test", s.test, authz.Rule{Permission: providers},
		httpx.Rate("huginn_provider_test", testsAMinute))
}

type routeHealth struct {
	Route     string     `json:"route"`
	Model     string     `json:"model"`
	Provider  string     `json:"provider"`
	State     string     `json:"state"`
	OpenUntil *time.Time `json:"open_until"`
	FirstByte *int64     `json:"ttfb_ms"`
	Total     *int64     `json:"total_ms"`
	OK        *int64     `json:"ok_10m"`
	Fail      *int64     `json:"fail_10m"`
}

func describe(model string, r domain.DocRoute, x health.State) routeHealth {
	out := routeHealth{Route: r.ID, Model: model, Provider: r.Provider, State: "closed"}
	if x.Open {
		out.State, out.OpenUntil = "open", &x.OpenUntil
	}
	measured := func(ms int64) *int64 {
		if ms == 0 {
			return nil
		}
		return &ms
	}
	out.FirstByte, out.Total = measured(x.FirstByteMs), measured(x.TotalMs)
	if x.Known || x.Calls > 0 {
		ok := x.Calls - x.Failed
		out.OK, out.Fail = &ok, &x.Failed
	}
	return out
}

// health answers what the copies of the gateway share of every route, in the order of the catalogue. A route
// that cannot be read is not shown as healthy: the answer is an error.
func (s *Service) health(w http.ResponseWriter, r *http.Request) error {
	rows, err := s.Store.Load(r.Context())
	if err != nil {
		return errs.New("store_unavailable", map[string]any{"store": "small"})
	}
	models := domain.Build(rows, s.Clock.Now()).Models
	var ids []string
	for _, m := range models {
		for _, x := range m.Routes {
			ids = append(ids, x.ID)
		}
	}
	if s.Health == nil || s.Health.Refresh(r.Context(), ids) != nil {
		return errs.New("cache_unavailable")
	}
	out := []routeHealth{}
	for _, m := range models {
		for _, x := range m.Routes {
			out = append(out, describe(m.ID, x, s.Health.State(x.ID)))
		}
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"routes": out})
}
