package meter

import (
	"context"
	"errors"
	"sync"

	"github.com/iRavenIO/odin/pkg/ch"
	"github.com/iRavenIO/odin/pkg/settings"
)

// A connection made from the settings of the trace store belongs in odin/pkg/migrate.

// TraceSettings is what the connection reads; *settings.Set is one.
type TraceSettings interface {
	Text(name string) string
	Bool(name string) bool
	Secret(ctx context.Context, name string) ([]byte, error)
}

// Connect answers the trace store that the settings name now, once ready says that its tables are there.
func Connect(s TraceSettings, ready func() bool) func(context.Context) (*ch.Conn, error) {
	const at = "odin.resource.trace_store."
	var mu sync.Mutex
	var made ch.Config
	var conn *ch.Conn
	return func(ctx context.Context) (*ch.Conn, error) {
		if !ready() {
			return nil, errors.New("meter: the trace store is not ready")
		}
		password, err := s.Secret(ctx, at+"password")
		if err != nil && !errors.Is(err, settings.ErrNotSet) {
			return nil, err
		}
		cfg := ch.Config{Address: s.Text(at + "endpoint"), User: s.Text(at + "user"), Password: string(password), TLS: s.Bool(at + "secure")}
		mu.Lock()
		defer mu.Unlock()
		if conn != nil && cfg.Address == made.Address && cfg.User == made.User && cfg.Password == made.Password && cfg.TLS == made.TLS {
			return conn, nil
		}
		next, err := ch.Open(cfg)
		if err != nil {
			return nil, err
		}
		if conn != nil {
			_ = conn.Close()
		}
		conn, made = next, cfg
		return conn, nil
	}
}
