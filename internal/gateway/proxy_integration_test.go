//go:build integration

package gateway

import (
	"io"
	"net"
	"net/url"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/testkit"
)

// proxy stands between a client and the stack's cache, so that a test can cut the way without touching the
// cache itself. It is cut before the client's first command: a client of a cluster learns the nodes' own
// addresses with that command.
type proxy struct {
	t       *testing.T
	address string
	target  string
	client  cache.Client

	mu    sync.Mutex
	l     net.Listener
	conns []net.Conn
}

func newProxy(t *testing.T) *proxy {
	t.Helper()
	u, err := url.Parse(testkit.Stack(t).Var("ODIN_CACHE_URL"))
	require.NoError(t, err)
	p := &proxy{t: t, target: u.Host, address: "127.0.0.1:0"}
	p.start()
	t.Cleanup(p.stop)
	u.Host = p.address
	p.client, err = cache.Open(u.String(), testkit.Stack(t).Name())
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.client.Close() })
	return p
}

func (p *proxy) start() {
	l, err := net.Listen("tcp", p.address)
	require.NoError(p.t, err)
	p.mu.Lock()
	p.l, p.address = l, l.Addr().String()
	p.mu.Unlock()
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", p.target)
			if err != nil {
				_ = in.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, in, out)
			p.mu.Unlock()
			go func() { _, _ = io.Copy(out, in) }()
			go func() { _, _ = io.Copy(in, out) }()
		}
	}()
}

func (p *proxy) stop() {
	p.mu.Lock()
	defer p.mu.Unlock()
	_ = p.l.Close()
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
}
