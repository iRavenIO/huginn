// Package asmember reads routes of another product for a signed-in member, with that member's own token. It never writes and never has a token of its own.
package asmember

import (
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// ErrNotAllowed is the answer to a request that a client of this package does not make.
var ErrNotAllowed = errors.New("asmember: only the named reads are allowed")

// Token is the token that a request came with, or empty.
func Token(r *http.Request) string {
	kind, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok || !strings.EqualFold(kind, "Bearer") {
		return ""
	}
	return token
}

// only lets through what a client may ask for and nothing else: it holds the token of a member, who may do
// much more than this program may do for them.
type only struct {
	base    *url.URL
	allowed func(path string) bool
	next    *http.Transport
}

// CloseIdleConnections is what http.Client asks its transport for.
func (o *only) CloseIdleConnections() { o.next.CloseIdleConnections() }

func (o *only) RoundTrip(r *http.Request) (*http.Response, error) {
	path, under := strings.CutPrefix(r.URL.EscapedPath(), strings.TrimRight(o.base.EscapedPath(), "/"))
	if r.Method != http.MethodGet || r.Body != nil && r.Body != http.NoBody || r.URL.Scheme != o.base.Scheme || r.URL.Host != o.base.Host ||
		r.URL.User != nil || r.Host != "" && r.Host != o.base.Host || !under || !o.allowed(path) {
		if r.Body != nil {
			_ = r.Body.Close()
		}
		return nil, ErrNotAllowed
	}
	return o.next.RoundTrip(r)
}

// Client makes a client that reads the allowed paths under the base address and nothing else. It has its own
// connections, without the proxy of the environment, and follows no redirect: the token goes to the base address
// alone. The caller closes its idle connections.
func Client(base string, conns int, allowed func(path string) bool) (*http.Client, error) {
	u, err := url.Parse(base)
	if err != nil || u.Host == "" || u.Scheme != "https" && u.Scheme != "http" {
		return nil, errors.New("asmember: the base address is not one")
	}
	next := &http.Transport{MaxIdleConnsPerHost: conns, TLSHandshakeTimeout: 5 * time.Second, IdleConnTimeout: 5 * time.Second}
	return &http.Client{Transport: &only{u, allowed, next},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, nil
}
