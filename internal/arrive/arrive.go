// Package arrive gives the body of a request a time in which it must arrive.
package arrive

import (
	"errors"
	"io"
	"net/http"
	"time"
)

// Time is how long a body may take. A door that takes longer bodies sets its own time in its place.
const Time = 20 * time.Second

// Within stands around the whole router, so that the time runs before anything else reads the body, and no route
// can be without it. The end is taken away when the whole body is there, since it would cut a long answer. It
// stays when the body is refused, so that its rest is not waited for.
func Within(wait time.Duration, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil && r.Body != http.NoBody {
			conn := http.NewResponseController(w)
			_ = conn.SetReadDeadline(time.Now().Add(wait))
			r.Body = &body{ReadCloser: r.Body, conn: conn}
		}
		next.ServeHTTP(w, r)
	})
}

type body struct {
	io.ReadCloser
	conn *http.ResponseController
	here bool
}

func (b *body) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if errors.Is(err, io.EOF) && !b.here {
		b.here = true
		_ = b.conn.SetReadDeadline(time.Time{})
	}
	return n, err
}
