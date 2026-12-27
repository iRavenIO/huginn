package pastcalls

import (
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
)

// One member has at most half of the places, so that there is one for the next. The two routes share them.
func TestPast_Bounds_OneMember(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "hello"))
	entered, end := make(chan struct{}, 2), make(chan struct{})
	var lists atomic.Int32
	b.saga.answers(func(_ http.ResponseWriter, r *http.Request) bool {
		if strings.HasSuffix(r.URL.Path, "/traces") && lists.Add(1) <= 2 {
			entered <- struct{}{}
			<-end
		}
		return false
	})
	var slow sync.WaitGroup
	for range 2 {
		slow.Go(func() {
			status, out := b.send(b.owner, guardsPath, emails("input", "refuse"))
			assert.Equal(t, 200, status, out)
		})
	}
	<-entered
	<-entered
	status, out := b.send(b.owner, rulesPath, ruleBody(`[]`, `{"refuse":"no"}`))
	assert.Equal(t, 429, status, out)
	other := b.issuer.Token(t, map[string]any{"role": "owner"})
	status, out = b.send(other, guardsPath, emails("input", "refuse"))
	assert.Equal(t, 200, status, out)
	close(end)
	slow.Wait()
	status, out = b.send(b.owner, guardsPath, emails("input", "refuse"))
	assert.Equal(t, 200, status, out)
}
