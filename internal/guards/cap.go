package guards

// A model guard tried on past calls asks its model under a ceiling of cost that a person agreed to.

import (
	"context"
	"errors"
	"sync"
)

var (
	// ErrCeiling says that the model was not asked: what it may cost does not fit under the ceiling of the try.
	ErrCeiling = errors.New("guards: the ceiling of the try is reached")
	// ErrRequests says that the try has sent as many requests as it may.
	ErrRequests = errors.New("guards: the try may send no more requests")
	// ErrModel says that the model could not be asked or understood.
	ErrModel = errors.New("guards: the model did not judge")
)

// Asked is the model of a guard as a try asks it.
type Asked interface {
	// Most is the most that one request may cost, in credits.
	Most() int64
	// Ask asks about one text, under the cap. No text is kept.
	Ask(ctx context.Context, text string, under *Cap) (allow bool, reason string, err error)
}

// Cap holds what a try may cost. A request takes its amount before it is sent, so that the requests under way at
// once are never more together than the ceiling. It is safe for use at once.
type Cap struct {
	mu                  sync.Mutex
	ceiling, held, cost int64
	// under counts the requests that were counted and not yet done, sent those that left.
	under, sent int
	mostAsked   int
	done        sync.Cond
}

// NewCap makes the cap of a try: its ceiling in credits, and how many requests it may send.
func NewCap(ceiling int64, requests int) *Cap {
	c := &Cap{ceiling: ceiling, mostAsked: requests}
	c.done.L = &c.mu
	return c
}

// Raise raises what one request holds from have to want. False is that it does not fit.
func (c *Cap) Raise(have, want int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	more := max(0, want-have)
	if more > c.ceiling-c.cost-c.held {
		return false
	}
	c.held += more
	return true
}

// Done ends a request that was counted: what it held, what it cost, and whether it was sent at all.
func (c *Cap) Done(held, cost int64, sent bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.held -= held
	c.cost += max(0, cost)
	c.under--
	if sent {
		c.sent++
	}
	c.done.Broadcast()
}

// Count counts one request, which Done ends. False is that the try may send no more. What is not sent in the end
// is not counted, so while as many are under way as may still be sent, it waits to see whether they are.
func (c *Cap) Count() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for c.sent < c.mostAsked && c.sent+c.under >= c.mostAsked {
		c.done.Wait()
	}
	if c.sent >= c.mostAsked {
		return false
	}
	c.under++
	return true
}

// Totals is what the try has cost and how many requests it sent.
func (c *Cap) Totals() (ceiling, cost int64, asked int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ceiling, c.cost, c.sent
}
