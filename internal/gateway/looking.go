package gateway

import (
	"context"
	"errors"
	"time"

	"github.com/iRavenIO/odin/pkg/errs"

	"github.com/iRavenIO/huginn/internal/guards"
)

const (
	// lookTime is how long the pattern guards may look: at all the texts of a question together, and at an answer
	// for each time something of it is looked at (forText).
	lookTime = 15 * time.Second
	// forEach is how much text gets that time. For a longer text that is looked at whole it is added as often as
	// this is begun.
	forEach = 1 << 20
	// restTime is how long they may look at the rest of an answer whose caller has left.
	restTime = time.Second
)

// errLeft says that the caller left, or the service stops, while guards looked at what was sent.
var errLeft = errors.New("gateway: the call ended while its guards looked")

// looking bounds the time of the pattern guards of one stage. Its clock runs only while they look, so that a slow
// provider, caller or guard's model does not use it up. Its context also ends with the call.
type looking struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	now    func() time.Time
	left   time.Duration
}

func (g *Gateway) looking(ctx context.Context) *looking {
	l := &looking{left: g.lookTime, now: g.lookNow}
	l.ctx, l.cancel = context.WithCancelCause(ctx)
	return l
}

// all lets the guards look at a part of a question. The caller chose how long it is, so all parts share one time.
func (l *looking) all(look func()) { l.left -= l.run(l.left, look) }

// one lets the guards look at an answer, at size bytes that they go through whole. How often they do so grows with
// the answer and not with what the caller sent, so each look has a time of its own: a sum would end every answer
// that is long enough.
func (l *looking) one(size int, look func()) { l.run(forText(l.left, size), look) }

// run lets the guards look for at most a time, and tells how long they did. What they say counts only if the
// context has not ended after it.
func (l *looking) run(most time.Duration, look func()) (took time.Duration) {
	if most <= 0 {
		l.cancel(guards.ErrTime)
	}
	since := l.now()
	t := time.AfterFunc(most, func() { l.cancel(guards.ErrTime) })
	defer func() {
		t.Stop()
		if took = l.now().Sub(since); took >= most {
			l.cancel(guards.ErrTime)
		}
	}()
	look()
	return took
}

// forText is the time for a text of which nobody can say that it is long on purpose: an answer that is looked at
// whole. Its length is bounded where it is kept back.
func forText(d time.Duration, size int) time.Duration {
	return d * time.Duration(max(1, (min(size, guards.MaxHeld)+forEach-1)/forEach))
}

func (l *looking) end() { l.cancel(nil) }

// late is what becomes of a text that the guards of a set could not look at in their time.
func (c *call) late(set guards.Set) *errs.Error {
	fired, refused := set.Late()
	c.fired(fired)
	if refused != nil {
		return refusal(*refused)
	}
	c.cache.unjudged = true
	return nil
}
