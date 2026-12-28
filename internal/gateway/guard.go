package gateway

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/logx"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/guards"
)

// keepAliveEvery is how often a caller whose stream is held hears that the call lives.
const keepAliveEvery = 15 * time.Second

// guardNames are the ids whose guards apply: that of the name that serves, and, where a model is asked for past
// it, by its slug or by a wish outside the chain, those of every name that holds the model.
func (c *call) guardNames() []string {
	// The name a slug stands for has the id of its model.
	names := append([]string{c.found.ID}, c.index.Holders[c.found.ID]...)
	m, ok := c.index.BySlug[c.wishes.Model]
	// A wish that step 9 refuses brings no guard with it: none may tell what the model is.
	if ok && !slices.ContainsFunc(c.found.Models, func(x domain.NameModel) bool { return x.Model == m.ID }) &&
		c.mayLeaveChain() {
		names = append(names, c.index.Holders[m.ID]...)
	}
	return names
}

// mayLeaveChain tells whether the caller may wish for a model that the chain of the name does not hold.
func (c *call) mayLeaveChain() bool {
	return !c.chainOnly && (authz.Rule{Permission: anyModel}).Decide(c.caller) == nil
}

// guardInput is step 7: the guards of the name that serves. A guard that cannot be run refuses here, for both
// stages, so that such a call costs nothing.
func (c *call) guardInput() error {
	set := c.index.Guards.For(c.guardNames()...)
	if len(set) == 0 {
		return nil
	}
	var unread guards.Set
	for _, g := range set {
		if g.Unread {
			unread = append(unread, g)
		}
	}
	if err := c.unreadable(unread); err != nil {
		return err
	}
	// Vectors and moderations hold no text that a model produced.
	if c.req.Door != driver.DoorEmbeddings && c.req.Path != "moderations" {
		c.outputGuards = set.Stage(guards.Output)
	}
	return c.inputGuards(set.Stage(guards.Input))
}

// unreadable is what becomes of text that these guards cannot look at: refused, unless they all only flag.
func (c *call) unreadable(set guards.Set) error {
	c.fired(set.Unreadable())
	g, blocks := set.Blocks()
	if !blocks {
		return nil
	}
	f := guards.Fired{Guard: g.ID, Stage: g.Stage, Action: guards.Refuse, Reason: guards.NotReadable}
	c.fired([]guards.Fired{f})
	return refusal(f)
}

// lookInput runs the guards on every text the caller sends, and puts the masked body in place of the one
// received, for the provider and for the trace alike.
func (c *call) lookInput(set guards.Set, l *looking) error {
	if len(set) == 0 {
		return nil
	}
	parts, err := c.textParts()
	if err != nil {
		return c.unreadable(set)
	}
	var changed []driver.TextPart
	var fired []guards.Fired
	var refused *guards.Fired
	l.all(func() { changed, fired, refused = set.Until(l.ctx).Texts(parts) })
	c.fired(fired)
	switch {
	case refused != nil:
		return refusal(*refused)
	case c.ctx.Err() != nil:
		return errLeft
	case l.ctx.Err() != nil:
		if late := c.late(set); late != nil {
			return late
		}
		return nil
	}
	if len(changed) == 0 {
		return nil
	}
	body, err := c.replaceText(changed)
	if err != nil {
		return c.unreadable(set)
	}
	c.req.Body = body
	return nil
}

// refusal names the guard and the detector, never what was found.
func refusal(f guards.Fired) *errs.Error {
	details := map[string]any{"guard": f.Guard}
	if f.Detector != "" {
		details["detector"] = f.Detector
	}
	if f.Reason != "" {
		details["reason"] = f.Reason
	}
	return errs.New("guard_refused", details)
}

// fired keeps what the guards found for the trace, each once.
func (c *call) fired(list []guards.Fired) {
	for _, f := range list {
		if !slices.Contains(c.tr.guards, f) {
			c.tr.guards = append(c.tr.guards, f)
			c.logFired(f)
		}
	}
}

// logFired says which guard it was: a call refused for what it sent has no trace. A try is no call.
func (c *call) logFired(f guards.Fired) {
	if c.trial == nil {
		logx.Event(c.r.Context(), "guard.fired", logx.ID(f.Guard), logx.ErrorKind(logx.Word(f.Action)))
	}
}

// guarding is the output guards at work on one answer.
type guarding struct {
	c      *call
	answer *guards.Answer
	sse    bool
	room   int64 // of the program's room for answers, what the kept events take
	models []modelRun
	// looking is the time of the guards. left says that the call ended while they looked.
	looking *looking
	left    bool
}

// newGuarding makes the output guards of an answer. ctx ends with the call and its time.
func (c *call) newGuarding(ctx context.Context, sse bool) *guarding {
	l := c.g.looking(ctx)
	g := &guarding{c: c, answer: guards.NewAnswer(c.outputGuards.Until(l.ctx)), models: modelRuns(c.outputGuards), sse: sse, looking: l}
	g.answer.Everything = c.req.Door != driver.DoorNative
	return g
}

// look gives the chunks that may go to the caller now that this one has arrived.
func (g *guarding) look(chunk []byte, done bool) (out [][]byte, fail *errs.Error) {
	var err error
	switch {
	case g.c.tr.encoded:
		if err = g.answer.Unreadable(); err == nil {
			out = [][]byte{chunk}
		}
	case !g.sse:
		if g.answer.Blocks() && len(chunk) > guards.MaxHeld {
			return nil, tooLarge()
		}
		var body []byte
		g.looking.one(len(chunk), func() { body, err = g.answer.Plain(chunk) })
		if err == nil {
			if fail = g.judge(true); fail != nil {
				g.c.fired(g.answer.Fired())
				return nil, fail
			}
			out = [][]byte{body}
		}
	default:
		g.looking.one(g.answer.Whole()+len(chunk), func() { out, err = g.answer.Push(chunk) })
		if err == nil {
			if fail = g.judge(done); fail != nil {
				g.c.fired(g.answer.Fired())
				return out, fail
			}
		}
		if err == nil && done {
			var last [][]byte
			g.looking.one(g.answer.Whole(), func() { last, err = g.answer.End() })
			out = append(out, last...)
		}
	}
	g.c.fired(g.answer.Fired())
	// An answer that a guard has not seen whole is not kept for others.
	g.c.cache.unjudged = g.c.cache.unjudged || g.answer.Late()
	var refused *guards.Refusal
	switch {
	case errors.Is(err, guards.ErrStopped):
		g.left = true
		return nil, nil
	case errors.As(err, &refused):
		return out, refusal(refused.Fired)
	case err != nil:
		return nil, errs.New("internal_error")
	}
	return out, g.keep()
}

// keep takes room for what is kept back, or gives it back.
func (g *guarding) keep() *errs.Error {
	held := int64(g.answer.Held())
	if held > guards.MaxHeld {
		return tooLarge()
	}
	if !g.c.g.takeAnswer(held - g.room) {
		return errs.New("rate_limited", map[string]any{"retry_after": 1})
	}
	g.room = held
	return nil
}

// cut looks at what the guards had not looked at yet of an answer that ends too early, for what they record.
func (g *guarding) cut() {
	if g == nil {
		return
	}
	ctx, cancel := context.WithTimeoutCause(context.WithoutCancel(g.c.ctx), min(g.looking.left, restTime), guards.ErrTime)
	defer cancel()
	g.answer.Rest(ctx)
	g.c.fired(g.answer.Fired())
}

func (g *guarding) free() {
	g.looking.end()
	g.c.g.takeAnswer(-g.room)
	g.room = 0
}

func tooLarge() *errs.Error {
	return errs.New("upstream_error", map[string]any{"reason": "answer_too_large"})
}

// keepAlive sends an interim answer while nothing of the answer may be sent. It leaves the status open, so that
// a guard can still refuse with 400. stop must be called before anything else is written.
func (c *call) keepAlive() (stop func()) {
	if !c.req.Stream || !c.r.ProtoAtLeast(1, 1) {
		return func() {}
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		rc := http.NewResponseController(c.w)
		for {
			tick, stopTick := c.g.after(keepAliveEvery)
			select {
			case <-done:
				stopTick()
				return
			case <-c.r.Context().Done():
				stopTick()
				return
			case <-tick:
			}
			if err := rc.SetWriteDeadline(time.Now().Add(c.writeTime())); err != nil {
				logx.Event(c.r.Context(), "call.no_write_deadline")
			}
			c.w.WriteHeader(http.StatusProcessing)
		}
	})
	return sync.OnceFunc(func() { close(done); wg.Wait() })
}
