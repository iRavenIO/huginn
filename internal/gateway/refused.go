package gateway

import (
	"cmp"
	"time"

	"github.com/iRavenIO/odin/pkg/queue"

	"github.com/iRavenIO/huginn/internal/domain"
)

// A call that is refused with nothing held has no settlement, so its record of usage and its trace are made
// here.
const (
	refusedFor = time.Minute
	// maxRefusals is how many callers, names and codes are gathered at once; past that each refusal is told alone.
	maxRefusals = 10_000
)

// toldRefusals are the codes of a refusal that is told. Those that come in floods are gathered.
var toldRefusals = map[string]bool{"rule_refused": false, "guard_refused": false, "guard_failed": false,
	"price_missing": false, "model_unavailable": true, "ceiling_reached": true, "rate_limited": true}

// cell is that of the ceiling that refused, so that each ceiling counts its own.
type refusalKind struct{ who, name, code, cell string }

// unheld is one refused call, as it is told: its record and, unless the caller turned traces off, its trace.
type unheld struct {
	row   map[string]any
	actor queue.Actor
	trace *traceJob
}

// gathered is what one kind of refusal left out since it was last told.
type gathered struct {
	since time.Time
	left  int
	last  unheld
}

// tellUnheld tells of the call if it was refused by a rule, a guard, a ceiling, a limit or for want of a
// candidate. Neither the record nor the trace holds anything the caller sent but the tags.
func (c *call) tellUnheld() {
	if c.failed == nil || c.asJob != nil || c.guarded != "" || c.index == nil {
		return
	}
	floods, told := toldRefusals[c.failed.Code]
	if !told {
		return
	}
	if c.found == nil {
		// Refused before the name was resolved: only a name that exists is kept, never the caller's text.
		name := c.name
		if c.index.ByName[name] == nil && c.index.BySlug[name] == nil {
			name = ""
		}
		c.found = &domain.DocName{Name: name}
	}
	c.status, c.took = "refused", c.g.Clock.Now().Sub(c.start)
	u := unheld{row: c.row(), actor: c.actor()}
	k := c.g.kept()
	header := c.r.Header.Get("Odin-Trace")
	if at := lower(k.level(c.found.Name, header), levelFacts); at != levelOff {
		c.tr.level, c.tr.header = at, header
		u.trace = c.job(nil)
		u.trace.rec.Name = cmp.Or(u.trace.rec.Name, "unknown")
		u.trace.rec.ModelName = u.trace.rec.Name
		u.trace.rec.Withheld = true
	}
	if !floods {
		c.g.tell(u, 1)
		return
	}
	c.g.gather(refusalKind{cmp.Or(c.caller.Key, c.caller.User), c.found.Name, c.failed.Code, u.row["refused_by"].(string)}, u)
}

// gather tells the first refusal of a kind at once and counts those of the next minute, which are told as one.
func (g *Gateway) gather(kind refusalKind, u unheld) {
	now := g.Clock.Now()
	g.mu.Lock()
	e := g.refusals[kind]
	n := 1
	switch {
	case e == nil:
		if len(g.refusals) < maxRefusals {
			g.refusals[kind] = &gathered{since: now}
		}
	case now.Sub(e.since) >= refusedFor:
		n, e.left, e.since = e.left+1, 0, now
	default:
		e.left++
		e.last = u
		n = 0
	}
	g.mu.Unlock()
	if n > 0 {
		g.tell(u, n)
	}
}

// tellGathered tells what was left out, of every kind whose minute is over, or of all when the service stops.
func (g *Gateway) tellGathered(now time.Time, all bool) {
	type due struct {
		u unheld
		n int
	}
	var list []due
	g.mu.Lock()
	for kind, e := range g.refusals {
		switch {
		case !all && now.Sub(e.since) < refusedFor:
		case e.left == 0:
			delete(g.refusals, kind)
		default:
			list = append(list, due{e.last, e.left})
			e.left, e.since = 0, now
		}
	}
	g.mu.Unlock()
	for _, d := range list {
		g.tell(d.u, d.n)
	}
}

// tell publishes the record and the trace of a refusal that stands for n calls.
func (g *Gateway) tell(u unheld, n int) {
	u.row["stands_for"] = n
	g.keep(&pending{row: u.row, actor: u.actor})
	if u.trace != nil {
		u.trace.rec.StandsFor = uint32(n)
		g.sendFacts(u.trace)
	}
}

// sendFacts sends a trace that holds no content, if the copy has a place for it.
func (g *Gateway) sendFacts(j *traceJob) {
	g.mu.Lock()
	full := g.noTraces || g.factTraces >= g.maxFacts
	if !full {
		g.factTraces++
		g.tracesUnderWay.Add(1)
	}
	g.mu.Unlock()
	if full {
		g.drop("bound")
		return
	}
	go g.deliverTrace(j)
}
