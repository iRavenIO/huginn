package pastcalls

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/guards"
)

// The reasons why a call of a model guard is not tried.
const (
	overCeiling = "ceiling"
	modelFailed = "model_failed"
	notMaskable = "not_maskable"
	outOfTime   = "time"
	noRequests  = "requests"
)

// asking is the model guard of a try: the most it can cost, and, once the person said yes, the model and the
// ceiling it is asked under. model is nil until then.
type asking struct {
	most  int64
	model guards.Asked
	under *guards.Cap
	// masks are the saved guards that hide text before this guard sees it in a call.
	masks guards.Set
	// name is the id of the name of the guard's model.
	name string
	// slowest is the longest that a request of this try took.
	mu      sync.Mutex
	slowest time.Duration
}

// sent tells whether a request was paid for, so that the answer has to say what was done.
func (a *asking) sent() bool {
	if a == nil || a.under == nil {
		return false
	}
	_, _, n := a.under.Totals()
	return n > 0
}

// ask sends one request, unless less time is left than the slowest one so far took: it would be paid and thrown
// away.
func (a *asking) ask(ctx context.Context, text string) (allow bool, reason string, late bool, err error) {
	a.mu.Lock()
	slowest := a.slowest
	a.mu.Unlock()
	if end, bounded := ctx.Deadline(); bounded && time.Until(end) < slowest {
		return false, "", true, nil
	}
	start := time.Now()
	allow, reason, err = a.model.Ask(ctx, text, a.under)
	a.mu.Lock()
	a.slowest = max(a.slowest, time.Since(start))
	a.mu.Unlock()
	return allow, reason, false, err
}

// masksBefore are the enabled mask guards of this stage that stand before the draft: before the saved one that it
// replaces, or all of them for a new one, which stands last.
func masksBefore(rows domain.Rows, id string, position int64, stage string) guards.Set {
	var list []domain.Guard
	for _, x := range rows.Guards {
		if x.Enabled && x.Action == guards.Mask && x.ID != id && (id == "" || x.Position < position) {
			list = append(list, x)
		}
	}
	slices.SortStableFunc(list, func(a, b domain.Guard) int { return cmp.Compare(a.Position, b.Position) })
	all, _ := guards.Compile(list) // one that cannot be read stays, and nothing is sent past it
	return slices.DeleteFunc(all, func(g guards.Guard) bool { return g.Stage != stage })
}

// Cost is what a try of a model guard can cost and did cost, in credits.
type Cost struct {
	Most    int64 `json:"most_credits"`
	Ceiling int64 `json:"ceiling_credits"` // 0: the model was not asked
	Spent   int64 `json:"spent_credits"`
	Asked   int   `json:"asked"` // requests to the model
}

func (a *asking) cost() *Cost {
	if a == nil {
		return nil
	}
	out := &Cost{Most: a.most}
	if a.under != nil {
		out.Ceiling, out.Spent, out.Asked = a.under.Totals()
	}
	return out
}

// atMost is the cost of the most requests that a try may send.
func atMost(one int64, requests int) int64 {
	if one > math.MaxInt64/int64(requests) {
		return math.MaxInt64
	}
	return one * int64(requests)
}

// modelVerdict asks the guard's model about a call, as the gateway does: the same part of the text, in pieces.
func (s *Service) modelVerdict(ctx context.Context, g guards.Guard, asked *asking, names []string, c span, text string) verdict {
	texts, why := s.judged(ctx, g, asked.masks.For(names...).Until(ctx), c, text)
	if why != "" {
		return verdict{skip: why}
	}
	pieces, ok := guards.Pieces(strings.Join(texts, "\n"))
	if !ok {
		return verdict{skip: tooLarge}
	}
	for _, piece := range pieces {
		allow, reason, late, err := asked.ask(ctx, piece)
		switch {
		case late:
			return verdict{skip: outOfTime}
		case errors.Is(err, guards.ErrRequests):
			return verdict{skip: noRequests}
		case errors.Is(err, guards.ErrCeiling):
			return verdict{skip: overCeiling}
		case err != nil:
			return verdict{skip: modelFailed}
		case !allow:
			effect := flags
			if g.Action == guards.Refuse {
				effect = refuses
			}
			return verdict{effect: effect, reason: reason}
		}
	}
	return verdict{}
}

// judged is the text of a call that the guard sends to its model, as the masks before it leave it, or why
// nothing of it is sent.
func (s *Service) judged(ctx context.Context, g guards.Guard, masks guards.Set, c span, text string) (texts []string, why string) {
	for _, m := range masks {
		if m.Unread {
			return nil, notReadable
		}
	}
	if g.Stage == guards.Output {
		a := guards.NewAnswer(guards.Set{g.Until(ctx)})
		a.Everything = true
		var err error
		if c.Stream && !strings.HasPrefix(strings.TrimSpace(text), "{") {
			if _, err = a.Push([]byte(text)); err == nil {
				_, err = a.End()
			}
		} else {
			_, err = a.Plain([]byte(text))
		}
		found, _, lost := a.Unjudged(guards.Judged{})
		if err != nil || lost {
			return nil, notReadable
		}
		for i := range found {
			res := masks.Look(found[i])
			if res.Refused != nil {
				return nil, masked(res.Refused.Reason)
			}
			found[i] = res.Text
		}
		return found, stopped(ctx)
	}
	d, ok := s.Drivers.ForDoor(driver.Door(c.Door))
	if !ok {
		return nil, notReadable
	}
	door, body := driver.Door(c.Door), []byte(text)
	parts, err := d.TextParts(door, body)
	if err != nil {
		return nil, notReadable
	}
	if len(masks) > 0 {
		changed, _, refused := masks.Texts(parts)
		if refused != nil {
			return nil, masked(refused.Reason)
		}
		if why := stopped(ctx); why != "" {
			return nil, why
		}
		if len(changed) > 0 {
			if body, err = d.ReplaceText(door, body, changed); err != nil {
				return nil, notReadable
			}
			if parts, err = d.TextParts(door, body); err != nil {
				return nil, notReadable
			}
		}
	}
	if g.Model.Send == "last_user_message" {
		parts = driver.LastUserMessage(body, parts)
	}
	for _, p := range parts {
		if p.Text != "" {
			texts = append(texts, p.Text)
		}
	}
	return texts, ""
}

// masked is the reason for a text that a mask cannot hide.
func masked(reason string) string {
	if reason == guards.NotMaskable {
		return notMaskable
	}
	return notReadable
}

// stopped says why a text that the masks did not finish is not sent: the time of the try ended on them.
func stopped(ctx context.Context) string {
	if ctx.Err() != nil {
		return outOfTime
	}
	return ""
}

func nameID(rows domain.Rows, name string) string {
	for _, x := range rows.Names {
		if x.Name == name {
			return x.ID
		}
	}
	return ""
}
