package pastcalls

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/guards"
)

// mostNames is how many names Saga takes in one filter.
const mostNames = 100

func (s *Service) tryGuard(w http.ResponseWriter, r *http.Request) error {
	caller, _, err := member(r)
	if err != nil {
		return err
	}
	var b guardAsk
	if err := httpx.Decode(r, &b, maxBody); err != nil {
		return err
	}
	f, limit, err := window{b.From, b.To, b.Limit}.read(s.Clock.Now())
	if err != nil {
		return err
	}
	rows, err := s.rows(r)
	if err != nil {
		return err
	}
	draft, g, err := s.Catalog.DraftGuard(rows, b.ID, b.Guard)
	if err != nil {
		return err
	}
	of := newNames(rows, g)
	f.names = of.asked()
	// A guard that asks a model: the person is told the most the try can cost, and it is asked only under the
	// ceiling that the person then names.
	var asked *asking
	if g.Model != nil && s.Models != nil {
		model, err := s.Models(r.Context(), caller, g)
		if err != nil {
			return err
		}
		asked = &asking{most: atMost(model.Most(), limit), masks: masksBefore(rows, b.ID, draft.Position, g.Stage), name: nameID(rows, g.Model.Name)}
		if b.Ceiling != nil {
			if *b.Ceiling < 1 {
				return httpx.Invalid("ceiling_credits")
			}
			done, err := s.yes(r.Context(), caller.User, b.Confirmation)
			if err != nil {
				return err
			}
			defer done()
			asked.model, asked.under = model, guards.NewCap(min(*b.Ceiling, asked.most), limit)
		} else if b.Confirmation != "" {
			return httpx.Invalid("confirmation")
		}
	} else if b.Ceiling != nil || b.Confirmation != "" {
		return httpx.Invalid("ceiling_credits")
	}
	return s.answer(w, r, look{what: "guard", id: b.ID, filter: f, limit: limit, asked: asked, judge: func(ctx context.Context) func(span) verdict {
		return s.guardJudge(ctx, g, of, asked)
	}})
}

func (s *Service) rows(r *http.Request) (domain.Rows, error) {
	rows, err := s.Catalog.Store.Load(r.Context())
	if err != nil {
		return rows, errors.Join(errs.New("store_unavailable", map[string]any{"store": "small"}), err)
	}
	return rows, nil
}

// names tells which calls a guard applies to, by the name that served, as the gateway does (guardNames): the
// guards of the name, and for the slug of a model those of every enabled name that holds it.
type names struct {
	guard  guards.Guard
	ids    map[string][]string // a name or a slug, to the ids it stands for
	listed []string
}

func newNames(rows domain.Rows, g guards.Guard) names {
	n := names{guard: g, ids: map[string][]string{}}
	holders := map[string][]string{}
	for _, x := range rows.Names {
		for _, m := range x.Models {
			if x.Enabled {
				holders[m.Model] = append(holders[m.Model], x.ID)
			}
		}
	}
	for _, m := range rows.Models {
		n.ids[m.Slug] = append([]string{m.ID}, holders[m.ID]...)
	}
	for _, x := range rows.Names {
		n.ids[x.Name] = []string{x.ID}
	}
	for _, x := range rows.Names {
		if n.applies(x.Name) {
			n.listed = append(n.listed, x.Name)
		}
	}
	for _, m := range rows.Models {
		if n.applies(m.Slug) {
			n.listed = append(n.listed, m.Slug)
		}
	}
	return n
}

func (n names) applies(name string) bool { return len(guards.Set{n.guard}.For(n.ids[name]...)) > 0 }

// asked are the names Saga is asked for, so that the newest traces are ones the guard applies to. None means
// all: a guard for all names, or more names than a filter takes.
func (n names) asked() []string {
	if len(n.guard.Names) == 0 || len(n.listed) > mostNames {
		return nil
	}
	return n.listed
}

func (s *Service) guardJudge(ctx context.Context, g guards.Guard, of names, asked *asking) func(span) verdict {
	// The whole text is there, so a window over it would only find less.
	g.Chunked = false
	set := guards.Set{g.Until(ctx)}
	return func(c span) verdict {
		if !of.applies(c.Name) || g.Stage == guards.Output && c.Door == string(driver.DoorEmbeddings) {
			return verdict{notApplied: true}
		}
		// It costs money and sends the text of others to a provider: counted, and run only under a ceiling.
		if g.Model != nil && (asked == nil || asked.model == nil) {
			return verdict{skip: modelGuard}
		}
		text, side := c.Input, guards.Input
		if g.Stage == guards.Output {
			text, side = c.Output, guards.Output
			if c.Status != "ok" {
				return verdict{skip: noAnswer}
			}
		}
		if why := missing(c, text, side); why != "" {
			return verdict{skip: why}
		}
		v := verdict{skip: notReadable}
		if g.Model != nil {
			v = s.modelVerdict(ctx, g, asked, of.ids[c.Name], c, text)
		} else if g.Stage == guards.Output {
			v = answerVerdict(set, text, c.Stream)
		} else if d, ok := s.Drivers.ForDoor(driver.Door(c.Door)); ok {
			v = questionVerdict(ctx, set, d, driver.Door(c.Door), []byte(text))
		}
		v.masked = v.skip == "" && guards.HasPlaceholder(text)
		return v
	}
}

// missing says why a side of a call cannot be looked at, or nothing.
func missing(c span, text, side string) string {
	switch {
	case slices.Contains(c.Cut, side):
		return isCut
	case text == "" || c.LeftOut:
		return notKept
	case c.Door == string(driver.DoorNative):
		// Which path of which provider it was is not kept, and with it the way to read the text.
		return notReadable
	case len(text) > maxText:
		return tooLarge
	}
	return ""
}

// questionVerdict runs what step 7 of the gateway runs.
func questionVerdict(ctx context.Context, set guards.Set, d driver.Driver, door driver.Door, body []byte) verdict {
	parts, err := d.TextParts(door, body)
	if err != nil {
		return verdict{skip: notReadable}
	}
	changed, fired, refused := set.Texts(parts)
	if refused != nil {
		return verdict{effect: refuses, detector: refused.Detector, reason: refused.Reason}
	}
	// Only whether it can be done counts here. Each part copies the body, so they are done a few at a time.
	for some := range slices.Chunk(changed, 200) {
		if ctx.Err() != nil {
			return verdict{}
		}
		if _, err := d.ReplaceText(door, body, some); err != nil {
			return verdict{effect: refuses, reason: guards.NotReadable}
		}
	}
	return firedVerdict(fired)
}

// answerVerdict runs what step 13 runs, on the whole answer.
func answerVerdict(set guards.Set, text string, stream bool) verdict {
	a := guards.NewAnswer(set)
	a.Everything = true // of every door but a provider's own
	var err error
	// An error of the provider before the first event is a plain body, also for a stream.
	if stream && !strings.HasPrefix(strings.TrimSpace(text), "{") {
		if _, err = a.Push([]byte(text)); err == nil {
			_, err = a.End()
		}
	} else {
		_, err = a.Plain([]byte(text))
	}
	fired := a.Fired()
	if slices.ContainsFunc(fired, func(f guards.Fired) bool { return f.Reason == guards.NotReadable || f.Reason == guards.TooManyTexts }) {
		return verdict{skip: notReadable}
	}
	var refusal *guards.Refusal
	switch {
	case errors.As(err, &refusal):
		return verdict{effect: refuses, detector: refusal.Fired.Detector, reason: refusal.Fired.Reason}
	case err != nil:
		return verdict{skip: notReadable}
	}
	return firedVerdict(fired)
}

func firedVerdict(fired []guards.Fired) verdict {
	if len(fired) == 0 {
		return verdict{}
	}
	return verdict{effect: map[string]string{guards.Mask: masks, guards.Flag: flags, guards.Refuse: refuses}[fired[0].Action],
		detector: fired[0].Detector, reason: fired[0].Reason}
}
