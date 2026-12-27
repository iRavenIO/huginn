// Package pastcalls tries a guard or a rule that is not saved on calls that already happened. It reads them from Saga for a signed-in member with that member's own token,
// changes nothing and answers counts and ids, never a text. It asks no model, but the one of a model guard under a
// ceiling of cost that the member names.
package pastcalls

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"

	"github.com/iRavenIO/huginn/internal/asmember"
	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/guards"
	"github.com/iRavenIO/huginn/internal/places"
)

// Read is the event that records a look at past calls. It is published before any content is read.
const Read = "odin.huginn.past_calls.read"

const (
	maxBody = 1 << 20

	usual       = 48 * time.Hour
	longest     = 31 * 24 * time.Hour
	mostTraces  = 100
	mostListed  = 500 // calls that the answer names
	mostUsers   = 100 // users that the answer names
	within      = 20 * time.Second
	workers     = 4
	triesMinute = 4 // of a member
	// mostRequests is what one try may ask of Saga, which allows a member 600 a minute.
	mostRequests = 140
	page         = 100
	// maxText is the longest question or answer that is looked at. Saga keeps at most 384 KiB of a side.
	maxText = 512 << 10
)

// Service holds what the routes need.
type Service struct {
	Catalog *catalog.Service
	Drivers *driver.Registry
	Queue   queue.Publisher
	Clock   clock.Clock
	// ModelSlugs is the setting huginn.names.model_slugs.
	ModelSlugs func() bool
	// BaseURL is the address of the installation, the only one that is asked.
	BaseURL string
	// Cache holds the marks of the yes to a ceiling.
	Cache cache.Client
	// Models gives the model of a model guard as a try asks it for a member. Without it no model guard is run.
	Models func(context.Context, credential.Caller, guards.Guard) (guards.Asked, error)
	// SagaOn tells whether Saga is part of the installation. Without it there are no past calls, and the routes
	// answer as if they were not there. Nil is an installation that always has it.
	SagaOn func(context.Context) (bool, error)

	// places are the tries of both routes at work, each of which may hold four traces in memory.
	places places.Places
	// Set by tests: the end of the time, and how many traces are read at once.
	bound   func(context.Context) (context.Context, context.CancelFunc)
	workers int
	// looking is how many workers run now.
	looking atomic.Int32
}

// Register adds the routes, each with its permission. They share one count of tries. Neither is Idempotent:
// that would keep the answer.
func (s *Service) Register(rt *authz.Router) {
	const base = "/huginn/v1/admin/"
	rt.Handle("POST "+base+"guards/try-past", s.tryGuard, authz.Rule{Permission: "huginn.guards.write"},
		httpx.Rate("huginn_try_past", triesMinute))
	rt.Handle("POST "+base+"rules/try-past", s.tryRule, authz.Rule{Permission: "huginn.names.write"},
		httpx.Rate("huginn_try_past", triesMinute))
}

// guardAsk and ruleAsk are the bodies of the two routes.
type guardAsk struct {
	Guard json.RawMessage `json:"guard"`
	ID    string          `json:"id"`
	From  *time.Time      `json:"from"`
	To    *time.Time      `json:"to"`
	Limit *int            `json:"limit"`
	// Ceiling is the member's yes to asking the model of a model guard: the most the try may cost, in credits.
	Ceiling *int64 `json:"ceiling_credits"`
	// Confirmation is the one-time mark of that yes: required with a ceiling, and refused the second time.
	Confirmation string `json:"confirmation"`
}

type ruleAsk struct {
	Rule     json.RawMessage `json:"rule"`
	Position *int64          `json:"position"`
	ID       string          `json:"id"`
	From     *time.Time      `json:"from"`
	To       *time.Time      `json:"to"`
	Limit    *int            `json:"limit"`
}

// window is which calls are asked for.
type window struct {
	From, To *time.Time
	Limit    *int
}

func (b window) read(now time.Time) (f filter, limit int, err error) {
	f.to, limit = now.UTC().Truncate(time.Millisecond), mostTraces
	if b.To != nil {
		f.to = b.To.UTC()
	}
	f.from = f.to.Add(-usual)
	if b.From != nil {
		f.from = b.From.UTC()
	}
	if b.Limit != nil {
		limit = *b.Limit
	}
	switch {
	case !f.from.Before(f.to) || f.to.Sub(f.from) > longest || f.from.Year() < 2000 || f.to.Year() >= 2200:
		return f, 0, httpx.Invalid("from")
	case limit < 1 || limit > mostTraces:
		return f, 0, httpx.Invalid("limit")
	}
	return f, limit, nil
}

// Call is one past call that the draft would have treated in another way.
type Call struct {
	Trace    string    `json:"trace"`
	Call     string    `json:"call"`
	At       time.Time `json:"at"`
	Effect   string    `json:"effect"`
	Detector string    `json:"detector,omitempty"`
	Reason   string    `json:"reason,omitempty"`
}

// Answer holds counts and ids, no text and nothing of the draft.
type Answer struct {
	From    time.Time `json:"from"`
	To      time.Time `json:"to"`
	InRange int64     `json:"in_range"` // traces, whatever they hold
	// NotReached are those of InRange that the try did not come to: it ended before them.
	NotReached int64   `json:"not_reached"`
	Looked     int64   `json:"looked"` // traces with a call that Huginn sent
	Tried      int64   `json:"tried"`  // calls, as every number below
	Stopped    *string `json:"stopped"`
	Would      struct {
		Refuse int64 `json:"refuse"`
		Mask   int64 `json:"mask"`
		Flag   int64 `json:"flag"`
		Change int64 `json:"change"`
	} `json:"would"`
	AlreadyMasked int64            `json:"already_masked"`
	NotApplied    int64            `json:"not_applied"`
	NotTried      map[string]int64 `json:"not_tried"`
	// NotRead counts traces. How many calls of Huginn they hold is not known, so they are in no other number.
	NotRead map[string]int64 `json:"traces_not_read"`
	Calls   []Call           `json:"calls"`
	Touched Touched          `json:"touched"`
	Cost    *Cost            `json:"cost,omitempty"` // of a model guard
}

// Touched is whose the calls are that the draft would treat in another way. Saga gave this member each id, with
// the trace.
type Touched struct {
	Users       int      `json:"users"`
	IDs         []string `json:"ids"` // at most mostUsers of them, the newest first
	WithoutUser int64    `json:"without_user"`

	seen map[string]bool
}

func (t *Touched) add(user string) {
	switch {
	case user == "":
		t.WithoutUser++
		return
	case t.seen[user]:
		return
	case t.seen == nil:
		t.seen = map[string]bool{}
	}
	t.seen[user] = true
	t.Users++
	if len(t.IDs) < mostUsers {
		t.IDs = append(t.IDs, user)
	}
}

// The reasons why a call is not tried.
const (
	notKept     = "not_kept"
	isWithheld  = "withheld"
	isCut       = "cut"
	notReadable = "not_readable"
	noAnswer    = "no_answer"
	userFacts   = "user_facts"
	tooLarge    = "too_large"
	modelGuard  = "model_guard"
	failed      = "program_error"
)

// The effects a draft can have on a call.
const (
	refuses = "refuse"
	masks   = "mask"
	flags   = "flag"
	changes = "change"
)

// verdict is what a draft would do with one call. With skip it was not tried, and why.
type verdict struct {
	effect, detector, reason, skip string
	notApplied, masked             bool
}

// member is the token of the signed-in member who asks. A key and another application have none here, whatever
// they were given.
func member(r *http.Request) (credential.Caller, string, error) {
	c := credential.From(r.Context())
	token := asmember.Token(r)
	if c.Kind != credential.User || c.App || c.User == "" || token == "" {
		return c, "", errs.New("forbidden")
	}
	return c, token, nil
}

// look is one try: which calls, and what is asked of each.
type look struct {
	what, id string
	filter   filter
	limit    int
	// judge makes what says of a call what the draft would do with it. It stops when ctx is done, and what it
	// says then does not count.
	judge func(ctx context.Context) func(span) verdict
	// asked is the model guard of the try, nil for another draft.
	asked *asking
}

func (s *Service) answer(w http.ResponseWriter, r *http.Request, l look) error {
	caller, token, err := member(r)
	if err != nil {
		return err
	}
	if s.SagaOn != nil {
		// When it is not known, Saga is asked, and says for itself that it is away.
		if on, err := s.SagaOn(r.Context()); err == nil && !on {
			return errs.New("not_found")
		}
	}
	if !s.places.Take(caller.User) {
		return errs.New("rate_limited", map[string]any{"retry_after": 1})
	}
	defer s.places.Give(caller.User)
	saga, err := newReader(s.BaseURL, token)
	if err != nil {
		return away()
	}
	defer saga.close()
	bound := s.bound
	if bound == nil {
		bound = func(ctx context.Context) (context.Context, context.CancelFunc) {
			return context.WithTimeoutCause(ctx, within, errTime)
		}
	}
	ctx, cancel := bound(r.Context())
	defer cancel()
	out, err := s.run(ctx, saga, caller, l)
	switch {
	case r.Context().Err() != nil:
		return r.Context().Err()
	case errors.Is(err, errTime):
		// Not even the list came in time.
		return away()
	case errors.Is(err, errRate):
		return errs.New("rate_limited", map[string]any{"retry_after": 60})
	case errors.Is(err, errRange):
		return errs.New("invalid_request", map[string]any{"field": "from", "reason": "longer_than_kept"})
	case errs.Is(err, "forbidden") && l.asked.sent():
		return errs.New("forbidden", map[string]any{"cost": l.asked.cost()})
	case err != nil:
		return err
	}
	w.Header().Set("Cache-Control", "private, no-store")
	out.Cost = l.asked.cost()
	for _, why := range []string{overCeiling, noRequests, outOfTime} {
		if out.NotTried[why] > 0 && out.Stopped == nil {
			out.stop(why)
		}
	}
	return httpx.JSON(w, http.StatusOK, out)
}

func (s *Service) run(ctx context.Context, saga *reader, caller credential.Caller, l look) (*Answer, error) {
	out := &Answer{From: l.filter.from, To: l.filter.to, NotTried: map[string]int64{}, NotRead: map[string]int64{}, Calls: []Call{},
		Touched: Touched{IDs: []string{}}}
	list, next, err := saga.list(ctx, l.filter, page, "")
	if err != nil {
		return nil, err
	}
	if out.InRange, err = saga.count(ctx, l.filter); err != nil {
		return nil, err
	}
	judge := l.judge(ctx)
	// may is that Saga gave this member content, which is the only way to know that they may read it.
	may := false
	// reached are the traces that the list gave and that hold no call, or were read or found to be unreadable.
	reached := int64(0)
	for ended := false; !ended; {
		// The list does not say whose the calls of a trace are, so there are further rounds in the place of the
		// traces that turned out to hold none of Huginn's.
		var asked []listed
		for len(asked) < l.limit-int(out.Looked) {
			if len(list) == 0 {
				if next == "" {
					break
				}
				if list, next, err = saga.list(ctx, l.filter, page, next); err != nil {
					break
				}
				continue
			}
			if list[0].Calls > 0 {
				asked = append(asked, list[0])
			} else {
				reached++
			}
			list = list[1:]
		}
		if err == nil && len(asked) == 0 {
			break
		}
		var found []result
		if err == nil {
			if err = s.record(ctx, caller, l, l.filter, asked); err == nil {
				found, err = s.read(ctx, saga, asked, judge)
			}
		}
		for i, t := range found {
			may = may || t.told
			if t.done {
				reached++
			}
			out.add(asked[i], t)
		}
		switch {
		// A member who may not read is told nothing of what was found, also after requests were paid for.
		case errs.Is(err, "forbidden"):
			return nil, err
		case err != nil && !may && !l.asked.sent():
			return nil, err
		case errors.Is(err, errTime):
			out.stop("time")
		case errors.Is(err, errRate):
			out.stop("rate")
		case err != nil && l.asked.sent():
			// Requests were paid for: the answer says what was done and what it cost.
			logx.Event(ctx, "past_calls.stopped", logx.ErrorKind("store"))
			out.stop("failed")
		case err != nil:
			return nil, err
		}
		ended = err != nil
	}
	if !may {
		if err := s.mayRead(ctx, saga, caller, l); err != nil {
			return nil, err
		}
	}
	// A list that came to its end left nothing, also when a trace was written or ended since they were counted.
	if len(list) > 0 || next != "" || out.Stopped != nil {
		out.NotReached = max(out.InRange-reached, 0)
	}
	return out, nil
}

// record publishes the look, before any content is read.
func (s *Service) record(ctx context.Context, caller credential.Caller, l look, f filter, asked []listed) error {
	ids := make([]string, len(asked))
	for i, t := range asked {
		ids[i] = t.Trace
	}
	data := map[string]any{"what": l.what, "id": l.id, "from": f.from, "to": f.to, "traces": ids}
	// Text of others goes to a provider: the record says to which name, and under what ceiling.
	if a := l.asked; a != nil && a.model != nil {
		ceiling, _, _ := a.under.Totals()
		data["ceiling_credits"], data["model_name"] = ceiling, a.name
	}
	err := s.Queue.Publish(ctx, Read, queue.Actor{Kind: caller.Kind, ID: caller.User}, data)
	if err != nil {
		return stoppedOr(ctx, errs.New("queue_unavailable"))
	}
	return nil
}

// mayRead settles whether the member may read content when no trace of the try told it. Saga says it only with
// a trace, so another one is asked for: of the range under any name, then of the last days, as many as Saga
// keeps. Without any the answer is no.
func (s *Service) mayRead(ctx context.Context, saga *reader, caller credential.Caller, l look) error {
	now := s.Clock.Now().UTC().Truncate(time.Millisecond)
	for _, f := range []filter{{from: l.filter.from, to: l.filter.to}, {from: now.Add(-longest), to: now}} {
		list, _, err := saga.list(ctx, f, 3, "")
		// Saga does not say how many days it keeps. It keeps one at least.
		for span := f.to.Sub(f.from) / 2; errors.Is(err, errRange) && span > 12*time.Hour; span /= 2 {
			f.from = f.to.Add(-span)
			list, _, err = saga.list(ctx, f, 3, "")
		}
		if err != nil {
			return err
		}
		if len(list) == 0 {
			continue
		}
		if err := s.record(ctx, caller, l, f, list); err != nil {
			return err
		}
		for _, t := range list {
			_, err := saga.trace(ctx, t.Trace)
			if errors.Is(err, errGone) || errors.Is(err, errTooLarge) {
				continue
			}
			return err
		}
	}
	return errs.New("forbidden")
}

func (a *Answer) stop(why string) { a.Stopped = &why }

// result is what came of one trace. Without done it was not looked at to its end, and counts nowhere.
type result struct {
	done  bool
	skip  string // of the trace as a whole
	calls []judged
	// told is that Saga gave the trace with its content. part is that it left steps out.
	told, part bool
}

type judged struct {
	span string
	user string
	at   time.Time
	n    int64 // how many calls it stands for
	verdict
}

// read looks at the traces, some at once. The first error that is not of one trace alone ends it; what was
// done by then is given with errTime and errRate only. A refusal goes before any other error.
func (s *Service) read(ctx context.Context, saga *reader, asked []listed, judge func(span) verdict) ([]result, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	found := make([]result, len(asked))
	var next atomic.Int64
	var wg sync.WaitGroup
	var mu sync.Mutex
	var first error
	n := s.workers
	if n == 0 {
		n = workers
	}
	for range min(n, len(asked)) {
		wg.Go(func() {
			s.looking.Add(1)
			defer s.looking.Add(-1)
			for ctx.Err() == nil {
				i := int(next.Add(1)) - 1
				if i >= len(asked) {
					return
				}
				res, err := one(ctx, saga, asked[i], judge)
				found[i] = res
				if err != nil {
					mu.Lock()
					if first == nil || errs.Is(err, "forbidden") {
						first = err
					}
					mu.Unlock()
					cancel(err)
					return
				}
			}
		})
	}
	wg.Wait()
	if first == nil && ctx.Err() != nil {
		first = context.Cause(ctx)
	}
	return found, first
}

func one(ctx context.Context, saga *reader, t listed, judge func(span) verdict) (res result, err error) {
	// What is not of one call alone. The server recovers the goroutine of the request, and no other.
	defer func() {
		if v := recover(); v != nil {
			panicked(ctx, v)
			res, err = result{done: true, skip: failed}, nil
		}
	}()
	tree, err := saga.trace(ctx, t.Trace)
	switch {
	case errors.Is(err, errGone):
		return result{done: true, skip: notKept}, nil
	case errors.Is(err, errTooLarge):
		return result{done: true, skip: tooLarge}, nil
	case err != nil:
		return result{}, err
	}
	res = result{done: true, told: true, part: tree.Truncated}
	for _, c := range tree.Spans {
		if c.Kind != "call" || c.Source != "huginn" {
			continue
		}
		j := judged{span: c.Span, user: c.User, at: c.At, n: 1}
		if c.Withheld {
			j.n, j.verdict = max(c.StandsFor, 1), verdict{skip: isWithheld}
		} else {
			j.verdict = guarded(ctx, c, judge)
		}
		// A look that was stopped says nothing. That the member may read is known all the same.
		if ctx.Err() != nil {
			return result{told: true}, context.Cause(ctx)
		}
		res.calls = append(res.calls, j)
	}
	return res, nil
}

// guarded judges one call. One that the program cannot bear is counted, and the others are tried.
func guarded(ctx context.Context, c span, judge func(span) verdict) (v verdict) {
	defer func() {
		if p := recover(); p != nil {
			panicked(ctx, p)
			v = verdict{skip: failed}
		}
	}()
	return judge(c)
}

// panicked logs what kind of panic it was and where. Its value can hold content and goes nowhere.
func panicked(ctx context.Context, value any) {
	where := "unknown"
	var at [16]uintptr
	frames := runtime.CallersFrames(at[:runtime.Callers(3, at[:])])
	for {
		f, more := frames.Next()
		if f.Function != "" && !strings.HasPrefix(f.Function, "runtime.") {
			where = f.Function + ":" + strconv.Itoa(f.Line)
			break
		}
		if !more {
			break
		}
	}
	logx.Event(ctx, "past_calls.panicked", logx.ErrorKind(logx.Word(fmt.Sprintf("panic %T at %s", value, where))))
}

func (a *Answer) add(t listed, r result) {
	if !r.done {
		return
	}
	if r.skip != "" {
		a.NotRead[r.skip]++
		return
	}
	if r.part {
		a.NotRead[tooLarge]++
	}
	if len(r.calls) == 0 {
		return
	}
	a.Looked++
	for _, c := range r.calls {
		switch {
		case c.notApplied:
			a.NotApplied += c.n
			continue
		case c.skip != "":
			a.NotTried[c.skip] += c.n
			continue
		}
		a.Tried++
		if c.masked {
			a.AlreadyMasked++
		}
		switch c.effect {
		case refuses:
			a.Would.Refuse++
		case masks:
			a.Would.Mask++
		case flags:
			a.Would.Flag++
		case changes:
			a.Would.Change++
		default:
			continue
		}
		a.Touched.add(c.user)
		if len(a.Calls) < mostListed {
			a.Calls = append(a.Calls, Call{Trace: t.Trace, Call: c.span, At: c.at, Effect: c.effect, Detector: c.detector, Reason: c.reason})
		}
	}
}
