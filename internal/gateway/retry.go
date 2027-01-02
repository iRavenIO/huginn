package gateway

// Whether the same call may be sent again, which every refusal says. Nothing else decides it.

import (
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/iRavenIO/odin/pkg/errs"

	"github.com/iRavenIO/huginn/internal/meterkeys"
)

const (
	retryNo    = "no"    // the same call will be refused again
	retryYes   = "yes"   // it may be sent again at once
	retryAfter = "after" // it may be sent again after the seconds of Retry-After

	headerRetry  = "Odin-Retry"
	headerTried  = "Odin-Tried"
	headerOthers = "Odin-Tried-Others"

	// soon is how near the end of a ceiling's window has to be, to be worth waiting for.
	soon = 24 * time.Hour
)

// retries is what a code says. Where one code has several reasons, the call knows better (call.again).
var retries = map[string]string{
	"invalid_request":      retryNo,
	"body_too_large":       retryNo,
	"name_not_found":       retryNo,
	"not_found":            retryNo,
	"missing_credentials":  retryNo,
	"invalid_token":        retryNo,
	"invalid_key":          retryNo,
	"forbidden":            retryNo,
	"override_not_allowed": retryNo,
	"rule_refused":         retryNo,
	"guard_refused":        retryNo,
	"frame_fixed":          retryNo,
	"version_conflict":     retryNo,
	"price_missing":        retryNo,
	"ceiling_reached":      retryNo,

	"rate_limited":      retryAfter,
	"model_unavailable": retryAfter,
	"upstream_error":    retryAfter,
	"upstream_timeout":  retryAfter,
	"meter_unavailable": retryAfter,
	"cache_unavailable": retryAfter,
	"store_unavailable": retryAfter,
	"queue_unavailable": retryAfter,
	"internal_error":    retryAfter,
}

// again is what a call knows of its own refusal beyond the code. The zero value leaves it to the table.
type again struct {
	retry string
	after int // seconds
}

// advise says whether the call may be sent again after e, and after how many seconds.
func (c *call) advise(e *errs.Error) (retry string, after int) {
	after = c.again.after
	if s, ok := e.Details["retry_after"].(int); ok {
		after = s
	}
	retry = retries[e.Code]
	switch {
	case c.again.retry != "":
		retry = c.again.retry
	case e.Code == "ceiling_reached" && c.full != nil && c.full.Kind != meterkeys.KindRun:
		if left := c.full.ResetsAt.Sub(c.g.Clock.Now()); left < soon && !c.full.ResetsAt.IsZero() {
			retry, after = retryAfter, seconds(left)
		}
	}
	return retry, max(after, 1)
}

// tellRetry writes what advise said into the headers, which every door has.
func (c *call) tellRetry(retry string, after int) {
	c.retry = retry
	sayRetry(c.w.Header(), retry, after)
	c.tellTried()
}

func sayRetry(h http.Header, retry string, after int) {
	h.Set(headerRetry, retry)
	h.Del("Retry-After")
	if retry == retryAfter {
		h.Set("Retry-After", strconv.Itoa(after))
	}
}

// tellTried says how much was done at providers. An answer that is no refusal says it too, so that a fallback is seen.
func (c *call) tellTried() {
	c.w.Header().Set(headerTried, strconv.Itoa(len(c.tries)))
	if c.triedOthers() {
		c.w.Header().Set(headerOthers, "1")
	}
}

func (c *call) triedOthers() bool {
	return slices.ContainsFunc(c.tr.tries, func(t traceTry) bool { return t.Route != c.tr.tries[0].Route })
}

// inStream is e for the last event of a stream, whose headers are gone.
func (c *call) inStream(e *errs.Error) *errs.Error {
	retry, after := c.advise(e)
	c.retry = retry
	out := *e
	out.Details = maps.Clone(e.Details)
	if out.Details == nil {
		out.Details = map[string]any{}
	}
	out.Details["retry"], out.Details["tried"] = retry, len(c.tries)
	if retry == retryAfter {
		out.Details["retry_after"] = after
	}
	if c.triedOthers() {
		out.Details["tried_others"] = true
	}
	return &out
}

// ofProvider is the advice for a refusal of a provider that the caller gets as it is. The provider's own wait holds
// then. A date in Retry-After is not read.
func ofProvider(status int, wait string) again {
	if status >= 400 && status < 500 && status != http.StatusRequestTimeout && status != http.StatusTooManyRequests {
		return again{retry: retryNo}
	}
	after, err := strconv.Atoi(strings.TrimSpace(wait))
	if err != nil || after < 1 {
		after = 1
	}
	return again{retry: retryAfter, after: after}
}

// nextRoute is the wait until one of the call's routes may be asked again, which is 0 while one is not open.
func (c *call) nextRoute() int {
	if c.g.Health == nil || len(c.list) == 0 {
		return 0
	}
	now, least := c.g.Clock.Now(), time.Duration(-1)
	for _, x := range c.list {
		if w := c.g.Health.State(x.Route.ID).Wait(now); least < 0 || w < least {
			least = w
		}
	}
	if least == 0 {
		return 0
	}
	return seconds(least)
}

// advised gives a refusal that the gateway did not make itself, such as that of the sign-in, the same header.
type advised struct {
	http.ResponseWriter
	begun bool
}

func (w *advised) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *advised) WriteHeader(status int) {
	h := w.Header()
	if !w.begun && status >= 400 && h.Get(headerRetry) == "" {
		if status == http.StatusTooManyRequests || status >= 500 {
			after, err := strconv.Atoi(h.Get("Retry-After"))
			if err != nil || after < 1 {
				after = 1
			}
			sayRetry(h, retryAfter, after)
		} else {
			sayRetry(h, retryNo, 0)
		}
		h.Set(headerTried, "0")
	}
	w.begun = w.begun || status >= 200
	w.ResponseWriter.WriteHeader(status)
}

func (w *advised) Write(b []byte) (int, error) {
	w.begun = true
	return w.ResponseWriter.Write(b)
}
