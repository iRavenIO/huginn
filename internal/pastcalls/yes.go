package pastcalls

import (
	"context"
	"regexp"
	"time"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
)

const (
	// runningFor is longer than a try can last, so a mark of a copy that died goes by itself.
	runningFor = time.Minute
	// spentFor is how long a used mark is remembered.
	spentFor = 24 * time.Hour
)

var mark = regexp.MustCompile(`^[A-Za-z0-9_-]{16,64}$`)

// yes takes one yes of a member to a ceiling: at most one try with a ceiling runs at a time for a member, across
// the copies, and a mark is good once. It holds no answer. done ends the try.
func (s *Service) yes(ctx context.Context, user, once string) (done func(), err error) {
	if !mark.MatchString(once) {
		return nil, httpx.Invalid("confirmation")
	}
	running := cache.Key("huginn", "try_past", "running", user)
	mine, err := s.Cache.SetNX(ctx, running, once, runningFor)
	if err != nil {
		return nil, errs.New("cache_unavailable")
	}
	if !mine {
		return nil, errs.New("idempotency_conflict", map[string]any{"reason": "in_progress"})
	}
	done = func() {
		end, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_ = s.Cache.Del(end, running) // else it goes by itself
	}
	fresh, err := s.Cache.SetNX(ctx, cache.Key("huginn", "try_past", "yes", user, once), "1", spentFor)
	switch {
	case err != nil:
		done()
		return nil, errs.New("cache_unavailable")
	case !fresh:
		done()
		return nil, errs.New("idempotency_conflict", map[string]any{"reason": "used"})
	}
	return done, nil
}
