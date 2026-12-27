package catalog

import (
	"context"
	"errors"
	"time"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/store"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/logx"
)

// tag keeps the two entries in one slot, whatever the cache's client puts before them.
const tag = "huginn:catalogue"

var (
	// Key is the cache entry of the published catalogue.
	Key = cache.Slot(tag)
	// VersionKey remembers which document Key holds.
	VersionKey = cache.Slot(tag, "version")
)

const every = time.Minute

// An older document never replaces a newer one: by the version, then by the time it was built.
var keep = cache.NewScript(`
local was = redis.call('GET', KEYS[2])
if was and redis.call('EXISTS', KEYS[1]) == 1 then
  local v, at = string.match(was, '^(%d+) (%d+)$')
  if tonumber(ARGV[1]) < tonumber(v) or (tonumber(ARGV[1]) == tonumber(v) and tonumber(ARGV[2]) < tonumber(at)) then
    return 0
  end
end
redis.call('SET', KEYS[1], ARGV[3])
redis.call('SET', KEYS[2], ARGV[1] .. ' ' .. ARGV[2])
return 1`)

// ErrInvalid says that the rows do not make a valid catalogue, so the present document stays.
var ErrInvalid = errors.New("catalog: the catalogue is not valid")

// Publisher builds the document and writes it to the cache.
type Publisher struct {
	Store      store.Store
	Cache      cache.Client
	Drivers    *driver.Registry
	ModelSlugs func() bool
	Clock      clock.Clock
}

// Publish builds the document from the rows and writes it, if it is valid and not older than the present one.
func (p *Publisher) Publish(ctx context.Context) error {
	_, err := p.publish(ctx)
	return err
}

// publish also returns when the next price starts to hold, or zero.
func (p *Publisher) publish(ctx context.Context) (next time.Time, err error) {
	rows, err := p.Store.Load(ctx)
	if err != nil {
		return next, err
	}
	now := p.Clock.Now()
	for _, price := range rows.Prices {
		at := time.UnixMilli(price.ValidFrom)
		if at.After(now) && (next.IsZero() || at.Before(next)) {
			next = at
		}
	}
	doc := domain.Build(rows, now)
	if broken := doc.Validate(Known(p.Drivers, p.ModelSlugs != nil && p.ModelSlugs())); len(broken) > 0 {
		logx.Event(ctx, "catalogue.invalid", logx.Count(len(broken)))
		return next, ErrInvalid
	}
	b, err := doc.Encode()
	if err != nil {
		return next, err
	}
	if len(b) > domain.LargeDocument {
		logx.Event(ctx, "huginn.catalogue.large", logx.Count(len(b)))
	}
	_, err = p.Cache.Run(ctx, keep, []string{Key, VersionKey}, doc.Version, now.UnixMilli(), string(b))
	return next, err
}

// Run publishes now, every 60 seconds and whenever a price starts to hold, until ctx ends.
func (p *Publisher) Run(ctx context.Context) {
	for ctx.Err() == nil {
		next, err := p.publish(ctx)
		if err != nil && ctx.Err() == nil {
			logx.Event(ctx, "catalogue.not_published", logx.ErrorKind("publish"))
		}
		wait := every
		if !next.IsZero() {
			wait = min(wait, max(next.Sub(p.Clock.Now()), time.Millisecond))
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
}
