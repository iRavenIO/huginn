// Package meter is the service `meter`: it writes the record of settled calls, releases the holds of dead
// gateways, rebuilds and compares the ceilings' cells, and answers about usage, ceilings and limits.
package meter

import (
	"context"
	"errors"
	"iter"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iRavenIO/huginn/internal/alerts"
	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/ledger"
	"github.com/iRavenIO/huginn/internal/meterkeys"
	"github.com/iRavenIO/odin/pkg/ch"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
)

const (
	reapEvery    = 15 * time.Second
	compareEvery = time.Hour
	rebuildEvery = time.Second
	rebuildAlert = "huginn.meter.rebuilding"
	corrected    = "odin.huginn.meter.corrected"
)

var errNotYet = errors.New("meter: the usage that waits is not written yet")

// Records is the part of the queue that the meter reads from.
type Records interface {
	ConsumeBatch(ctx context.Context, stream, consumer string, subjects []string, o queue.BatchOptions,
		h func(ctx context.Context, batch []*queue.Delivery) error) error
	Waiting(ctx context.Context, stream, consumer, subject string) (queue.Waiting, error)
	Unread(ctx context.Context, stream, consumer, subject string) iter.Seq2[queue.Message, error]
}

// Service holds what the meter needs. Names of the queue left empty take the installation's.
type Service struct {
	Meter   *meterkeys.Meter
	Catalog *catalog.Service // the catalogue's rows and their writes
	// Trace gives the trace store, or an error while it is not set or its tables are not there.
	Trace func(context.Context) (*ch.Conn, error)
	// Records are the records of usage that wait in the queue.
	Records Records
	Queue   queue.Publisher
	Clock   clock.Clock
	Tenant  string
	// Frames are those of the runs. Nil, in a test only, is none.
	Frames *Frames
	// Ledger is told of the frames of runs, and of what a run has used.
	Ledger ledger.Ledger
	// Database is where Huginn's tables are in the trace store. Without it nothing is read or written there.
	Database string
	// Zone is the zone of huginn.meter.timezone.
	Zone func() (*time.Location, error)

	// Answers is what the answer cache keeps of users. Without it there is nothing to forget.
	Answers interface {
		DeleteUser(ctx context.Context, user string) error
	}

	// Seams for tests.
	StreamName, Subject, Consumer string
	// Grace waits for a call that was settled in the cache to publish its record.
	Grace     func(context.Context) error
	MaxBehind time.Duration

	Dropped atomic.Int64
	// alerted is set while the alert of a rebuild is up.
	alerted atomic.Bool

	// The ceiling alerts that are cleared here.
	telling       sync.Once
	ceilingAlerts *alerts.Teller
}

func (s *Service) streamName() string   { return or(s.StreamName, "EVENTS") }
func (s *Service) subject() string      { return or(s.Subject, "odin.huginn.call.settled") }
func (s *Service) consumerName() string { return or(s.Consumer, "huginn-meter-usage") }

func or(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func (s *Service) grace(ctx context.Context) error {
	if s.Grace != nil {
		return s.Grace(ctx)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(2 * time.Second):
		return nil
	}
}

func traceDown(err error) error {
	return errors.Join(errs.New("store_unavailable", map[string]any{"store": "trace"}), err)
}

// Run does the meter's background work until ctx ends.
func (s *Service) Run(ctx context.Context, q *queue.Conn) {
	done := make(chan struct{}, 6)
	go func() { s.Record(ctx); done <- struct{}{} }()
	go func() {
		every(ctx, reapEvery, "meter.reap", s.Reap)
		done <- struct{}{}
	}()
	go func() {
		every(ctx, reapEvery, "meter.ceiling_alerts", s.ClearCeilings)
		done <- struct{}{}
	}()
	// Every copy hears that the catalogue changed. A message that is missed is made up by the look that is
	// taken every half minute.
	var changed atomic.Bool
	go func() {
		for ctx.Err() == nil {
			_ = q.Follow(ctx, catalog.Changed, func(queue.Message) { changed.Store(true) })
			select {
			case <-ctx.Done():
			case <-time.After(5 * time.Second):
			}
		}
		done <- struct{}{}
	}()
	go func() {
		var looked time.Time
		every(ctx, rebuildEvery, "meter.rebuild", func(ctx context.Context) error {
			if err := s.Rebuild(ctx); err != nil {
				return err
			}
			if changed.Swap(false) || time.Since(looked) >= checkCeilings {
				looked = time.Now()
				if err := s.CompareChanged(ctx); err != nil {
					changed.Store(true)
					return err
				}
			}
			return s.compareHourly(ctx)
		})
		done <- struct{}{}
	}()
	go func() {
		for ctx.Err() == nil {
			_ = q.Consume(ctx, "EVENTS", "huginn-meter-cleanup", []string{
				"odin.heimdall.user.deleted", "odin.heimdall.key.revoked", "odin.heimdall.group.deleted"}, s.Deleted)
			select {
			case <-ctx.Done():
			case <-time.After(5 * time.Second):
			}
		}
		done <- struct{}{}
	}()
	for range 6 {
		<-done
	}
}

func every(ctx context.Context, d time.Duration, name logx.Word, f func(context.Context) error) {
	t := time.NewTicker(d)
	defer t.Stop()
	failing := false
	for {
		err := f(ctx)
		if err != nil && !failing && ctx.Err() == nil {
			logx.Event(ctx, name+".failed")
		}
		failing = err != nil
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Reap releases the holds past their expiry and those of gateway copies that are silent. One copy of the meter
// does it at a time. Order of events: a renewal between the listing and the release is seen by the script,
// which checks the expiry, or the heartbeat, in the same step as it releases. A released hold whose call
// settles later is still counted.
func (s *Service) Reap(ctx context.Context) error {
	release, ok, err := s.Meter.Lock(ctx, "reaper", ids.New("cpy"), time.Minute)
	if err != nil || !ok {
		return err
	}
	defer release()
	expired, err := s.Meter.Expired(ctx)
	if err != nil {
		return err
	}
	for _, id := range expired {
		if _, err := s.Meter.ReleaseExpired(ctx, id); err != nil {
			logx.Event(ctx, "meter.hold_not_released", logx.ID(id))
		}
	}
	lost, err := s.Meter.Lost(ctx)
	if err != nil {
		return err
	}
	for _, gwi := range lost {
		if _, err := s.Meter.ReleaseOfLost(ctx, gwi); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) alert(ctx context.Context, subject, key string, data map[string]any) {
	_ = s.Queue.Publish(ctx, "odin.huginn.alert."+subject, queue.Actor{},
		map[string]any{"key": key, "severity": "warning", "data": data})
}

func windowsAt(cat []string, now time.Time, zone *time.Location) (map[string]domain.Window, error) {
	out := map[string]domain.Window{}
	for _, name := range cat {
		w, err := domain.WindowAt(name, now, zone)
		if err != nil {
			return nil, err
		}
		out[name] = w
	}
	return out, nil
}
