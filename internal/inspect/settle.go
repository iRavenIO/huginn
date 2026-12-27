package inspect

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"

	"github.com/iRavenIO/huginn/internal/alerts"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/gateway"
	"github.com/iRavenIO/huginn/internal/meterkeys"
)

// every is how often what could not be sent is tried again.
const every = 5 * time.Second

// pending is a settlement and its record, or what is left of them.
type pending struct {
	hold  *meterkeys.Hold
	cost  int64
	row   map[string]any
	actor queue.Actor
}

// record is the row of usage of a test: the member who asked is its user.
func (s *Service) record(ctx context.Context, t trial, hold *meterkeys.Hold, out result, u driver.Usage, cost int64,
	at time.Time) *pending {
	c := credential.From(ctx)
	caller, actor := "key", queue.Actor{Kind: "key", ID: c.Key}
	switch {
	case c.Kind == credential.User:
		caller, actor = "user", queue.Actor{Kind: "user", ID: c.User}
	case strings.HasPrefix(c.User, "usr_"):
		caller = "user_key"
	}
	groups := c.Groups
	if groups == nil {
		groups = []string{}
	}
	status, code, estimated := "ok", "", 0
	if !out.OK {
		status, code = "error", out.Code
	}
	if u.Estimated {
		estimated = 1
	}
	row := map[string]any{
		"call": ids.New(domain.PrefixCall), "at": at.UTC().Format("2006-01-02 15:04:05.000"), "tenant": s.Tenant,
		"user": c.User, "groups": groups, "key": c.Key, "client": c.Client, "caller": caller, "name": "",
		"model": t.model, "provider": t.provider.ID, "route": t.route.ID, "door": "test", "rule": "", "policy": "",
		"tries": 1, "cached": 0, "estimated": estimated, "status": status, "error_code": code,
		"duration_ms": out.Duration, "first_byte_ms": 0,
		"input_token": u.InputToken, "cached_input_token": u.CachedInputToken, "cache_write_token": u.CacheWriteToken,
		"output_token": u.OutputToken, "reasoning_token": u.ReasoningToken, "image": u.Image,
		"audio_second": u.AudioSecond, "video_second": u.VideoSecond, "character": u.Character, "request": u.Request,
		"credits": cost, "guard_credits": 0, "saved_credits": 0, "tags": map[string]string{}, "job": "",
	}
	return &pending{hold: hold, cost: cost, row: row, actor: actor}
}

// deliver settles and publishes what is left of p, and tells whether nothing is left.
func (s *Service) deliver(p *pending) bool {
	if p.hold != nil {
		ctx, cancel := context.WithTimeout(context.Background(), cacheTime)
		_, err := p.hold.Settle(ctx, p.cost)
		cancel()
		if err == nil || errors.Is(err, meterkeys.ErrSettled) {
			p.hold = nil
		}
	}
	if p.row != nil {
		ctx, cancel := context.WithTimeout(context.Background(), cacheTime)
		err := s.Queue.Publish(ctx, gateway.Settled, p.actor, p.row)
		cancel()
		if err == nil {
			p.row = nil
		}
	}
	return p.hold == nil && p.row == nil
}

func (s *Service) keep(p *pending) {
	if s.deliver(p) {
		return
	}
	logx.Event(context.Background(), "provider_test.settlement_waits")
	s.mu.Lock()
	defer s.mu.Unlock()
	s.waiting = append(s.waiting, p)
}

// flush tries again what waits.
func (s *Service) flush() {
	s.mu.Lock()
	list := s.waiting
	s.waiting = nil
	s.mu.Unlock()
	for _, p := range list {
		if !s.deliver(p) {
			s.mu.Lock()
			s.waiting = append(s.waiting, p)
			s.mu.Unlock()
		}
	}
	s.alerts().Say()
}

func (s *Service) alerts() *alerts.Teller {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.teller == nil {
		s.teller = &alerts.Teller{Marks: s.Health, Queue: s.Queue}
	}
	return s.teller
}

// Run sends what could not be sent, until ctx ends, and once more then.
func (s *Service) Run(ctx context.Context) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			s.flush()
			return
		case <-tick.C:
			s.flush()
		}
	}
}
