// Package health keeps what the copies of the gateway share to choose a route: each route's health and
// breaker, the credits a split has served, and which alerts are up.
package health

import (
	"context"
	_ "embed"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
)

// Every is how often a copy reads the health of the routes.
const Every = 2 * time.Second

const (
	// limit bounds one command on the cache; atOnce the reads of one refresh.
	limit  = 500 * time.Millisecond
	atOnce = 16
)

var (
	//go:embed report.lua
	reportLua string
	//go:embed read.lua
	readLua string

	reportScript = cache.NewScript(reportLua)
	readScript   = cache.NewScript(readLua)
	probeScript  = cache.NewScript("return redis.call('SET', KEYS[1], 1, 'NX', 'EX', 30) and 1 or 0")
	freeScript   = cache.NewScript("return redis.call('EXISTS', KEYS[1])")
	// The marks of the alerts that are up are one hash, so that a copy can go through them.
	raiseScript  = cache.NewScript("return redis.call('HSETNX', KEYS[1], ARGV[1], ARGV[2])")
	clearScript  = cache.NewScript("return redis.call('HDEL', KEYS[1], ARGV[1])")
	markedScript = cache.NewScript("return redis.call('HEXISTS', KEYS[1], ARGV[1])")
	marksScript  = cache.NewScript("return redis.call('HGETALL', KEYS[1])")
	forgetScript = cache.NewScript("return redis.call('DEL', KEYS[1], KEYS[2])")
	addScript    = cache.NewScript("redis.call('HINCRBY', KEYS[1], ARGV[1], ARGV[2]) " +
		"redis.call('PEXPIRE', KEYS[1], 7776000000) return 1")
	servedScript = cache.NewScript("return redis.call('HGETALL', KEYS[1])")
)

var errAnswer = errors.New("health: a script gave an answer that is not known")

// Result is what one try told about its route. A time below zero is none.
type Result struct {
	OK, Probe, Auth  bool
	FirstByte, Total time.Duration
}

// Change is what a result changed.
type Change string

// The changes that are told once.
const (
	Opened Change = "opened"
	Closed Change = "closed"
	AuthOK Change = "authok" // a key that was refused is taken again
)

// State is what is known of a route. The zero value is a healthy route that was never tried.
type State struct {
	Open                 bool
	due                  time.Time // when a probe may go, on the copy's own clock
	FirstByteMs, TotalMs int64     // moving averages; 0 is not measured
	Calls, Failed        int64     // of the last ten minutes
	OpenUntil            time.Time // of an open route, by the cache's time
	Known                bool      // a result was taken in and is not forgotten
}

// Due tells whether an open route may be probed.
func (s State) Due(now time.Time) bool { return s.Open && !now.Before(s.due) }

// Wait is how long an open route is not asked, and 0 for one that may be.
func (s State) Wait(now time.Time) time.Duration {
	if !s.Open {
		return 0
	}
	return max(s.due.Sub(now), 0)
}

// Store reads and writes the shared state, and keeps the last view of it in memory.
type Store struct {
	cache  cache.Client
	clock  clock.Clock
	prefix string

	mu   sync.RWMutex
	view map[string]State
}

// New makes a store under a first word, "huginn" in the program.
func New(c cache.Client, prefix string) *Store {
	return &Store{cache: c, clock: clock.System{}, prefix: prefix, view: map[string]State{}}
}

func (s *Store) routeKey(route string) string { return s.prefix + ":route:{" + route + "}" }

func (s *Store) run(ctx context.Context, script *cache.Script, keys []string, args ...any) (any, error) {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	return s.cache.Run(ctx, script, keys, args...)
}

func flag(b bool) int {
	if b {
		return 1
	}
	return 0
}

func ms(d time.Duration) int64 {
	if d < 0 {
		return -1
	}
	return d.Milliseconds()
}

// Report takes in the result of a try. What it opened or closed is seen by this copy at once.
func (s *Store) Report(ctx context.Context, route string, r Result) (Change, error) {
	key := s.routeKey(route)
	v, err := s.run(ctx, reportScript, []string{key, key + ":probe"}, flag(r.OK), flag(r.Probe), flag(r.Auth),
		ms(r.FirstByte), ms(r.Total))
	if err != nil {
		return "", err
	}
	text, ok := v.(string)
	if !ok {
		return "", errAnswer
	}
	if change := Change(text); change == Opened || change == Closed || r.Probe {
		if read, err := s.read(ctx, route); err == nil {
			s.keep(route, read)
		}
	}
	return Change(text), nil
}

// Probe takes the one turn through an open breaker.
func (s *Store) Probe(ctx context.Context, route string) bool {
	v, err := s.run(ctx, probeScript, []string{s.routeKey(route) + ":probe"})
	return err == nil && v == int64(1)
}

// MayProbe tells whether Probe would get the turn now, and takes none.
func (s *Store) MayProbe(ctx context.Context, route string) bool {
	v, err := s.run(ctx, freeScript, []string{s.routeKey(route) + ":probe"})
	return err == nil && v == int64(0)
}

func (s *Store) read(ctx context.Context, route string) (State, error) {
	v, err := s.run(ctx, readScript, []string{s.routeKey(route)})
	if err != nil {
		return State{}, err
	}
	list, ok := v.([]any)
	if !ok || len(list) != 8 {
		return State{}, errAnswer
	}
	var n [8]int64
	for i, x := range list {
		if n[i], ok = x.(int64); !ok {
			return State{}, errAnswer
		}
	}
	out := State{Open: n[0] == 1, FirstByteMs: n[2], TotalMs: n[3], Calls: n[4], Failed: n[5], Known: n[7] == 1}
	if out.Open {
		out.OpenUntil = time.UnixMilli(n[6]).UTC()
		out.due = s.clock.Now().Add(time.Duration(n[1]) * time.Millisecond)
	}
	return out, nil
}

func (s *Store) keep(route string, x State) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.view[route] = x
}

// State is the last view of a route. It never asks the cache.
func (s *Store) State(route string) State {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.view[route]
}

// Refresh reads the routes into the view. A route that cannot be read keeps what was last seen of it; the
// first failure is returned. The cache's client has no pipeline, so the reads go side by side.
func (s *Store) Refresh(ctx context.Context, routes []string) error {
	var wg sync.WaitGroup
	var once sync.Once
	var first error
	room := make(chan struct{}, atOnce)
	for _, route := range routes {
		room <- struct{}{}
		wg.Go(func() {
			defer func() { <-room }()
			x, err := s.read(ctx, route)
			if err != nil {
				once.Do(func() { first = err })
				return
			}
			s.keep(route, x)
		})
	}
	wg.Wait()
	return first
}

func (s *Store) splitKey(id string, version int64) string {
	return s.prefix + ":split:" + id + ":" + strconv.FormatInt(version, 10)
}

// Served reads what each member of a split has served in the epoch of this weights version, in credits.
func (s *Store) Served(ctx context.Context, id string, version int64) (map[string]int64, error) {
	v, err := s.run(ctx, servedScript, []string{s.splitKey(id, version)})
	if err != nil {
		return nil, err
	}
	list, ok := v.([]any)
	if !ok || len(list)%2 != 0 {
		return nil, errAnswer
	}
	out := map[string]int64{}
	for i := 0; i < len(list); i += 2 {
		field, ok1 := list[i].(string)
		text, ok2 := list[i+1].(string)
		n, err := strconv.ParseInt(text, 10, 64)
		if !ok1 || !ok2 || err != nil {
			return nil, errAnswer
		}
		out[field] = n
	}
	return out, nil
}

// Add adds credits, which may be negative, to what a member of a split has served.
func (s *Store) Add(ctx context.Context, id string, version int64, member string, credits int64) error {
	_, err := s.run(ctx, addScript, []string{s.splitKey(id, version)}, member, credits)
	return err
}

// Mark is an alert that is up: what it is about, and the version of the catalogue it was raised under.
type Mark struct {
	Kind, ID string
	Version  int64
}

func (s *Store) marksKey() string { return s.prefix + ":alerts" }

// Raise marks an alert as up. It answers true to one caller only, who then tells it.
func (s *Store) Raise(ctx context.Context, kind, id string, version int64) bool {
	v, err := s.run(ctx, raiseScript, []string{s.marksKey()}, kind+":"+id, version)
	return err == nil && v == int64(1)
}

// Clear takes the mark away, and answers true to the one who did.
func (s *Store) Clear(ctx context.Context, kind, id string) bool {
	v, err := s.run(ctx, clearScript, []string{s.marksKey()}, kind+":"+id)
	return err == nil && v == int64(1)
}

// Marked tells whether an alert is up.
func (s *Store) Marked(ctx context.Context, kind, id string) (bool, error) {
	v, err := s.run(ctx, markedScript, []string{s.marksKey()}, kind+":"+id)
	return v == int64(1), err
}

// Marks are the alerts that are up.
func (s *Store) Marks(ctx context.Context) ([]Mark, error) {
	v, err := s.run(ctx, marksScript, []string{s.marksKey()})
	if err != nil {
		return nil, err
	}
	list, ok := v.([]any)
	if !ok || len(list)%2 != 0 {
		return nil, errAnswer
	}
	var out []Mark
	for i := 0; i < len(list); i += 2 {
		field, ok1 := list[i].(string)
		text, ok2 := list[i+1].(string)
		kind, id, ok3 := strings.Cut(field, ":")
		n, err := strconv.ParseInt(text, 10, 64)
		if !ok1 || !ok2 || !ok3 || err != nil {
			return nil, errAnswer
		}
		out = append(out, Mark{Kind: kind, ID: id, Version: n})
	}
	return out, nil
}

// Forget drops what is known of a route that is no longer in use, so that it begins again.
func (s *Store) Forget(ctx context.Context, route string) error {
	key := s.routeKey(route)
	_, err := s.run(ctx, forgetScript, []string{key, key + ":probe"})
	s.mu.Lock()
	delete(s.view, route)
	s.mu.Unlock()
	return err
}
