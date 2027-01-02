// Package gateway is the path of a call. It reads no table: who calls comes
// from the credential, what may be called from the catalogue in memory, the ceilings from the cache.
package gateway

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/netguard"
	"github.com/iRavenIO/odin/pkg/queue"

	"github.com/iRavenIO/huginn/internal/alerts"
	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/health"
	"github.com/iRavenIO/huginn/internal/meterkeys"
	"github.com/iRavenIO/huginn/internal/respcache"
)

const (
	// retryAtStop is the pause between two tries of a service that stops.
	retryAtStop = 250 * time.Millisecond
	// maxWaiting bounds the settlements and records kept in memory while the queue or the cache is away,
	// together with the calls in flight, each of which may add one.
	maxWaiting = 10000
	// writeLimit is how long one write to a slow caller may take.
	writeLimit = time.Minute
	// stopWrite is that once the service ends its calls.
	stopWrite = time.Second
	// maxBodies bounds the bodies of all calls in flight of one copy.
	maxBodies = 1 << 30
	// maxAnswers bounds the plain answers of providers that are read whole at once, in one copy. It is apart
	// from the room of the bodies, and nobody waits for either, so calls cannot block one another.
	maxPlain = 1 << 30
	// bodyWait is how long a caller's body may take to arrive: 20 MB at 170 KB a second.
	bodyWait = 2 * time.Minute
	// cacheLimit bounds one command on the cache or the queue.
	cacheLimit = 5 * time.Second
	// maxRetries bounds the tries of one route, whatever the model says.
	maxRetries = 10

	scope     = "huginn.call"
	override  = "huginn.route.override"
	anyModel  = "huginn.route.any_model"
	sameModel = "huginn.route.same_model"
)

// Settled is the subject of the record of a call.
const Settled = "odin.huginn.call.settled"

// Publisher publishes on the queue. *queue.Conn is one.
type Publisher interface {
	Publish(ctx context.Context, subject string, actor queue.Actor, data any) error
}

// Settings reads the settings. *settings.Set is one.
type Settings interface {
	Bool(string) bool
	Int(string) int64
	Text(string) string
}

// Config is what a gateway is made of.
type Config struct {
	Catalogue func() *catalog.Index // nil before the first one was read
	Drivers   *driver.Registry
	Meter     *meterkeys.Meter
	// Users reads the published record of the owner of a user's own key, for the rules. Without it, a rule
	// that reads the role or an attribute refuses such a call.
	Users func(ctx context.Context, user string) (credential.Published, bool, error)
	// Health is what the copies share to choose a route. Without it every route is healthy.
	Health   *health.Store
	Queue    Publisher
	Settings Settings
	Clock    clock.Clock
	Tenant   string
	ID       string // of this copy, gwi_...
	// AllowPrivate tells the present value of odin.net.allow_private. Nil means false.
	AllowPrivate func() bool
	// SagaEntry is where Saga's published settings are read. Without it a trace holds facts only.
	SagaEntry SettingsEntry
	// SagaOn tells whether Saga is part of the installation. Without Saga no call has a trace: nobody would take it
	// out of the queue, and the stream may not be there. Nil is an installation that always has it.
	SagaOn func(context.Context) (bool, error)
	// Media keeps the files of a call. Without it none is kept.
	Media MediaStore
	// Cache keeps the answers of the names that cache. Without it every call is a miss.
	Cache cache.Client
	// Dial is for tests only, whose providers stand on loopback. No setting reaches it.
	Dial func(allowPrivate, plain bool) dialFunc
}

type dialFunc = func(ctx context.Context, network, address string) (net.Conn, error)

// Gateway answers the doors.
type Gateway struct {
	Config

	// after, dial and reach are replaced by tests only. No setting reaches them.
	after     func(time.Duration) (<-chan time.Time, func())
	deliver   func(*pending) bool // send, but for a test of a gateway that ends without its settlements
	dial      func(allowPrivate, plain bool) dialFunc
	reach     func(ctx context.Context, address string, allowPrivate bool) error // what dial would refuse, for a try
	limit     int
	maxBytes  int64
	responses respcache.Store
	// gone are the guards whose missing name was logged, by version and guard.
	gone sync.Map
	// bodyWait is how long a body may take to arrive; maxAnswers bounds the plain answers read whole at once.
	bodyWait   time.Duration
	lookTime   time.Duration    // of the pattern guards, see looking.go
	lookNow    func() time.Time // the clock of a look, set by tests only
	maxAnswers int64

	stopping context.Context
	stop     context.CancelFunc
	calls    sync.WaitGroup

	// The alerts of what is chosen among, marked with the health, and those of the ceilings, marked with the
	// meter's cells.
	healthAlerts, ceilingAlerts *alerts.Teller

	mu       sync.Mutex
	inflight int
	bytes    int64
	answers  int64
	closed   bool
	last     context.Context // set when the service stops
	waiting  []*pending
	lost     int
	refusals map[refusalKind]*gathered
	// tickets are the calls that count among those in flight.
	tickets    map[*meterkeys.Ticket]struct{}
	transports map[[2]bool]*http.Transport

	// The traces: what Saga's settings say, how many are under way, what they hold and how many were dropped.
	// The bounds are replaced by tests only.
	saga                 atomic.Pointer[kept]
	traceRoot            context.Context
	endTraces            context.CancelFunc
	tracesUnderWay       sync.WaitGroup
	traces, maxTraces    int // those with a place for content
	factTraces, maxFacts int
	shares               map[string]share
	held, maxHeld        int64
	maxOutput, maxRecord int
	storeFor             time.Duration
	noTraces             bool
	dropped              atomic.Int64
}

// New makes a gateway.
func New(c Config) *Gateway {
	g := &Gateway{Config: c, limit: maxWaiting, maxBytes: maxBodies, maxAnswers: maxPlain, bodyWait: bodyWait, lookTime: lookTime, lookNow: time.Now, responses: respcache.Store{Cache: c.Cache}, transports: map[[2]bool]*http.Transport{}, tickets: map[*meterkeys.Ticket]struct{}{}, refusals: map[refusalKind]*gathered{}}
	g.stopping, g.stop = context.WithCancel(context.Background())
	g.traceRoot, g.endTraces = context.WithCancel(context.Background())
	g.shares, g.maxFacts = map[string]share{}, maxFacts
	g.maxTraces, g.maxHeld, g.maxOutput, g.maxRecord, g.storeFor = maxTraces, maxHeld, maxOutput, maxRecord, storeFor
	g.after = func(d time.Duration) (<-chan time.Time, func()) {
		t := time.NewTimer(d)
		return t.C, func() { t.Stop() }
	}
	g.deliver = g.send
	g.healthAlerts = &alerts.Teller{Marks: c.Health, Queue: c.Queue, Base: g.base}
	g.ceilingAlerts = &alerts.Teller{Marks: c.Meter, Queue: c.Queue, Base: g.base}
	g.dial, g.reach = dialer, netguard.Check
	if c.Dial != nil {
		g.dial = c.Dial
	}
	return g
}

// dialer refuses the addresses that a provider may not have.
func dialer(allowPrivate, plain bool) dialFunc {
	if plain {
		return netguard.PlainDialer(allowPrivate).DialContext
	}
	return netguard.Dialer(allowPrivate).DialContext
}

// NewTransport makes the connections to providers over a dialer. No proxy is taken from the environment.
func NewTransport(dial func(ctx context.Context, network, address string) (net.Conn, error)) *http.Transport {
	return &http.Transport{Proxy: nil, DialContext: dial, DisableCompression: true,
		ForceAttemptHTTP2: true, TLSHandshakeTimeout: 10 * time.Second, IdleConnTimeout: 30 * time.Second,
		MaxIdleConnsPerHost: 32, MaxResponseHeaderBytes: 64 << 10}
}

// Dialer is what a call to a provider dials with: plain for an address without TLS.
func Dialer(allowPrivate, plain bool) func(context.Context, string, string) (net.Conn, error) {
	return dialer(allowPrivate, plain)
}

// transport returns the connections to providers. There is one for each rule of addresses, so that a
// connection made while private addresses were allowed is never used when they are not. No proxy is taken
// from the environment, and a redirect is never followed because nothing here follows one.
func (g *Gateway) transport(plain bool) *http.Transport {
	return g.transportFor(g.AllowPrivate != nil && g.AllowPrivate(), plain)
}

func (g *Gateway) transportFor(allow, plain bool) *http.Transport {
	g.mu.Lock()
	defer g.mu.Unlock()
	key := [2]bool{allow, plain}
	t := g.transports[key]
	if t == nil {
		t = NewTransport(g.dial(allow, plain))
		g.transports[key] = t
	}
	return t
}

// doorRule is who may call: a signed-in user, a key with the scope huginn.call, or a run of a user with that scope.
var doorRule = authz.Rule{AllowUser: true, Permission: scope, UserScope: scope, Run: true}

const modelsPath = "/huginn/v1/models"

var callDoors = []struct {
	path string
	door driver.Door
}{
	{"/huginn/v1/chat/completions", driver.DoorOpenAIChat},
	{"/huginn/v1/responses", driver.DoorOpenAIResponses},
	{"/huginn/v1/embeddings", driver.DoorEmbeddings},
	{"/huginn/v1/messages", driver.DoorAnthropicMessages},
	{"/huginn/p/{driver}/{path...}", driver.DoorNative},
}

// isDoor tells whether the library of a provider calls this path.
func isDoor(path string) bool {
	if path == modelsPath || strings.HasPrefix(path, "/huginn/p/") {
		return true
	}
	for _, d := range callDoors {
		if path == d.path {
			return true
		}
	}
	return false
}

// Register adds the doors. A script of an application calls them, so each is open to the origins that the
// clients list; no other route of Huginn is.
func (g *Gateway) Register(rt *authz.Router) {
	for _, d := range callDoors {
		rt.Handle("POST "+d.path, func(w http.ResponseWriter, r *http.Request) error {
			g.Handle(w, r, d.door)
			return nil
		}, doorRule, httpx.OtherOrigins())
	}
	rt.Handle("GET "+modelsPath, g.models, doorRule, httpx.OtherOrigins())
}

// APIKey reads the header x-api-key as a bearer key, for libraries of the Messages format. It also stands before the
// sign-in, so what is refused there gets the headers of retry.go here.
func APIKey(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("X-Api-Key")
		if key != "" && strings.HasPrefix(r.URL.Path, "/huginn/") {
			r = r.Clone(r.Context())
			r.Header.Del("X-Api-Key")
			if r.Header.Get("Authorization") == "" && strings.HasPrefix(key, "odk_") {
				r.Header.Set("Authorization", "Bearer "+key)
			}
		}
		if isDoor(r.URL.Path) {
			w = &advised{ResponseWriter: w}
		}
		next.ServeHTTP(w, r)
	})
}

// admit takes a place for one call, or refuses when what waits for the queue and what runs would be too much.
func (g *Gateway) admit() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed || len(g.waiting)+g.inflight >= g.limit {
		return false
	}
	g.inflight++
	g.calls.Add(1)
	return true
}

func (g *Gateway) leave() {
	g.mu.Lock()
	g.inflight--
	g.mu.Unlock()
	g.calls.Done()
}

// pending is a settlement or a record that could not be sent yet.
type pending struct {
	hold  *meterkeys.Hold
	cost  int64
	row   map[string]any
	actor queue.Actor
}

// send settles and publishes what is left of p, and tells whether nothing is left. The context of the call is
// not used: a caller that left must still be counted.
func (g *Gateway) send(p *pending) bool {
	if p.hold != nil {
		ctx, cancel := context.WithTimeout(g.base(), cacheLimit)
		_, err := p.hold.Settle(ctx, p.cost)
		cancel()
		if err == nil || errors.Is(err, meterkeys.ErrSettled) {
			g.warn(p.hold.Cells())
			p.hold = nil
		}
	}
	if p.row != nil {
		ctx, cancel := context.WithTimeout(g.base(), cacheLimit)
		err := g.Queue.Publish(ctx, Settled, p.actor, p.row)
		cancel()
		if err == nil {
			p.row = nil
		}
	}
	return p.hold == nil && p.row == nil
}

// keep sends p, or remembers it for later.
func (g *Gateway) keep(p *pending) {
	if g.deliver(p) {
		return
	}
	logx.Event(context.Background(), "call.settlement_waits")
	g.mu.Lock()
	g.waiting = append(g.waiting, p)
	g.mu.Unlock()
}

// Lost is how many settlements and records could not be sent before the service stopped.
func (g *Gateway) Lost() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.lost
}

// sendAll tries what waits, again and again, until it is sent or the time to stop is over.
func (g *Gateway) sendAll(over context.Context) {
	for g.flush(); g.Waiting() > 0; g.flush() {
		select {
		case <-over.Done():
			return
		case <-time.After(retryAtStop):
		}
	}
}

// tellLost parks what waits. What cannot be parked either, with the queue and the cache both away, goes with
// the process: each call and its credits are written, and their sums.
func (g *Gateway) tellLost(ctx context.Context) {
	g.mu.Lock()
	waiting := slices.Clone(g.waiting)
	g.mu.Unlock()
	lost := g.park(ctx, waiting)
	g.mu.Lock()
	g.lost = len(lost)
	g.mu.Unlock()
	if len(lost) == 0 {
		return
	}
	var sum int64
	for _, p := range lost {
		call, _ := p.row["call"].(string)
		cost, _ := p.row["credits"].(int64)
		sum += cost
		logx.Event(ctx, "gateway.settlement_lost", logx.ID(call), logx.Count(int(cost)))
	}
	logx.Event(ctx, "gateway.records_lost", logx.Count(len(lost)))
	logx.Event(ctx, "gateway.credits_lost", logx.Count(int(sum)))
}

// Waiting is how many settlements and records wait to be sent.
func (g *Gateway) Waiting() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.waiting)
}

// flush sends what waits, oldest first, and stops at the first that still cannot be sent.
func (g *Gateway) flush() {
	for n := g.Waiting(); n > 0; n-- {
		g.mu.Lock()
		if len(g.waiting) == 0 {
			g.mu.Unlock()
			return
		}
		p := g.waiting[0]
		g.waiting = g.waiting[1:]
		g.mu.Unlock()
		if !g.send(p) {
			g.mu.Lock()
			g.waiting = append(g.waiting, p)
			g.mu.Unlock()
			return
		}
	}
}

// beat tells the meter that this copy lives, at once and then every HeartbeatEvery, so that its holds are not
// released. A failure is logged once and tried again at the next turn; it ends no call.
func (g *Gateway) beat(ctx context.Context) {
	failing := false
	for ctx.Err() == nil {
		tick, stop := g.after(meterkeys.HeartbeatEvery)
		if g.Meter != nil {
			bounded, cancel := context.WithTimeout(ctx, cacheLimit)
			err := g.Meter.Heartbeat(bounded, g.ID)
			cancel()
			if err != nil && !failing && ctx.Err() == nil {
				logx.Event(ctx, "gateway.heartbeat_failed")
			}
			failing = err != nil
			g.renewTickets(ctx)
		}
		select {
		case <-ctx.Done():
			stop()
			return
		case <-tick:
		}
	}
}

// Run sends what waits, and keeps the heartbeat, until ctx ends. The program ends ctx only after Stop has
// settled the last call.
func (g *Gateway) Run(ctx context.Context) {
	var beating sync.WaitGroup
	beating.Go(func() { g.beat(ctx) })
	beating.Go(func() { g.watch(ctx) })
	defer beating.Wait()
	// Saga's settings are read at once and then every second, apart from the settlements, which can take long.
	beating.Go(func() {
		for ctx.Err() == nil {
			g.refresh(ctx)
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	})
	for {
		tick, stop := g.after(time.Second)
		select {
		case <-ctx.Done():
			stop()
			return
		case <-tick:
			g.tellGathered(g.Clock.Now(), false)
			g.flush()
			g.publishParked(ctx)
			g.sayAlerts()
		}
	}
}

// stopBy is when a stop must be over: settle from now, and settle past the time that the calls still had.
func stopBy(ctx context.Context, settle time.Duration) time.Time {
	by := time.Now().Add(settle)
	if d, limited := ctx.Deadline(); limited && ctx.Err() == nil {
		by = d.Add(settle)
	}
	return by
}

// Stop refuses new calls and lets the running ones go on until they end or ctx ends. Then it ends them, and
// gives their settlements and what waits the time settle. It reports what could not be sent.
func (g *Gateway) Stop(ctx context.Context, settle time.Duration) {
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
	done := make(chan struct{})
	go func() { g.calls.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
	}
	over := stopBy(ctx, settle)
	end, cancel := context.WithDeadline(context.WithoutCancel(ctx), over)
	defer cancel()
	g.mu.Lock()
	g.last = end
	g.mu.Unlock()
	g.stop()
	select {
	case <-done:
	case <-end.Done():
		logx.Event(context.WithoutCancel(ctx), "gateway.calls_not_ended")
	}
	g.tellGathered(g.Clock.Now(), true)
	g.sendAll(end)
	g.sayAlerts()
	g.tellLost(context.WithoutCancel(ctx))
	g.finishTraces(end)
}

// finishTraces starts no more traces and waits for those under way until ctx ends. The rest are ended, and each
// counts itself as dropped.
func (g *Gateway) finishTraces(ctx context.Context) {
	g.mu.Lock()
	g.noTraces = true
	g.mu.Unlock()
	done := make(chan struct{})
	go func() { g.tracesUnderWay.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		logx.Event(context.WithoutCancel(ctx), "gateway.traces_not_sent")
	}
	g.endTraces()
}

// base bounds every send: by nothing while the service runs, by the time left when it stops.
func (g *Gateway) base() context.Context {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.last != nil {
		return g.last
	}
	return context.Background()
}

// take reserves room for a body among those of the calls in flight.
func (g *Gateway) take(n int64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if n > g.maxBytes-g.bytes {
		return false
	}
	g.bytes += n
	return true
}

// takeAnswer takes of the room for answers, which the plain ones read whole share; a negative n gives back.
func (g *Gateway) takeAnswer(n int64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if n > 0 && n > g.maxAnswers-g.answers {
		return false
	}
	g.answers += n
	return true
}

func (g *Gateway) free(n int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.bytes -= n
}

// errRoom says that the room for plain answers is full.
var errRoom = errors.New("gateway: no room for the answer")

// roomy takes room for an answer as it arrives and gives it back when the answer is closed.
type roomy struct {
	io.ReadCloser
	g     *Gateway
	taken int64
	full  bool
}

func (r *roomy) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	r.g.mu.Lock()
	defer r.g.mu.Unlock()
	if int64(n) > r.g.maxAnswers-r.g.answers {
		r.full = true
		return 0, errRoom
	}
	r.g.answers += int64(n)
	r.taken += int64(n)
	return n, err
}

func (r *roomy) Close() error {
	r.g.mu.Lock()
	r.g.answers -= r.taken
	r.taken = 0
	r.g.mu.Unlock()
	return r.ReadCloser.Close()
}
