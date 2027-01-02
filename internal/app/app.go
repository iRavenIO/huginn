// Package app starts every service of Huginn.
package app

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing/fstest"
	"time"

	huginn "github.com/iRavenIO/huginn"

	"github.com/iRavenIO/huginn/internal/arrive"
	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/driver/anthropic"
	"github.com/iRavenIO/huginn/internal/driver/gemini"
	"github.com/iRavenIO/huginn/internal/driver/minimax"
	"github.com/iRavenIO/huginn/internal/driver/openai"
	"github.com/iRavenIO/huginn/internal/gateway"
	routehealth "github.com/iRavenIO/huginn/internal/health"
	"github.com/iRavenIO/huginn/internal/inspect"
	"github.com/iRavenIO/huginn/internal/jobs"
	"github.com/iRavenIO/huginn/internal/ledger"
	metering "github.com/iRavenIO/huginn/internal/meter"
	"github.com/iRavenIO/huginn/internal/meterkeys"
	"github.com/iRavenIO/huginn/internal/pastcalls"
	"github.com/iRavenIO/huginn/internal/respcache"
	"github.com/iRavenIO/huginn/internal/store"
	"github.com/iRavenIO/huginn/internal/xlate"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/install"
	"github.com/iRavenIO/odin/pkg/instance"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/migrate"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/sealer"
	"github.com/iRavenIO/odin/pkg/settings"
	"github.com/iRavenIO/odin/pkg/version"
	vorsend "github.com/iRavenIO/vor/send"
	"github.com/iRavenIO/vor/tell"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	product = "huginn"
	// Migrate is the command that brings the tables up to date.
	Migrate = "migrate"

	checkEvery = 5 * time.Second
	drainFor   = 5 * time.Second
	finishIn   = 25 * time.Second
	// The gateway's running calls end by callsIn after SIGTERM, the 5 seconds of draining included, and are then
	// settled within settleIn. Kubernetes kills 30 seconds after SIGTERM unless the chart says otherwise.
	callsIn  = 25 * time.Second
	settleIn = 3 * time.Second
	// noTables stands for the address of rqlite where none is needed.
	noTables = "none"
)

// Services are the run modes of the program.
var Services = []string{"gateway", "catalog", "meter", "jobs"}

// ErrRefused says that the installed release does not let this one start.
var ErrRefused = errors.New("the installed release refuses this one")

// The tenant goes into the text of a migration, so it may hold nothing that SQL reads.
var tenantForm = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// boot holds the boot settings: what the program needs before it can read any other.
type boot struct {
	name                                       instance.Name
	baseURL, tenant, dbURL, cacheURL, queueURL string
	keyURL, keyRole, keyTokenFile              string
	httpAddr, internalAddr                     string
	// Where Vör is, the folder in which the records for it wait, and the file with the key that sends them.
	vorURL, vorDir, vorTokenFile string
	proxies                      int
	debug                        bool
}

func readBoot(get func(string) string) (boot, error) {
	b := boot{
		keyTokenFile: get("ODIN_KEYSERVICE_TOKEN_FILE"),
		vorURL:       get("ODIN_VOR_URL"),
		vorDir:       cmp.Or(get("ODIN_VOR_DIR"), "/var/lib/odin/vor"),
		vorTokenFile: cmp.Or(get("ODIN_VOR_TOKEN_FILE"), "/var/run/odin/vor.token"),
		httpAddr:     ":8080",
		internalAddr: ":8081",
		proxies:      1,
		debug:        get("ODIN_LOG_LEVEL") == "debug",
	}
	var name string
	needed := map[string]*string{
		"ODIN_NAME":     &name,
		"ODIN_BASE_URL": &b.baseURL, "ODIN_TENANT_ID": &b.tenant, "ODIN_HUGINN_DB_URL": &b.dbURL,
		"ODIN_CACHE_URL": &b.cacheURL, "ODIN_QUEUE_URL": &b.queueURL, "ODIN_KEYSERVICE_URL": &b.keyURL,
	}
	if b.keyTokenFile == "" {
		needed["ODIN_KEYSERVICE_ROLE"] = &b.keyRole
	}
	var missing []string
	for setting, to := range needed {
		if *to = get(setting); *to == "" {
			missing = append(missing, setting)
		}
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		return b, fmt.Errorf("missing boot settings: %s", strings.Join(missing, ", "))
	}
	var err error
	if b.name, err = instance.Parse(name); err != nil {
		return b, err
	}
	if !tenantForm.MatchString(b.tenant) {
		return b, errors.New("ODIN_TENANT_ID is not an id")
	}
	if v := get("ODIN_HTTP_ADDR"); v != "" {
		b.httpAddr = v
	}
	if v := get("ODIN_INTERNAL_ADDR"); v != "" {
		b.internalAddr = v
	}
	if v := get("ODIN_TRUSTED_PROXIES"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return b, errors.New("ODIN_TRUSTED_PROXIES is not a count")
		}
		b.proxies = n
	}
	return b, nil
}

// withoutTables lets the gateway start without the address of rqlite, which it never calls.
func withoutTables(get func(string) string) func(string) string {
	return func(name string) string {
		if v := get(name); v != "" || name != "ODIN_HUGINN_DB_URL" {
			return v
		}
		return noTables
	}
}

type program struct {
	boot
	service  string
	db       *rq.DB
	cache    cache.Client
	queue    *queue.Conn
	sealer   *sealer.Sealer
	install  *install.Reader
	teller   *tell.Teller
	files    fs.FS
	settings *settings.Set
	// migrated is set once the tables have been seen to be up to date.
	migrated atomic.Bool
	// catalogue is what the gateway follows.
	catalogue *catalog.Follower
	// tried is what the tries of calls follow, in the service catalog. The service is ready without it: a fresh
	// installation has no catalogue until this service publishes one.
	tried     *catalog.Follower
	trier     *gateway.Gateway
	inspector *inspect.Service
	// id is this copy's.
	id string
	// gateway is the path of a call, in the service gateway.
	gateway *gateway.Gateway
	// jobs is the service `jobs`.
	jobs *jobs.Service
	// meter is the service `meter`.
	meter *metering.Service
	// traceBehind is set in a service that uses the trace store.
	traceBehind func(context.Context) bool
}

// open makes the connections. The caller closes the program also when open fails.
func (p *program) open() (err error) {
	// The gateway reads no table, so it needs no address of rqlite.
	if p.service != "gateway" || p.dbURL != noTables {
		if p.db, err = rq.Open(p.dbURL); err != nil {
			return err
		}
	}
	if p.cache, err = p.openCache(); err != nil {
		return err
	}
	if p.queue, err = queue.Open(p.queueURL, p.tenant); err != nil {
		return err
	}
	if p.sealer, err = p.openSealer(); err != nil {
		return err
	}
	p.settings = huginn.Settings().OpenWith(p.sealer)
	p.install = install.NewReader(p.cache, clock.System{})
	p.teller, err = tell.New(tell.Options{Service: product, Dir: p.vorDir, Address: cmp.Or(p.vorURL, p.baseURL), Audience: p.baseURL,
		Credential: vorsend.TokenFile(p.vorTokenFile), Install: p.install, Most: func() int64 { return p.settings.Int("huginn.ledger.waiting") }})
	if err != nil {
		return err
	}
	p.files, err = migrationsFor(p.tenant)
	return err
}

func (p *program) ledger() ledger.Ledger {
	if p.teller == nil {
		return ledger.Ledger{}
	}
	return ledger.Ledger{Teller: p.teller, Installation: p.tenant}
}

func (p *program) close() {
	if p.teller != nil {
		_ = p.teller.Close()
	}
	if p.queue != nil {
		p.queue.Close()
	}
	if p.cache != nil {
		_ = p.cache.Close()
	}
}

// migrationsFor returns the embedded migrations with the installation's tenant in them. The database
// of the trace store is put in by odin/pkg/migrate.
func migrationsFor(tenant string) (fs.FS, error) {
	out := fstest.MapFS{}
	err := fs.WalkDir(huginn.Migrations, "migrations", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := huginn.Migrations.ReadFile(path)
		text := strings.ReplaceAll(string(b), "{tenant}", tenant)
		out[path] = &fstest.MapFile{Data: []byte(text)}
		return err
	})
	return out, err
}

// Run does what the first argument of the program names: a service until ctx ends, or `migrate`.
func Run(ctx context.Context, command string) error {
	get := os.Getenv
	if command == "gateway" {
		get = withoutTables(get)
	}
	b, err := readBoot(get)
	if err != nil {
		return err
	}
	logx.Setup(os.Stdout, logx.Word(command), b.debug)
	p := &program{boot: b, service: command}
	defer p.close()
	if err := p.open(); err != nil {
		return err
	}
	state, err := p.install.State(ctx)
	if err != nil {
		return err
	}
	if err := version.CheckStart(state.Version, state.UpgradingTo); err != nil {
		return fmt.Errorf("%w: %w", ErrRefused, err)
	}
	if command == Migrate {
		return p.migrate(ctx)
	}
	return p.serve(ctx)
}

// migrate applies the files of rqlite, then those of the trace store when one is set. On a fresh installation
// the owner chooses the store later, and the meter applies them then.
func (p *program) migrate(ctx context.Context) error {
	applied, err := migrate.RQLite(ctx, p.db, product, p.files)
	if err != nil {
		return err
	}
	logx.Event(ctx, "migrate.rqlite", logx.Count(len(applied)))
	if err := p.ensureStreams(ctx); err != nil {
		return err
	}

	ctx, stop := context.WithCancel(ctx)
	defer stop()
	trace := p.traceStore()
	if err := p.settings.Start(ctx, p.cache, p.queue); err != nil {
		return err
	}
	applied, err = trace.Apply(ctx)
	if errors.Is(err, migrate.ErrNoTraceStore) {
		logx.Event(ctx, "trace_store.not_set")
		return nil
	}
	if err != nil {
		return err
	}
	logx.Event(ctx, "migrate.clickhouse", logx.Count(len(applied)))
	return nil
}

// tablesReady tells whether the migrations are applied and, for a service that reads tables, whether rqlite
// answers. The gateway reads no table while it serves, so it goes on when rqlite has no leader.
func (p *program) tablesReady(ctx context.Context) bool {
	if p.service == "gateway" {
		return true
	}
	behind, err := migrate.Behind(ctx, p.db, product, p.files)
	if err != nil || behind {
		return false
	}
	p.migrated.Store(true)
	return p.db.Ping(ctx) == nil
}

// behind tells whether the trace store answers and lacks tables of this program. A store that is not set up or
// does not answer is not behind.
func (p *program) behind(ctx context.Context) bool {
	if p.traceBehind == nil || !p.traceBehind(ctx) {
		return false
	}
	logx.Event(ctx, "trace_store.behind")
	return true
}

func (p *program) ready(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, checkEvery)
	defer cancel()
	if p.catalogue != nil && p.catalogue.Current() == nil {
		return false
	}
	return p.settings.Ready() && p.tablesReady(ctx) && p.cache.Ping(ctx) == nil && p.queue.Ping(ctx) == nil &&
		!p.behind(ctx)
}

func drivers() *driver.Registry {
	return driver.NewRegistry(xlate.NewMessages(openai.New()), anthropic.New(), gemini.New(), xlate.NewMessages(minimax.New()))
}

func (p *program) modelSlugs() bool { return p.settings.Bool("huginn.names.model_slugs") }

// allowPrivate is the present value of odin.net.allow_private, and no until the settings are read.
func (p *program) allowPrivate() bool { return p.settings.Bool(settings.AllowPrivate) }

// catalog is the service `catalog`.
func (p *program) catalog() *catalog.Service {
	registry, rows := drivers(), store.SQL{DB: p.db, Tenant: p.tenant}
	publisher := &catalog.Publisher{Store: rows, Cache: p.cache, Drivers: registry, ModelSlugs: p.modelSlugs, Clock: clock.System{}}
	return &catalog.Service{Ledger: p.ledger(), Store: rows, Drivers: registry, Sealer: p.sealer, Queue: p.queue, Publish: publisher,
		Clock: clock.System{}, ModelSlugs: p.modelSlugs, AllowPrivate: p.allowPrivate}
}

// newInspector makes the routes of the catalog service that look at providers: health and the test call.
func (p *program) newInspector() *inspect.Service {
	// Without a cache there is no meter, and no test call is made.
	meter, _ := meterkeys.New(p.cache, clock.System{})
	return &inspect.Service{Store: store.SQL{DB: p.db, Tenant: p.tenant}, Drivers: drivers(), Sealer: p.sealer,
		Queue: p.queue, Meter: meter, Health: p.routeHealth(), Clock: clock.System{}, Tenant: p.tenant,
		AllowPrivate: p.allowPrivate,
		Zone:         func() (*time.Location, error) { return domain.Zone(p.settings.Text("huginn.meter.timezone")) }}
}

// router registers the routes of the service.
func (p *program) router() *authz.Router {
	rt := authz.NewRouter(authz.Deps{
		Limits:       httpx.Limits{Product: product, Cache: p.cache, Clock: clock.System{}, Proxies: p.proxies},
		BaseURL:      p.baseURL,
		InstallState: p.install.Phase,
		Verifier:     credential.NewVerifier(credential.Config{BaseURL: p.baseURL, Tenant: p.tenant}, p.cache, clock.System{}),
	})
	if p.service == "catalog" {
		p.inspector = p.newInspector()
		catalogue := p.catalog()
		catalogue.TryModel = p.inspector.TryGuard
		catalogue.Register(rt)
		p.inspector.Register(rt)
		// The gateway of the tries takes no calls. It runs for what a try of a model guard holds and records.
		p.trier = p.newGateway(&p.tried)
		(&pastcalls.Service{Catalog: catalogue, Drivers: catalogue.Drivers, Queue: p.queue, Clock: clock.System{},
			ModelSlugs: p.modelSlugs, BaseURL: p.baseURL, SagaOn: p.sagaOn, Models: p.trier.TrialModel, Cache: p.cache}).Register(rt)
		(&gateway.Tries{Gateway: p.trier, BaseURL: p.baseURL, Published: p.cache}).Register(rt)
	}
	if p.service == "meter" {
		p.newMeter().Register(rt)
	}
	if p.service == "jobs" {
		// A job takes the path of a call to its provider. Every copy of this service keeps the holds of the jobs
		// under one name, so that the holds of a copy that died are kept by the others.
		p.gateway = p.newGateway(&p.catalogue)
		p.gateway.ID = domain.PrefixGatewayCopy + "_jobs"
		p.jobs = p.newJobs()
		p.jobs.Gateway = p.gateway
		p.jobs.Register(rt)
	}
	if p.service == "gateway" {
		p.gateway = p.newGateway(&p.catalogue)
		p.gateway.Register(rt)
	}
	return rt
}

func (p *program) follower() *catalog.Follower {
	return &catalog.Follower{Cache: p.cache, Sealer: p.sealer, Drivers: drivers(), ModelSlugs: p.modelSlugs}
}

// newGateway makes the path of a call. The catalogue is read once serve has started the follower.
func (p *program) newGateway(from **catalog.Follower) *gateway.Gateway {
	// Without a cache there is no meter, and every call is refused.
	meter, _ := meterkeys.New(p.cache, clock.System{})
	return gateway.New(gateway.Config{
		Catalogue: func() *catalog.Index {
			if *from == nil {
				return nil
			}
			return (*from).Current()
		},
		Drivers: drivers(), Meter: meter, Queue: p.queue, Settings: p.settings, Clock: clock.System{}, Tenant: p.tenant,
		Users: credential.NewVerifier(credential.Config{BaseURL: p.baseURL, Tenant: p.tenant}, p.cache, clock.System{}).Published,
		ID:    p.id, AllowPrivate: p.allowPrivate, Health: p.routeHealth(),
		SagaEntry: p.cache, SagaOn: p.sagaOn, Cache: p.cache, Media: gateway.BlobMedia{Open: p.sagaStore},
	})
}

// newJobs makes the service `jobs`.
func (p *program) newJobs() *jobs.Service {
	number := func(name string) func() int64 { return func() int64 { return int64(p.settings.Int(name)) } }
	return &jobs.Service{DB: p.db, Cache: p.cache, Clock: clock.System{}, Tenant: p.tenant,
		KeepDays: number("huginn.files.keep_days"), MaxMB: number("huginn.files.max_mb"),
		MaxOpen:     number("huginn.files.max_open_uploads"),
		MaxTotalMB:  number("huginn.files.max_total_mb"),
		JobDays:     number("huginn.jobs.expire_days"),
		MaxResultMB: number("huginn.jobs.max_result_mb"),
		Objects: func(ctx context.Context) (jobs.Objects, error) {
			cfg, err := p.objectStore(ctx, product)
			if err != nil {
				return nil, err
			}
			return jobs.Open(cfg)
		}}
}

// routeHealth is what the gateway's copies share; without a cache there is nothing to share it in.
func (p *program) routeHealth() *routehealth.Store {
	if p.cache == nil {
		return nil
	}
	return routehealth.New(p.cache, "huginn")
}

// sagaStore opens Saga's part of the object store that the settings name now. The gateway writes only under
// <tenant>/saga/media/.
func (p *program) sagaStore(ctx context.Context) (*blob.Store, error) {
	cfg, err := p.objectStore(ctx, "saga")
	if err != nil {
		return nil, err
	}
	return blob.Open(cfg)
}

// objectStore is the object store that the settings name now, for one product's part of it.
func (p *program) objectStore(ctx context.Context, part string) (blob.Config, error) {
	const at = "odin.resource.object_store."
	secret, err := p.settings.Secret(ctx, at+"secret_key")
	if err != nil {
		return blob.Config{}, err
	}
	defer clear(secret)
	return blob.Config{Endpoint: p.settings.Text(at + "endpoint"), Region: p.settings.Text(at + "region"),
		Bucket: p.settings.Text(at + "bucket"), AccessKey: p.settings.Text(at + "access_key"), SecretKey: string(secret),
		VirtualHost: !p.settings.Bool(at + "path_style"), Tenant: p.tenant, Product: part}, nil
}

// newMeter makes the service `meter`. The trace store and the queue's connection are added by serve.
func (p *program) newMeter() *metering.Service {
	if p.meter != nil {
		return p.meter
	}
	keys, _ := meterkeys.New(p.cache, clock.System{})
	p.meter = &metering.Service{Ledger: p.ledger(), Answers: respcache.Store{Cache: p.cache}, Meter: keys, Catalog: p.catalog(), Queue: p.queue,
		Clock: clock.System{}, Tenant: p.tenant, Database: p.database(),
		Frames: &metering.Frames{DB: p.db, Tenant: p.tenant},
		Zone:   func() (*time.Location, error) { return domain.Zone(p.settings.Text("huginn.meter.timezone")) }}
	return p.meter
}

// public is what the port serves that the entry exposes. The body of every request has a time to arrive in.
func (p *program) public(rt *authz.Router) http.Handler {
	next := rt.Public()
	if p.service == "gateway" {
		next = gateway.APIKey(next)
	}
	return arrive.Within(arrive.Time, next)
}

// health adds the two health routes to the internal port.
func health(next http.Handler, ready func() bool) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", next)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	return mux
}

// serve answers on both ports until ctx ends, then drains.
func (p *program) serve(ctx context.Context) error {
	// Background work outlives ctx: it is stopped only after the running requests have ended.
	background, stopBackground := context.WithCancel(context.WithoutCancel(ctx))
	var work sync.WaitGroup
	defer func() {
		stopBackground()
		work.Wait()
	}()
	if err := p.settings.Start(background, p.cache, p.queue); err != nil {
		return err
	}
	prefix := "cpy"
	if p.service == "gateway" {
		prefix = domain.PrefixGatewayCopy
	}
	id := ids.New(prefix)
	p.id = id
	var ready, stopping atomic.Bool
	work.Go(func() {
		// An upgrade counts this copy only while it is ready.
		version.Report(background, p.cache, product, p.service, id, func() bool { return ready.Load() && !stopping.Load() })
	})

	check := func() {
		// Calls go through the gateway and jobs while the cache or the queue is down, or are refused by them with
		// their own code. So a copy that was ready once stays in the entry: every copy would leave at once.
		now := ready.Load() && p.service == "gateway" || p.ready(ctx) ||
			ready.Load() && p.service == "jobs" && p.tablesReady(ctx)
		if !ready.Swap(now) && now {
			logx.Event(ctx, "service.ready")
		}
	}
	rt := p.router()
	metrics := &httpx.Metrics{}
	// The meter writes to the trace store, so it keeps the store's tables. Its other work does not wait for them.
	if p.service == "meter" {
		trace := p.traceStore()
		metrics.Gauge("huginn_trace_store_ready", func() float64 {
			if trace.Ready() {
				return 1
			}
			return 0
		})
		work.Go(func() { trace.Keep(background) })
		p.traceBehind = trace.Behind
		m := p.newMeter()
		m.Trace = metering.Connect(p.settings, trace.Ready)
		nc, err := nats.Connect(p.queueURL, nats.MaxReconnects(-1), nats.ReconnectBufSize(-1))
		if err != nil {
			return err
		}
		defer nc.Close()
		if m.Stream, err = jetstream.New(nc); err != nil {
			return err
		}
		work.Go(func() { m.Run(background, p.queue) })
	}
	// Only these two tell the ledger of something, and need a folder for it.
	if p.service == "meter" || p.service == "catalog" {
		work.Go(func() { p.teller.Run(background) })
	}
	switch p.service {
	case "catalog":
		// Nothing is published before the tables are there.
		publisher := p.catalog().Publish
		work.Go(func() { publisher.Run(background) })
		work.Go(func() { p.inspector.Run(background) })
		p.tried = p.follower()
		work.Go(func() { p.tried.Run(background, p.queue) })
		work.Go(func() { p.trier.Run(background) })
	case "jobs":
		p.catalogue = p.follower()
		work.Go(func() { p.catalogue.Run(background, p.queue) })
		work.Go(func() { p.gateway.Run(background) })
		work.Go(func() { p.jobs.Run(background) })
		work.Go(func() {
			for background.Err() == nil {
				_ = p.queue.Consume(background, "EVENTS", "huginn-jobs-cleanup",
					[]string{"odin.heimdall.user.deleted", "odin.heimdall.key.revoked"}, p.jobs.Deleted)
				select {
				case <-background.Done():
				case <-time.After(5 * time.Second):
				}
			}
		})
	case "gateway":
		p.catalogue = p.follower()
		work.Go(func() { p.catalogue.Run(background, p.queue) })
		work.Go(func() { p.gateway.Run(background) })
	}
	if p.gateway != nil {
		metrics.Gauge("huginn_trace_dropped_total", func() float64 { return float64(p.gateway.Dropped()) })
		metrics.Gauge("huginn_records_waiting", func() float64 { return float64(p.gateway.Waiting()) })
		metrics.Gauge("huginn_records_lost_total", func() float64 { return float64(p.gateway.Lost()) })
	}
	internal := http.NewServeMux()
	internal.Handle("/", metrics.Count(rt.Internal()))
	internal.Handle("GET /metrics", metrics)
	failed := make(chan error, 2)
	var servers []*http.Server
	defer func() {
		for _, s := range servers {
			_ = s.Close()
		}
	}()
	// Runs before the servers are closed when one of them failed: every running call is ended and settled.
	gatewayStopped := false
	if p.gateway != nil {
		defer func() {
			if !gatewayStopped {
				now, cancel := context.WithCancel(context.WithoutCancel(ctx))
				cancel()
				p.gateway.Stop(now, settleIn)
			}
		}()
	}
	listen := func(address string, h http.Handler) error {
		l, err := net.Listen("tcp", address)
		if err != nil {
			return err
		}
		s := newServer(h)
		servers = append(servers, s)
		work.Go(func() {
			if err := s.Serve(l); !errors.Is(err, http.ErrServerClosed) {
				failed <- err
			}
		})
		return nil
	}
	if err := listen(p.httpAddr, metrics.Count(p.public(rt))); err != nil {
		return err
	}
	if err := listen(p.internalAddr, health(internal, func() bool { return ready.Load() && !stopping.Load() })); err != nil {
		return err
	}

	tick := time.NewTicker(checkEvery)
	defer tick.Stop()
	for check(); ctx.Err() == nil; {
		select {
		case <-tick.C:
			check()
		case err := <-failed:
			return err
		case <-ctx.Done():
		}
	}

	stopping.Store(true)
	<-time.After(drainFor) // the entry stops sending requests here once /readyz fails
	end, cancel := context.WithTimeout(background, finishIn)
	defer cancel()
	ended := make([]error, len(servers))
	var closing sync.WaitGroup
	for i, s := range servers {
		closing.Go(func() { ended[i] = s.Shutdown(end) })
	}
	if p.gateway != nil {
		gatewayStopped = true
		closing.Go(func() {
			calls, cancel := context.WithTimeout(background, callsIn-drainFor)
			defer cancel()
			p.gateway.Stop(calls, settleIn)
		})
	}
	closing.Wait()
	// The tries have ended with their requests: what they spent is sent before the service goes.
	if p.trier != nil {
		now, stop := context.WithCancel(background)
		stop()
		p.trier.Stop(now, settleIn)
	}
	return errors.Join(ended...)
}

// idleFor is how long a connection waits for its next request: longer than the entry in front keeps one.
var idleFor = 2 * time.Minute // a test makes it short

// newServer is what listens: a request's head is bounded in time, and so is a connection with no request on it.
// A body has its own time (arrive.Within).
func newServer(h http.Handler) *http.Server {
	return &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: idleFor}
}
