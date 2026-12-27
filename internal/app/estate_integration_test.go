//go:build integration

package app

// An installation of real programs, built with the race detector, each reaching every store through a door of
// this test, so that a store can be taken away from them and given back while the shared stack stays as it is.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/sealer"
	"github.com/iRavenIO/odin/pkg/testkit"

	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/driver/fake"
	"github.com/iRavenIO/huginn/internal/meterkeys"
)

// outlet is the door to one store or provider. Cut, it ends every connection and takes no new one; stalled, it
// keeps the connections and passes nothing on.
type outlet struct {
	address, behind string
	l               net.Listener
	mu              sync.Mutex
	moved           *sync.Cond
	cut, stalled    bool
	open            map[net.Conn]bool
	// say changes what the far side answers.
	say func([]byte) []byte
}

func newOutlet(t *testing.T, behind string) *outlet { return newOutletOn(t, "127.0.0.1", behind) }

func newOutletOn(t *testing.T, ip, behind string) *outlet {
	t.Helper()
	o := &outlet{behind: behind, open: map[net.Conn]bool{}}
	o.moved = sync.NewCond(&o.mu)
	o.listen(t, net.JoinHostPort(ip, "0"))
	t.Cleanup(o.Refuse)
	return o
}

func (o *outlet) listen(t *testing.T, address string) {
	t.Helper()
	l, err := net.Listen("tcp", address)
	require.NoError(t, err)
	o.address, o.l = l.Addr().String(), l
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			go o.serve(in)
		}
	}()
}

// Refuse takes no connection at all, as a host does where nothing listens. Reopen undoes it.
func (o *outlet) Refuse() {
	_ = o.l.Close()
	o.Cut()
}

func (o *outlet) Reopen(t *testing.T) {
	o.Mend()
	o.listen(t, o.address)
}

func (o *outlet) serve(in net.Conn) {
	out, err := net.Dial("tcp", o.behind)
	if err != nil {
		_ = in.Close()
		return
	}
	o.mu.Lock()
	if o.cut {
		o.mu.Unlock()
		_, _ = in.Close(), out.Close()
		return
	}
	o.open[in], o.open[out] = true, true
	o.mu.Unlock()
	pass := func(to, from net.Conn, change func([]byte) []byte) {
		b := make([]byte, 32<<10)
		for {
			n, err := from.Read(b)
			o.mu.Lock()
			for o.stalled && !o.cut {
				o.moved.Wait()
			}
			o.mu.Unlock()
			if n > 0 {
				data := b[:n]
				if change != nil {
					data = change(data)
				}
				if _, werr := to.Write(data); werr != nil {
					break
				}
			}
			if err != nil {
				break
			}
		}
		_, _ = to.Close(), from.Close()
	}
	go pass(out, in, nil)
	pass(in, out, o.say)
}

func (o *outlet) Cut() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.cut = true
	for c := range o.open {
		_ = c.Close()
	}
	clear(o.open)
	o.moved.Broadcast()
}

func (o *outlet) Stall() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.stalled = true
}

func (o *outlet) Mend() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.cut, o.stalled = false, false
	o.moved.Broadcast()
}

// doors are the doors to the nodes of one store.
type doors []*outlet

func (d doors) Cut() {
	for _, o := range d {
		o.Cut()
	}
}

func (d doors) Mend() {
	for _, o := range d {
		o.Mend()
	}
}

// lanAddress is an address of this machine that is not loopback: a program dials no loopback address.
func lanAddress(t *testing.T) string {
	t.Helper()
	all, err := net.InterfaceAddrs()
	require.NoError(t, err)
	for _, a := range all {
		if n, ok := a.(*net.IPNet); ok && n.IP.To4() != nil && n.IP.IsPrivate() {
			return n.IP.String()
		}
	}
	require.FailNow(t, "this machine has no private network address, which a fake provider needs")
	return ""
}

func fakeOnLAN(t *testing.T, ip string) *fake.Server {
	t.Helper()
	l, err := net.Listen("tcp", ip+":0")
	require.NoError(t, err)
	s := fake.NewServerOn(l)
	t.Cleanup(s.Close)
	return s
}

type estate struct {
	*setup
	t      *testing.T
	issuer *testkit.Issuer
	// The doors to the stores.
	cache, queue, keys, objects, trace *outlet
	rqlite                             doors
	// The providers: chat is behind a door of its own, spare and film are not.
	chat, spare, film *fake.Server
	chatDoor          *outlet
	owner, key        string
	providers         []string
	meter             *meterkeys.Meter
}

// namingItself changes where a cluster of one cache node says that it is: a client goes there, past the door.
func namingItself(t *testing.T, node, door string) func([]byte) []byte {
	t.Helper()
	u, err := url.Parse(node)
	require.NoError(t, err)
	slot := func(address string) []byte {
		host, port, err := net.SplitHostPort(address)
		require.NoError(t, err)
		return []byte("$" + strconv.Itoa(len(host)) + "\r\n" + host + "\r\n:" + port + "\r\n")
	}
	// The client asks by CLUSTER SHARDS, or by CLUSTER SLOTS where that is not known.
	shard := func(address string) []byte {
		_, port, err := net.SplitHostPort(address)
		require.NoError(t, err)
		return []byte("port\r\n:" + port + "\r\n")
	}
	from, to, fromShard, toShard := slot(u.Host), slot(door), shard(u.Host), shard(door)
	return func(b []byte) []byte { return bytes.ReplaceAll(bytes.ReplaceAll(b, from, to), fromShard, toShard) }
}

// through replaces the host of an address of the stack with a door to it.
func through(t *testing.T, address string) (string, *outlet) {
	t.Helper()
	u, err := url.Parse(address)
	require.NoError(t, err)
	o := newOutlet(t, u.Host)
	u.Host = o.address
	return u.String(), o
}

func newEstate(t *testing.T) *estate {
	t.Helper()
	s := prepare(t)
	ip := lanAddress(t)
	e := &estate{setup: s, t: t, issuer: testkit.NewIssuer(t, s.store, clock.System{}),
		chat: fakeOnLAN(t, ip), spare: fakeOnLAN(t, ip), film: fakeOnLAN(t, ip)}
	e.chatDoor = newOutletOn(t, ip, strings.TrimPrefix(e.chat.URL, "http://"))

	setEntry(t, s.store, cache.Key("odin", "install"),
		map[string]any{"v": 1, "state": "installed", "version": "0.0.0", "upgrading_to": "", "tenant": e.issuer.Tenant})
	q, err := queue.Open(s.stack.Var("ODIN_QUEUE_URL"), e.issuer.Tenant)
	require.NoError(t, err)
	t.Cleanup(q.Close)
	require.NoError(t, q.EnsureStreams(t.Context()))
	env := []string{"ODIN_TENANT_ID=" + e.issuer.Tenant, "ODIN_BASE_URL=" + e.issuer.Base}
	// Every node of rqlite has a door of its own.
	var nodes []string
	for _, node := range strings.Split(s.stack.Var("ODIN_HUGINN_DB_URL"), ",") {
		address, o := through(t, node)
		e.rqlite, nodes = append(e.rqlite, o), append(nodes, address)
	}
	env = append(env, "ODIN_HUGINN_DB_URL="+strings.Join(nodes, ","))
	for name, to := range map[string]**outlet{"ODIN_CACHE_URL": &e.cache,
		"ODIN_QUEUE_URL": &e.queue, "ODIN_KEYSERVICE_URL": &e.keys} {
		address, o := through(t, s.stack.Var(name))
		*to = o
		env = append(env, name+"="+address)
	}
	e.cache.say = namingItself(t, s.stack.Var("ODIN_CACHE_URL"), e.cache.address)
	e.trace = newOutlet(t, s.stack.Var("DEV_TRACE_STORE_NATIVE"))
	objects, o := through(t, s.stack.Var("DEV_OBJECT_STORE_ENDPOINT"))
	e.objects = o
	s.env = append(s.env, env...)
	e.settings(objects)
	s.migrate(t)

	e.owner = e.issuer.Token(t, map[string]any{"role": "owner", "exp": time.Now().Add(time.Hour).Unix()})
	e.key = e.issuer.Key(t, "huginn.call", "huginn.jobs.write", "huginn.jobs.read")
	t.Cleanup(func() { assert.NoError(t, s.store.Del(context.Background(), testkit.KeyEntry(e.key))) })
	e.meter, err = meterkeys.New(s.store, clock.System{})
	require.NoError(t, err)
	return e
}

// settings stands in for Odin's config service.
func (e *estate) settings(objects string) {
	t := e.t
	t.Helper()
	seal, err := sealer.OpenWithTokenFile(e.stack.Var("ODIN_KEYSERVICE_URL"), e.token, e.stack.Name())
	require.NoError(t, err)
	values := map[string]any{}
	set := func(name string, v any) { values[name] = map[string]any{"value": v, "version": 1} }
	secret := func(name, variable string) {
		sealed, err := seal.Seal(context.Background(), "odin-huginn-settings", []byte(e.stack.Var(variable)), "settings/"+name)
		require.NoError(t, err)
		set(name, map[string]string{"sealed": sealed})
	}
	set("odin.net.allow_private", true)
	const trace, store = "odin.resource.trace_store.", "odin.resource.object_store."
	set(trace+"endpoint", e.trace.address)
	set(trace+"user", e.stack.Var("DEV_TRACE_STORE_USER"))
	set(trace+"secure", false)
	secret(trace+"password", "DEV_TRACE_STORE_PASSWORD")
	set(store+"endpoint", objects)
	set(store+"region", e.stack.Var("DEV_OBJECT_STORE_REGION"))
	set(store+"bucket", e.stack.Var("DEV_OBJECT_STORE_BUCKET"))
	set(store+"access_key", e.stack.Var("DEV_OBJECT_STORE_ACCESS_KEY"))
	set(store+"path_style", true)
	secret(store+"secret_key", "DEV_OBJECT_STORE_SECRET_KEY")
	setEntry(t, e.store, cache.Key("odin", "settings", "huginn"), map[string]any{"v": 1, "values": values})
}

// proc is one running program. What it writes is kept, and a test waits for a line of it.
type proc struct {
	t                *testing.T
	name             string
	cmd              *exec.Cmd
	public, internal string
	mu               sync.Mutex
	more             *sync.Cond
	log              strings.Builder
	ended            bool
	drained          chan struct{}
}

// begin starts a service and does not wait for it.
func (e *estate) begin(service string) *proc {
	t := e.t
	t.Helper()
	p := &proc{t: t, name: service, cmd: exec.Command(e.program, service), public: freeAddress(t),
		internal: freeAddress(t), drained: make(chan struct{})}
	p.more = sync.NewCond(&p.mu)
	p.cmd.Env = append(append([]string{}, e.env...), "ODIN_HTTP_ADDR="+p.public, "ODIN_INTERNAL_ADDR="+p.internal)
	out, err := p.cmd.StdoutPipe()
	require.NoError(t, err)
	p.cmd.Stderr = p.cmd.Stdout
	require.NoError(t, p.cmd.Start())
	go func() {
		lines := bufio.NewScanner(out)
		lines.Buffer(make([]byte, 1<<20), 1<<20)
		for lines.Scan() {
			p.mu.Lock()
			p.log.WriteString(lines.Text() + "\n")
			p.more.Broadcast()
			p.mu.Unlock()
		}
		p.mu.Lock()
		p.ended = true
		p.more.Broadcast()
		p.mu.Unlock()
		close(p.drained)
	}()
	t.Cleanup(func() {
		_ = p.cmd.Process.Kill()
		<-p.drained
		_ = p.cmd.Wait()
		if t.Failed() {
			t.Logf("%s:\n%s", p.name, p.text())
		}
		assert.NotContains(t, p.text(), "DATA RACE", p.name)
	})
	return p
}

// run starts a service and waits until it says that it is ready.
func (e *estate) run(service string) *proc {
	p := e.begin(service)
	p.wait(`"service.ready"`)
	return p
}

func (p *proc) text() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.log.String()
}

// wait returns when the log holds the words. It fails when the program ends without them.
func (p *proc) wait(words string) {
	p.t.Helper()
	p.mu.Lock()
	for !strings.Contains(p.log.String(), words) && !p.ended {
		p.more.Wait()
	}
	found, log := strings.Contains(p.log.String(), words), p.log.String()
	p.mu.Unlock()
	require.True(p.t, found, "%s ended without %s:\n%s", p.name, words, log)
}

// stop ends the program by SIGTERM: it must exit with 0.
func (p *proc) stop() string {
	p.t.Helper()
	require.NoError(p.t, p.cmd.Process.Signal(syscall.SIGTERM))
	<-p.drained
	require.NoError(p.t, p.cmd.Wait(), "%s:\n%s", p.name, p.text())
	return p.text()
}

// until waits for something that no log tells. The run's own time limit is the only one; it gives up a minute
// before, because a run that is killed leaves its tables in the stack.
func until(t *testing.T, ok func() bool) {
	t.Helper()
	end, limited := t.Deadline()
	for !ok() {
		if limited && time.Until(end) < time.Minute {
			require.FailNow(t, "the run's time ends while the test waits")
		}
		select {
		case <-t.Context().Done():
			require.FailNow(t, "the test ended while it waited")
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// send calls a route of a program. A status of 0 says that no answer came.
func send(token, method, address, path, body string) (int, map[string]any) {
	r, err := http.NewRequest(method, "http://"+address+path, strings.NewReader(body))
	if err != nil {
		return 0, nil
	}
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		return 0, nil
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil
	}
	var out map[string]any
	_ = json.Unmarshal(b, &out)
	return resp.StatusCode, out
}

// made creates something through a route and answers its id.
func (e *estate) made(at *proc, path, body string) string {
	e.t.Helper()
	status, out := send(e.owner, "POST", at.public, admin+path, body)
	require.Equal(e.t, 201, status, "%s %v", path, out)
	s, _ := out["id"].(string)
	return s
}

// catalogued writes a chat with two routes and a video, through the panel's own routes, and waits until it is
// published.
func (e *estate) catalogued(c *proc) {
	t := e.t
	t.Helper()
	provider := func(name, driver, address string) string {
		return e.made(c, "providers", `{"driver":"`+driver+`","name":"`+name+`","base_url":"`+address+`","secret":"sk-`+name+`","budget_credits":1000000000,"budget_window":"month"}`)
	}
	alpha := provider("alpha", "openai", "http://"+e.chatDoor.address)
	beta := provider("beta", "openai", e.spare.URL)
	film := provider("film", "minimax", e.film.URL+"/v1")
	e.providers = []string{alpha, beta, film}
	chat := e.made(c, "models", `{"slug":"chat-model","doors":["openai_chat"],"context_tokens":100000,"output_tokens":100,"policy":"priority"}`)
	video := e.made(c, "models", `{"slug":"video-model","doors":["native"],"context_tokens":1000,"output_tokens":100}`)
	price := func(provider, upstream, unit string, credits int) {
		e.made(c, "prices", `{"provider_id":"`+provider+`","upstream_model":"`+upstream+`","unit":"`+unit+`","credits":`+
			strconv.Itoa(credits)+`,"per":1}`)
	}
	for i, p := range []string{alpha, beta} {
		e.made(c, "routes", `{"model_id":"`+chat+`","provider_id":"`+p+`","upstream_model":"up-chat","priority":`+strconv.Itoa(i+1)+`}`)
		price(p, "up-chat", "input_token", 1)
		price(p, "up-chat", "output_token", 2)
	}
	e.made(c, "routes", `{"model_id":"`+video+`","provider_id":"`+film+`","upstream_model":"MiniMax-H3"}`)
	price(film, "MiniMax-H3", "video_second", 100)
	e.made(c, "names", `{"name":"chat","models":[{"model":"`+chat+`"}]}`)
	e.made(c, "names", `{"name":"clip","models":[{"model":"`+video+`"}]}`)
	e.published("clip")
}

// published waits until the catalogue in the cache holds the words.
func (e *estate) published(words string) {
	e.t.Helper()
	until(e.t, func() bool {
		doc, _, err := e.store.Get(context.Background(), catalog.Key)
		require.NoError(e.t, err)
		return strings.Contains(doc, words)
	})
}

const (
	chatCall = `{"model":"chat","messages":[{"role":"user","content":"hello"}]}`
	chatPath = "/huginn/v1/chat/completions"
	clipJob  = `{"name":"clip","kind":"video","body":{"content":[{"type":"text","text":"a boat"}],"resolution":"768P","duration":5,"ratio":"16:9"}}`
	// The fake's plain answer is 1 token in at 1 and 1 out at 2; the clip is 5 seconds at 100.
	chatCost, clipCost = 3, 500
)

func (e *estate) call(g *proc) (int, any) {
	status, out := send(e.key, "POST", g.public, chatPath, chatCall)
	return status, errorOf(out)
}

func errorOf(out map[string]any) any {
	if x, ok := out["error"].(map[string]any); ok {
		return x["code"]
	}
	return nil
}

// served waits until the gateway serves a call, and counts the calls that were answered as good.
func (e *estate) served(g *proc) {
	e.t.Helper()
	until(e.t, func() bool { status, _ := e.call(g); return status == 200 })
}

// each is the counter of each provider's budget.
func (e *estate) each() (out []meterkeys.Amounts) {
	for _, id := range e.providers {
		one := *e
		one.providers = []string{id}
		out = append(out, one.counted())
	}
	return out
}

// counted is what the providers' budgets of the month hold together: every call and job is counted in one.
func (e *estate) counted() meterkeys.Amounts {
	t := e.t
	t.Helper()
	var sum meterkeys.Amounts
	for _, id := range e.providers {
		budget := &meterkeys.Budget{Window: "month", Limit: 1000000000}
		cells, err := meterkeys.Cells(meterkeys.Catalogue{Zone: time.UTC, Providers: map[string]*meterkeys.Budget{id: budget}},
			meterkeys.Caller{Key: "key_x"}, id, time.Now())
		require.NoError(t, err)
		require.Len(t, cells, 1)
		a, err := e.meter.State(context.Background(), cells)
		require.NoError(t, err)
		sum.Settled, sum.Held = sum.Settled+a[0].Settled, sum.Held+a[0].Held
	}
	return sum
}

// recorded is the records of usage in the trace store: how many, and their credits.
func (e *estate) recorded() (int, int64) {
	rows := traced(e.t, e.setup.trace, "SELECT toString(count()), toString(sum(credits)) FROM huginn.usage FINAL")
	n, err := strconv.Atoi(rows[0][0])
	require.NoError(e.t, err)
	sum, err := strconv.ParseInt(rows[0][1], 10, 64)
	require.NoError(e.t, err)
	return n, sum
}

// balanced waits until everything is counted once: nothing held, the counter and the records alike.
func (e *estate) balanced(records int, credits int64) {
	e.t.Helper()
	until(e.t, func() bool { n, _ := e.recorded(); return n >= records })
	until(e.t, func() bool { return e.counted().Held == 0 })
	n, sum := e.recorded()
	if n != records || sum != credits || e.counted().Settled != credits {
		e.t.Log(traced(e.t, e.setup.trace, "SELECT concat(call, ' ', door, ' ', status, ' ', error_code, ' tries ', toString(tries), ' estimated ', toString(estimated)), "+
			"concat(provider, ' credits ', toString(credits)) FROM huginn.usage FINAL ORDER BY at"))
		e.t.Log("alpha, beta, film", e.providers, e.each())
	}
	require.Equal(e.t, records, n, "records")
	require.Equal(e.t, credits, sum, "credits of the records")
	require.Equal(e.t, meterkeys.Amounts{Settled: credits}, e.counted(), "the counter")
}
