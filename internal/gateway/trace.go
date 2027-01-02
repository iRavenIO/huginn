package gateway

import (
	"cmp"
	"context"
	"encoding/json"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/detect"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"

	"github.com/iRavenIO/huginn/internal/guards"
	"github.com/iRavenIO/huginn/internal/rules"
)

// The trace of a call is sent to Saga after the call is settled. It is never on
// the path of the call: whatever goes wrong, it is dropped and counted.
const (
	// TraceSubject is the command that carries one span to Saga.
	TraceSubject = "odin.cmd.saga.trace"
	// traceFor is the whole time of one trace, and storeFor that of its files, so that a store that does not
	// answer leaves time to publish the record.
	traceFor = 30 * time.Second
	storeFor = 20 * time.Second
	// maxTraces are under way at once in one copy. maxHeld bounds the bodies and answers held for traces, of
	// calls still running and of traces under way, and maxOutput those of one answer.
	maxTraces = 256
	maxHeld   = 256 << 20
	maxOutput = 96 << 20
	// A caller, by its user and by its key, has at most one part in callerShare of maxHeld and of maxTraces, so
	// that four of them fit and one cannot take the content of all others. A trace with no room for its content
	// goes with its facts: maxFacts of those are under way at once, small ones, and only past that is one dropped.
	callerShare = 4
	maxFacts    = 1024
	// maxRecord is under the largest message the queue takes (1 MiB unless the server is told otherwise), with
	// room for the envelope.
	maxRecord = 1<<20 - 16<<10
	// cutMargin is what is sent past saga.content.max_kb of a side. Saga drops the last 4 KB of a side that
	// was cut before it got it.
	cutMargin = 4 << 10
)

// The three levels of what is kept of a call, the least first.
const (
	levelOff     = "off"
	levelFacts   = "facts"
	levelContent = "content"
)

var levels = []string{levelOff, levelFacts, levelContent}

// level is Huginn's copy of the function by which Saga decides it. When in doubt there is no content: an
// empty or unknown value never gives more than facts. A header only lowers.
func level(base string, perName map[string]string, name, header string) string {
	known := slices.Contains(levels, base)
	out := levelFacts
	if known {
		out = base
	}
	if v, ok := perName[name]; ok {
		if !slices.Contains(levels, v) {
			v = levelFacts
		}
		// Without a base level that can be read, a name may lower but not raise.
		if !known {
			v = lower(v, out)
		}
		out = v
	}
	if header != "" {
		if !slices.Contains(levels, header) {
			header = levelFacts
		}
		out = lower(out, header)
	}
	return out
}

func lower(a, b string) string { return levels[min(slices.Index(levels, a), slices.Index(levels, b))] }

// kept is what Saga's settings say. The zero level is facts.
type kept struct {
	// off: the installation has no Saga, whatever its settings say.
	off   bool
	base  string
	names map[string]string
	maxKB int
	maxMB int
}

func nothingRead() kept { return kept{maxKB: 256, maxMB: 64} }

// level is what is kept of a call of this name.
func (k kept) level(name, header string) string {
	if k.off {
		return levelOff
	}
	return level(k.base, k.names, name, header)
}

// SettingsEntry reads the published entry of another product. cache.Client is one.
type SettingsEntry interface {
	Get(ctx context.Context, key string) (string, bool, error)
}

// readKept reads Saga's published settings entry. Huginn declares nothing in Saga's name and writes nothing
// there. An entry or a value that cannot be read gives facts, never content.
func readKept(ctx context.Context, store SettingsEntry) kept {
	out := nothingRead()
	if store == nil {
		return out
	}
	ctx, cancel := context.WithTimeout(ctx, cacheLimit)
	defer cancel()
	raw, found, err := store.Get(ctx, cache.Key("odin", "settings", "saga"))
	var entry struct {
		V      int `json:"v"`
		Values map[string]struct {
			Value json.RawMessage `json:"value"`
		} `json:"values"`
	}
	if err != nil || !found || json.Unmarshal([]byte(raw), &entry) != nil || entry.V != 1 {
		return out
	}
	read := func(name string, into any) bool {
		v, ok := entry.Values[name]
		return !ok || json.Unmarshal(v.Value, into) == nil
	}
	var base string
	var list []string
	kb, mb := out.maxKB, out.maxMB
	if !read("saga.content.max_kb", &kb) || kb < 16 || kb > 4096 || !read("saga.media.max_mb", &mb) || mb < 1 || mb > 1024 {
		return out
	}
	out.maxKB, out.maxMB = kb, mb
	if !read("saga.capture", &base) || !read("saga.capture.names", &list) {
		return out
	}
	names := map[string]string{}
	for _, e := range list {
		i := strings.LastIndexByte(e, '=')
		if i < 1 {
			return out
		}
		if old, twice := names[e[:i]]; twice && old != e[i+1:] {
			return out
		}
		names[e[:i]] = e[i+1:]
	}
	out.base, out.names = base, names
	return out
}

// refresh takes over whether there is a Saga, and what its settings say now.
func (g *Gateway) refresh(ctx context.Context) {
	k := readKept(ctx, g.SagaEntry)
	k.off = !g.sagaOn(ctx)
	g.saga.Store(&k)
}

// sagaOn is the last answer that was had. Until the first one there is no Saga.
func (g *Gateway) sagaOn(ctx context.Context) bool {
	if g.SagaOn == nil {
		return true
	}
	ctx, cancel := context.WithTimeout(ctx, cacheLimit)
	defer cancel()
	on, err := g.SagaOn(ctx)
	if err != nil {
		return !g.kept().off
	}
	return on
}

func (g *Gateway) kept() kept {
	if k := g.saga.Load(); k != nil {
		return *k
	}
	k := nothingRead()
	k.off = g.SagaOn != nil
	return k
}

// Dropped is how many traces were given up.
func (g *Gateway) Dropped() int64 { return g.dropped.Load() }

func (g *Gateway) drop(why logx.Word) {
	g.dropped.Add(1)
	logx.Event(context.Background(), "trace.dropped", logx.ErrorKind(why))
}

// share is what one user or one key holds for traces.
type share struct {
	bytes  int64
	places int
}

// owners are whom the room a call takes is counted against.
func (c *call) owners() []string {
	var out []string
	if c.caller.User != "" {
		out = append(out, "user:"+c.caller.User)
	}
	if c.caller.Key != "" {
		out = append(out, "key:"+c.caller.Key)
	}
	return out
}

// room takes n bytes and so many places for the content of a trace, if the copy has them and each owner's share
// does. It never waits. The caller holds g.mu.
func (g *Gateway) room(owners []string, n int64, places int) bool {
	if n > g.maxHeld-g.held || g.traces+places > g.maxTraces {
		return false
	}
	for _, o := range owners {
		s := g.shares[o]
		if s.bytes+n > g.maxHeld/callerShare || s.places+places > max(g.maxTraces/callerShare, 1) {
			return false
		}
	}
	g.give(owners, n, places)
	return true
}

// give adds to what is held; with negative numbers it gives back. The caller holds g.mu.
func (g *Gateway) give(owners []string, n int64, places int) {
	g.held += n
	g.traces += places
	for _, o := range owners {
		s := g.shares[o]
		s.bytes, s.places = s.bytes+n, s.places+places
		if s == (share{}) {
			delete(g.shares, o)
		} else {
			g.shares[o] = s
		}
	}
}

// holdBytes takes room for what a trace keeps in memory.
func (g *Gateway) holdBytes(owners []string, n int) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.room(owners, int64(n), 0)
}

func (g *Gateway) releaseBytes(owners []string, n int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.give(owners, -int64(n), 0)
}

// tracing is what one call gathers for its trace.
type tracing struct {
	level  string // "" until the call has a hold
	header string
	// out is the answer as it was sent, only at the level content.
	out    []byte
	outCut bool
	lost   bool // there was no room for it
	// encoded: the provider compressed its answer although it was asked not to. Nothing of it is content, since
	// no mask could read it.
	encoded bool
	tries   []traceTry
	// guards are those that found something, never with what they found.
	guards []guards.Fired
	// settled says that the call was settled, so that it has a trace.
	settled bool
	held    int64 // by the call's hold
}

type traceTry struct {
	Model    string `json:"model"`
	Provider string `json:"provider"`
	Route    string `json:"route"`
	Status   int    `json:"status"`
	Error    string `json:"error"`
	Ms       int64  `json:"ms"`
}

// watch decides the level once the call has a hold.
func (c *call) watch() {
	k := c.g.kept()
	c.tr.header = c.r.Header.Get("Odin-Trace")
	c.tr.level = k.level(c.found.Name, c.tr.header)
}

// sent keeps a copy of what reached the caller.
func (c *call) sent(b []byte) {
	if c.tr.level != levelContent || c.tr.lost || c.tr.encoded || len(b) == 0 {
		return
	}
	if room := c.g.maxOutput - len(c.tr.out); len(b) > room {
		b, c.tr.outCut = b[:max(room, 0)], true
	}
	if !c.g.holdBytes(c.owners(), len(b)) {
		c.g.releaseBytes(c.owners(), len(c.tr.out))
		c.tr.out, c.tr.lost = nil, true
		return
	}
	c.tr.out = append(c.tr.out, b...)
}

// traceRecord is one span as Saga reads it.
type traceRecord struct {
	Tenant        string            `json:"tenant"`
	Trace         string            `json:"trace"`
	Span          string            `json:"span"`
	Parent        string            `json:"parent"`
	Session       string            `json:"session"`
	Kind          string            `json:"kind"`
	Name          string            `json:"name"`
	Source        string            `json:"source"`
	At            time.Time         `json:"at"`
	Ms            uint32            `json:"ms"`
	FirstMs       uint32            `json:"first_ms"`
	Status        string            `json:"status"`
	Code          string            `json:"code"`
	User          string            `json:"user"`
	Groups        []string          `json:"groups"`
	Key           string            `json:"key"`
	Client        string            `json:"client"`
	Caller        string            `json:"caller"`
	ModelName     string            `json:"model_name"`
	Model         string            `json:"model"`
	Provider      string            `json:"provider"`
	Route         string            `json:"route"`
	Door          string            `json:"door"`
	Rule          string            `json:"rule"`
	Policy        string            `json:"policy"`
	Cached        bool              `json:"cached"`
	Stream        bool              `json:"stream"`
	Tries         []traceTry        `json:"tries"`
	Guards        []any             `json:"guards"`
	PromptName    string            `json:"prompt_name"`
	PromptVersion uint32            `json:"prompt_version"`
	Usage         traceUsage        `json:"usage"`
	Credits       uint64            `json:"credits"`
	GuardCredits  uint64            `json:"guard_credits"`
	Tags          map[string]string `json:"tags"`
	Meta          map[string]string `json:"meta"`
	// HeldCredits is what the call's ceilings held for it. Ceiling is the cell that refused: what kind of
	// subject and which window, and no id. Withheld says that the question was not sent, because the call was
	// refused, and StandsFor how many refused calls one such trace is for.
	HeldCredits uint64        `json:"held_credits,omitempty"`
	Ceiling     *traceCeiling `json:"ceiling,omitempty"`
	Withheld    bool          `json:"withheld,omitempty"`
	StandsFor   uint32        `json:"stands_for,omitempty"`
	Input       string        `json:"input,omitempty"`
	Output      string        `json:"output,omitempty"`
	Media       []string      `json:"media,omitempty"`
	Cut         []string      `json:"cut,omitempty"`
}

type traceCeiling struct {
	Kind   string `json:"kind"`
	Window string `json:"window"`
}

type traceUsage struct {
	InputToken       uint64  `json:"input_token"`
	CachedInputToken uint64  `json:"cached_input_token"`
	CacheWriteToken  uint64  `json:"cache_write_token"`
	OutputToken      uint64  `json:"output_token"`
	ReasoningToken   uint64  `json:"reasoning_token"`
	Image            uint32  `json:"image"`
	AudioSecond      float32 `json:"audio_second"`
	VideoSecond      float32 `json:"video_second"`
	Character        uint64  `json:"character"`
	Request          uint32  `json:"request"`
}

// traceJob is all a trace needs, so that it holds nothing of the call, its request or its writer.
type traceJob struct {
	rec           traceRecord
	actor         queue.Actor
	level, header string
	in, out       []byte
	inType        string
	outType       string
	outCut        bool
	encoded       bool
	// noRoom: the content was given up for lack of memory or of a place.
	noRoom bool
	// place says that the trace has one of the places for content, and held what it holds, counted for owners.
	place  bool
	held   int
	owners []string
	// secrets are taken out of everything that is sent; addresses out of an answer that is an error.
	secrets, addresses []string
}

var (
	traceID = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,64}$`)
)

// traceparent is the header of the W3C Trace Context. A version later than 00 may have more parts after these four.
var traceparent = regexp.MustCompile(`^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}(-.*)?$`)

// standard gives the trace and the parent of a request that has the standard header and none of Odin's own two for them.
// A header that does not have its form says nothing, and the call goes on.
func standard(h http.Header) (trace, parent string) {
	given := h.Values("traceparent")
	if len(h.Values("Odin-Trace-Id")) > 0 || len(h.Values("Odin-Parent-Id")) > 0 || len(given) != 1 {
		return "", ""
	}
	m := traceparent.FindStringSubmatch(given[0])
	if m == nil || m[1] == "ff" || m[1] == "00" && m[4] != "" || strings.Trim(m[2], "0") == "" || strings.Trim(m[3], "0") == "" {
		return "", ""
	}
	return m[2], m[3]
}

func firedGuards(list []guards.Fired) []any {
	out := []any{}
	for _, f := range list {
		out = append(out, f)
	}
	return out
}

// trace starts the trace of a settled call. It runs after the settlement and takes no time of the call.
func (c *call) trace() {
	g := c.g
	out, owners := c.tr.out, c.owners()
	c.tr.out = nil
	// A fault in here must not reach the call.
	defer func() {
		if recover() != nil {
			g.releaseBytes(owners, len(out))
			g.drop("panic")
		}
	}()
	if !c.tr.settled {
		g.releaseBytes(owners, len(out))
		c.tellUnheld()
		return
	}
	if c.tr.level == levelOff || c.tr.level == "" {
		g.releaseBytes(owners, len(out))
		return
	}
	j := c.job(out)
	j.owners = owners
	content := j.level == levelContent
	g.mu.Lock()
	full := g.noTraces
	if !full {
		j.place = content && !c.tr.lost && g.room(owners, int64(len(c.req.Body)), 1)
		if j.place {
			j.held = len(c.req.Body) + len(out)
		} else if full = g.factTraces >= g.maxFacts; !full {
			g.factTraces++
		}
	}
	if !full {
		g.tracesUnderWay.Add(1)
	}
	g.mu.Unlock()
	if full || !j.place {
		g.releaseBytes(owners, len(out))
	}
	if full {
		g.drop("bound")
		return
	}
	if !j.place {
		// Its facts go without the bodies, which are not held any longer.
		j.noRoom, j.in, j.out = content, nil, nil
	}
	go g.deliverTrace(j)
}

func (c *call) job(out []byte) *traceJob {
	h := c.r.Header
	id := func(name string) string {
		if v := h.Get(name); traceID.MatchString(v) {
			return v
		}
		return ""
	}
	u := c.usage
	u.InputToken += c.lostInput
	n := func(v int64) uint64 { return uint64(max(v, 0)) }
	status := "ok"
	if c.status != "ok" {
		status = "error"
	}
	rec := traceRecord{
		Tenant: c.g.Tenant, Trace: id("Odin-Trace-Id"), Span: c.id, Parent: id("Odin-Parent-Id"), Session: id("Odin-Session-Id"),
		Kind: "call", Name: c.found.Name, Source: "huginn", At: c.start.UTC(),
		Ms: uint32(min(max(c.took.Milliseconds(), 0), 86_400_000)), FirstMs: uint32(min(max(c.firstByte.Milliseconds(), 0), 86_400_000)),
		Status: status, Code: c.errorCode, User: c.caller.User, Groups: c.caller.Groups, Key: c.caller.Key, Client: c.caller.Client,
		Caller: c.callerKind(), ModelName: c.found.Name, Door: string(c.req.Door), Rule: c.rule, Policy: cmp.Or(c.wishes.Policy, c.found.Policy, "priority"), Stream: c.req.Stream,
		Tries: slices.Clone(c.tr.tries[:min(len(c.tr.tries), 64)]), Guards: firedGuards(c.tr.guards), Meta: map[string]string{},
		Usage: traceUsage{InputToken: n(u.InputToken), CachedInputToken: n(u.CachedInputToken), CacheWriteToken: n(u.CacheWriteToken),
			OutputToken: n(u.OutputToken), ReasoningToken: n(u.ReasoningToken), Image: uint32(max(u.Image, 0)),
			AudioSecond: float32(max(u.AudioSecond, 0)), VideoSecond: float32(max(u.VideoSecond, 0)), Character: n(u.Character),
			Request: uint32(max(u.Request, 0))},
		Credits: n(c.spent), GuardCredits: n(c.guardCredits), HeldCredits: n(c.tr.held),
	}
	if c.full != nil && c.errorCode == "ceiling_reached" {
		rec.Ceiling = &traceCeiling{c.full.Kind, c.full.Window}
	}
	if c.retry != "" {
		rec.Meta["retry"] = c.retry
	}
	if trace, parent := standard(h); trace != "" {
		rec.Trace, rec.Parent = trace, parent
	}
	if rec.Trace == "" {
		rec.Trace = c.id
	}
	if rec.Parent == rec.Span {
		rec.Parent = ""
	}
	if len(rec.Groups) > rules.KeptGroups {
		rec.Groups = rec.Groups[:rules.KeptGroups]
	}
	if rec.Groups == nil {
		rec.Groups = []string{}
	}
	if rec.Tries == nil {
		rec.Tries = []traceTry{}
	}
	if c.current.Route != nil {
		rec.Model, rec.Provider, rec.Route = c.current.Model.Slug, c.current.Provider.ID, c.current.Route.ID
	}
	if e := c.cache.hit; e != nil {
		rec.Cached, rec.Model, rec.Provider = true, e.Model, e.Provider
	}
	if name, version, ok := strings.Cut(h.Get("Odin-Prompt"), "@"); ok && traceID.MatchString(name) {
		if v, err := strconv.ParseUint(version, 10, 32); err == nil {
			rec.PromptName, rec.PromptVersion = name, uint32(v)
		}
	}

	j := &traceJob{level: c.tr.level, header: c.tr.header, outCut: c.tr.outCut, encoded: c.tr.encoded,
		actor: queue.Actor{Kind: "user", ID: c.caller.User}}
	if c.caller.Key != "" {
		j.actor = queue.Actor{Kind: "key", ID: c.caller.Key}
	}
	j.secrets = c.secrets()
	if status == "error" {
		for _, t := range c.tr.tries {
			for _, p := range c.index.Catalogue.Providers {
				if p.ID == t.Provider {
					j.addresses = append(j.addresses, p.BaseURL)
				}
			}
		}
	}
	rec.Tags = tags(c.tags, j.secrets, c.tr.level)
	if slices.ContainsFunc(j.secrets, func(s string) bool { return holds(rec.Session, s) || holds(rec.Trace, s) || holds(rec.Parent, s) }) {
		rec.Session, rec.Parent, rec.Trace = "", "", c.id
	}
	j.rec = rec
	switch {
	case j.level != levelContent:
	case j.noRoom:
		j.rec.Cut = []string{"media:memory"}
	default:
		j.in, j.out = c.req.Body, out
		j.inType, j.outType = h.Get("Content-Type"), c.w.Header().Get("Content-Type")
	}
	return j
}

// holds tells whether text holds a secret. A very short one would match too much to be one.
func holds(text, secret string) bool { return len(secret) >= 8 && strings.Contains(text, secret) }

// email finds an address. A trace never holds one in its facts. The other words a
// caller's headers give (the ids and the prompt's name) cannot hold "@" by their form.
var email, _ = detect.New(detect.Email, nil) // a built-in detector without settings cannot fail

func holdsAddress(text string) bool { return len(detect.Find(text, email)) > 0 }

// tags are those of the call that a record keeps: no address and no credential, and without content no URL,
// since that is the caller's text.
func tags(all map[string]string, secrets []string, at string) map[string]string {
	out := map[string]string{}
	for name, value := range all {
		if holdsAddress(name) || holdsAddress(value) || at != levelContent && strings.Contains(value, "://") ||
			slices.ContainsFunc(secrets, func(s string) bool { return holds(value, s) }) {
			continue
		}
		out[name] = value
	}
	return out
}

// deliverTrace lifts the files out of the content, makes the record fit and publishes it.
func (g *Gateway) deliverTrace(j *traceJob) {
	defer g.tracesUnderWay.Done()
	defer func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if j.place {
			g.give(j.owners, -int64(j.held), -1)
		} else {
			g.factTraces--
		}
	}()
	// A panic's value can hold content, so it goes no further.
	defer func() {
		if recover() != nil {
			g.drop("panic")
		}
	}()
	ctx, cancel := context.WithTimeout(g.traceRoot, traceFor)
	defer cancel()
	k := g.kept()
	// A level that was lowered since the call began counts, and so does a Saga that was switched off.
	if j.level = lower(j.level, k.level(j.rec.Name, j.header)); j.level == levelOff {
		return
	}
	var in, out string
	switch {
	case j.level != levelContent:
	case j.noRoom:
		j.rec.Cut = []string{"media:memory"}
	default:
		stored, done := context.WithTimeout(ctx, g.storeFor)
		// The body is read here and not on the path of the call: it can be large.
		var asked struct {
			Audio struct {
				Format string `json:"format"`
			} `json:"audio"`
			Format string `json:"output_format"`
		}
		_ = json.Unmarshal(j.in, &asked)
		l := &lifter{ctx: stored, store: g.Media, max: int64(k.maxMB) << 20, picture: asked.Format}
		in = l.body(j.inType, j.in, "")
		if !j.encoded {
			out = l.body(j.outType, j.out, asked.Audio.Format)
		}
		done()
		for _, s := range j.secrets {
			if len(s) >= 8 {
				in, out = strings.ReplaceAll(in, s, "[removed]"), strings.ReplaceAll(out, s, "[removed]")
			}
		}
		for _, a := range j.addresses {
			if a != "" {
				out = strings.ReplaceAll(out, a, "[removed]")
			}
		}
		j.rec.Media, j.rec.Cut = l.refs, l.notes
		if j.encoded {
			j.rec.Cut = append(j.rec.Cut, "unreadable:output")
		}
	}
	b, err := g.fit(&j.rec, in, out, k.maxKB<<10+cutMargin, j.outCut)
	if err != nil {
		g.drop("record")
		return
	}
	// Files written for a record that is not published stay. A file is named by its hash, so another record, of
	// another copy or of a program, may name the same one, and the gateway cannot tell. Saga's sweep removes
	// files that no row names.
	if err := g.Queue.Publish(ctx, TraceSubject, j.actor, json.RawMessage(b)); err != nil {
		g.drop("queue")
	}
}

// fit cuts each side at limit, names the sides that were cut and encodes the record. It cuts further until the
// encoded record is one the queue takes.
func (g *Gateway) fit(rec *traceRecord, in, out string, limit int, outCut bool) ([]byte, error) {
	notes := rec.Cut
	for {
		rec.Input, rec.Output, rec.Cut = clip(in, limit), clip(out, limit), slices.Clone(notes)
		if len(rec.Input) < len(in) {
			rec.Cut = append(rec.Cut, "input")
		}
		if len(rec.Output) < len(out) || outCut && rec.Output != "" {
			rec.Cut = append(rec.Cut, "output")
		}
		b, err := json.Marshal(rec)
		if err != nil || len(b) <= g.maxRecord {
			return b, err
		}
		if rec.Input == "" && rec.Output == "" {
			return nil, errTooLargeRecord
		}
		limit = int(int64(min(limit, max(len(in), len(out)))) * int64(g.maxRecord) / int64(len(b)) * 9 / 10)
	}
}

// clip is at most n bytes of s, ending on a whole character.
func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:max(n, 0)]
}
