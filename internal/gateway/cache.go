package gateway

// Step 8, the answer cache. A key is made of all that decides an answer, so a
// change of any of it leaves the old entries unreachable. No error of the cache is one of the call: it is a
// miss, or an answer that is not kept.

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/iRavenIO/odin/pkg/logx"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/guards"
	"github.com/iRavenIO/huginn/internal/respcache"
)

// answering is what a call whose name caches knows of its entry.
type answering struct {
	// key is empty for a call that is neither answered from the cache nor kept in it.
	key, user string
	// flagsFrom is where in the trace's guards those of the answer begin.
	flagsFrom int
	// unjudged says that a guard let something through without having looked.
	unjudged bool
	// body collects what the caller gets; over says that it is too much to keep.
	body []byte
	over bool
	hit  *respcache.Entry
}

// The headers that reach a provider and change what it answers.
var decidingHeaders = []string{"Accept", "Content-Type", "Anthropic-Version", "Anthropic-Beta", "Openai-Beta"}

// cached is step 8. It runs after the input guards, so the body is the masked one.
func (c *call) cached() error {
	if c.g.Cache == nil || !c.found.Cache.Enabled || c.noStore || c.wished || c.hasTools {
		return nil
	}
	scope := respcache.Shared
	c.cache.user = c.caller.User
	if !strings.HasPrefix(c.cache.user, "usr_") {
		c.cache.user = ""
	}
	if c.found.Cache.Scope != respcache.Shared {
		if scope = cmp.Or(c.caller.User, c.caller.Key); scope == "" {
			return nil
		}
	}
	hash, ok := c.decides()
	if !ok {
		return nil
	}
	c.cache.key, c.cache.flagsFrom = respcache.Key(scope, hash), len(c.tr.guards)
	if c.trial != nil {
		return nil // a hit would tell what the named user asked before
	}
	c.w.Header().Set("Odin-Cache", "miss")
	ctx, cancel := context.WithTimeout(c.ctx, cacheLimit)
	defer cancel()
	if e, found := c.g.responses.Get(ctx, c.cache.key); found {
		c.cache.hit = &e
	}
	return nil
}

// decides is the hash of all that decides the answer of this call. It gives false for a call whose body says
// that the answer depends on more, or that a provider may read differently from how it is read here.
func (c *call) decides() (string, bool) {
	body, ok := canonical(c.req.Body)
	if !ok {
		return "", false
	}
	type route struct {
		domain.DocRoute
		Driver, BaseURL string
		Options         map[string]string
	}
	type model struct {
		domain.NameModel
		Is     domain.Model
		Routes []route
	}
	var models []model
	for _, nm := range c.found.Models {
		m := model{NameModel: nm}
		for _, x := range c.index.Catalogue.Models {
			if x.ID != nm.Model {
				continue
			}
			m.Is = x.Model
			for _, r := range x.Routes {
				p, known := c.index.ProviderByID[r.Provider]
				if !r.Enabled || !known || !p.Enabled {
					continue
				}
				r.Prices = nil
				m.Routes = append(m.Routes, route{r, p.Driver, p.BaseURL, p.Options})
			}
		}
		models = append(models, m)
	}
	// The document holds no version of a guard, so all that the guard says is part of the key.
	var applied []domain.Guard
	for _, g := range c.index.Guards.For(c.guardNames()...) {
		if i := slices.IndexFunc(c.index.Catalogue.Guards, func(x domain.Guard) bool { return x.ID == g.ID }); i >= 0 {
			applied = append(applied, c.index.Catalogue.Guards[i])
		}
	}
	headers := map[string][]string{}
	for _, name := range decidingHeaders {
		headers[name] = c.req.Header.Values(name)
	}
	driverName, query := "", ""
	if c.req.Door == driver.DoorNative {
		driverName, query = c.r.PathValue("driver"), c.r.URL.RawQuery
	}
	b, err := json.Marshal(map[string]any{
		"name": c.found.ID, "asked": c.name, "policy": c.found.Policy, "rule_policy": c.wishes.Policy, "models": models,
		"guards": applied, "door": c.req.Door, "driver": driverName, "path": c.req.Path, "query": query,
		"stream": c.req.Stream, "headers": headers, "body": body,
	})
	if err != nil {
		return "", false
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), true
}

var errTwice = errors.New("gateway: a name comes twice")

// canonical is the body with its names in order and without user and metadata. A name that comes twice, and
// state that the provider keeps between calls, make a body that is not cached.
func canonical(body []byte) (any, bool) {
	d := json.NewDecoder(bytes.NewReader(body))
	d.UseNumber()
	v, err := value(d)
	if err != nil {
		return nil, false
	}
	top, ok := v.(map[string]any)
	if _, err := d.Token(); !ok || !errors.Is(err, io.EOF) {
		return nil, false
	}
	for _, name := range []string{"previous_response_id", "conversation", "background"} {
		if x, there := top[name]; there && x != nil && x != false {
			return nil, false
		}
	}
	delete(top, "user")
	delete(top, "metadata")
	return top, true
}

func value(d *json.Decoder) (any, error) {
	t, err := d.Token()
	if err != nil {
		return nil, err
	}
	switch t {
	case json.Delim('{'):
		out := map[string]any{}
		for d.More() {
			key, err := d.Token()
			if err != nil {
				return nil, err
			}
			name, _ := key.(string)
			if _, twice := out[name]; twice {
				return nil, errTwice
			}
			if out[name], err = value(d); err != nil {
				return nil, err
			}
		}
		_, err = d.Token()
		return out, err
	case json.Delim('['):
		out := []any{}
		for d.More() {
			x, err := value(d)
			if err != nil {
				return nil, err
			}
			out = append(out, x)
		}
		_, err = d.Token()
		return out, err
	}
	return t, nil
}

// collect takes what was written to the caller of an answer that may be kept.
func (c *call) collect(b []byte) {
	if c.cache.key == "" || c.cache.over {
		return
	}
	if len(c.cache.body)+len(b) > respcache.MaxAnswer {
		c.cache.body, c.cache.over = nil, true
		return
	}
	c.cache.body = append(c.cache.body, b...)
}

// keepAnswer stores an answer that reached its caller whole and good, after every guard had its look.
func (c *call) keepAnswer(status int, contentType string) {
	a := c.cache
	if a.key == "" || a.over || a.unjudged || len(a.body) == 0 || status != http.StatusOK || c.status != "ok" ||
		c.cut || c.tr.encoded || c.ctx.Err() != nil || failedBody(a.body) {
		return
	}
	var flags []guards.Fired
	for _, f := range c.tr.guards[min(a.flagsFrom, len(c.tr.guards)):] {
		if f.Action == guards.Flag && (f.Verdict == "" || f.Verdict == "refuse") {
			f.Credits = 0
			flags = append(flags, f)
		}
	}
	e := respcache.Entry{Status: status, ContentType: contentType, Body: a.body, Usage: c.usage,
		Model: c.current.Model.Slug, Provider: c.current.Provider.ID, ServedName: c.current.Provider.Name,
		Credits: max(c.spent-c.lost, 0), Flags: flags}
	ctx, cancel := context.WithTimeout(c.g.base(), cacheLimit)
	defer cancel()
	life := time.Duration(c.found.Cache.TTL) * time.Second
	if err := c.g.responses.Put(ctx, a.key, a.user, e, life); err != nil {
		logx.Event(ctx, "call.answer_not_kept", logx.ErrorKind("cache"))
	}
}

// failedBody is a plain answer that is an error although its status is not.
func failedBody(body []byte) bool {
	var v struct {
		Error  json.RawMessage `json:"error"`
		Status string          `json:"status"`
	}
	return json.Unmarshal(body, &v) == nil && (len(v.Error) > 0 && string(v.Error) != "null" || v.Status == "failed")
}

// serveHit answers from the entry: nothing is held, sent to a provider or paid.
func (c *call) serveHit() {
	e := c.cache.hit
	c.watch()
	c.tr.settled = true
	c.tr.guards = append(c.tr.guards, slices.DeleteFunc(slices.Clone(e.Flags), func(f guards.Fired) bool {
		return slices.Contains(c.tr.guards, f)
	})...)
	h := c.w.Header()
	h.Set("Odin-Cache", "hit")
	h.Set("Odin-Served-Model", e.Model)
	h.Set("Odin-Served-Provider", e.ServedName)
	c.tellTried()
	h.Set("Content-Type", e.ContentType)
	rc := http.NewResponseController(c.w)
	_ = rc.SetWriteDeadline(time.Now().Add(c.writeTime()))
	defer func() { _ = rc.SetWriteDeadline(time.Time{}) }()
	c.w.WriteHeader(e.Status)
	n, err := c.w.Write(e.Body)
	c.sent(e.Body[:n])
	c.firstByte = c.g.Clock.Now().Sub(c.start)
	if err != nil {
		c.status, c.errorCode = "error", "caller_gone"
	}
	c.took = c.g.Clock.Now().Sub(c.start)
	// The record names what the answer saved; its tokens were not used by this call, and no sum counts them.
	row := c.row()
	u := e.Usage
	for name, v := range map[string]any{"cached": 1, "saved_credits": e.Credits, "model": e.Model, "provider": e.Provider,
		"input_token": u.InputToken, "cached_input_token": u.CachedInputToken, "cache_write_token": u.CacheWriteToken,
		"output_token": u.OutputToken, "reasoning_token": u.ReasoningToken, "image": u.Image, "audio_second": u.AudioSecond,
		"video_second": u.VideoSecond, "character": u.Character, "request": u.Request} {
		row[name] = v
	}
	c.g.keep(&pending{row: row, actor: c.actor()})
}
