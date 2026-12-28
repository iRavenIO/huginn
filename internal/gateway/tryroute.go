package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/queue"

	"github.com/iRavenIO/huginn/internal/asmember"
	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/places"
	"github.com/iRavenIO/huginn/internal/rules"
)

// Tried is the event that records a try of a call. It is published before anything is read.
const Tried = "odin.huginn.call.tried"

const (
	tryWithin = 30 * time.Second
	triesFor  = 20 // of a member in a minute
	tryBody   = 1 << 20

	mostHeader = 256
	mostGroups = 256
	mostScopes = 20
	mostAttrs  = 64
)

// tryNeeds are the permissions of the pages on which each part of the answer stands.
var tryNeeds = []string{"huginn.guards.write", "huginn.catalog.read", "huginn.ceilings.read", "huginn.usage.read"}

// tryHeaders are the headers that decide something. A try takes no other, so that nobody writes a key into it.
var tryHeaders = append([]string{"Odin-Policy", "Odin-Model", "Odin-Provider", "Odin-No-Fallback", "Odin-Cache", "Odin-Run-Ceiling"}, decidingHeaders...)

var tryDoors = []driver.Door{driver.DoorOpenAIChat, driver.DoorOpenAIResponses, driver.DoorEmbeddings, driver.DoorNative, driver.DoorAnthropicMessages}

// Tries answers what the gateway would do with a call. Its gateway takes no call: it shares the catalogue, the
// settings and the counters of the installation, and only reads them.
type Tries struct {
	Gateway *Gateway
	// BaseURL is the address of the installation, where Heimdall lists the keys for the member who tries.
	BaseURL string
	// Published is where Heimdall publishes users and what is revoked. It is only read.
	Published cache.Client

	// places are the tries at work in this copy, each of which looks at a body.
	places places.Places
	// Set by tests; zero is tryWithin, and tellWithin for what Heimdall is asked.
	within, toldWithin time.Duration
}

// Register adds the route.
func (s *Tries) Register(rt *authz.Router) {
	rt.Handle("POST /huginn/v1/admin/calls/try", s.answer, authz.Rule{Permission: tryNeeds[0]}, httpx.Rate("huginn_try_call", triesFor))
}

// tryAsk is the body of the route.
type tryAsk struct {
	Door    driver.Door       `json:"door"`
	Driver  string            `json:"driver"`
	Path    string            `json:"path"`
	Body    json.RawMessage   `json:"body"`
	Headers map[string]string `json:"headers"`
	Tags    map[string]string `json:"tags"`
	Caller  tryCaller         `json:"caller"`
}

type tryCaller struct {
	Kind   string   `json:"kind"`
	User   string   `json:"user"`
	Key    string   `json:"key"`
	Scopes []string `json:"scopes"`
	As     *tryAs   `json:"as"`
}

type tryAs struct {
	Role   string            `json:"role"`
	Groups []string          `json:"groups"`
	Attrs  map[string]string `json:"attrs"`
}

// plain tells whether a text may be the value of a header or a word of a record.
func plain(s string, most int) bool {
	return utf8.ValidString(s) && utf8.RuneCountInString(s) <= most && strings.TrimSpace(s) == s &&
		!strings.ContainsFunc(s, func(r rune) bool { return r < ' ' || r == 0x7f })
}

// check gives the headers of the call, or names the field that is wrong. It repeats nothing that it was given.
func (a *tryAsk) check() (http.Header, error) {
	k := a.Caller
	bad := ""
	switch {
	case !slices.Contains(tryDoors, a.Door):
		bad = "door"
	case a.Door == driver.DoorNative && (a.Driver == "" || len(a.Driver) > 64), a.Door != driver.DoorNative && a.Driver != "":
		bad = "driver"
	case a.Door == driver.DoorNative && (a.Path == "" || len(a.Path) > mostHeader), a.Door != driver.DoorNative && a.Path != "":
		bad = "path"
	case len(a.Body) == 0:
		bad = "body"
	case !slices.Contains([]string{"user", "app", "user_key", "key"}, k.Kind):
		bad = "caller.kind"
	case k.User != "" && !ids.Valid(k.User, "usr"), k.Kind != "key" && k.User == "" && k.As == nil,
		k.Kind == "user_key" && k.Key != "" && k.User == "": // Heimdall lists it under its user
		bad = "caller.user"
	case k.Key != "" && (k.Kind == "user" || k.Kind == "app" || !ids.Valid(k.Key, "key")):
		bad = "caller.key"
	case k.Scopes != nil && k.Kind == "user", len(k.Scopes) > mostScopes,
		slices.ContainsFunc(k.Scopes, func(s string) bool { return !plain(s, 64) }):
		bad = "caller.scopes"
	case k.As != nil && !k.As.valid(), k.As != nil && k.Kind == "key" && k.User == "":
		bad = "caller.as"
	}
	if bad != "" {
		return nil, httpx.Invalid(bad)
	}
	h := http.Header{}
	for name, value := range a.Headers {
		name = http.CanonicalHeaderKey(name)
		if !slices.Contains(tryHeaders, name) || h[name] != nil || !plain(value, mostHeader) {
			return nil, httpx.Invalid("headers")
		}
		h.Set(name, value)
	}
	if len(a.Tags) > rules.MaxTags {
		return nil, httpx.Invalid("tags")
	}
	for name, value := range a.Tags {
		if !rules.ValidTag(name, value) || !plain(value, mostHeader) {
			return nil, httpx.Invalid("tags")
		}
		h.Set("Odin-Tag-"+name, value)
	}
	return h, nil
}

func (a *tryAs) valid() bool {
	ok := plain(a.Role, 64) && len(a.Groups) <= mostGroups && len(a.Attrs) <= mostAttrs &&
		!slices.ContainsFunc(a.Groups, func(g string) bool { return !ids.Valid(g, "grp") })
	for name, value := range a.Attrs {
		ok = ok && name != "" && len(name) <= 64 && len(value) <= 1024
	}
	return ok
}

// caller is who would call, as the reader of credentials makes them. Without an id somebody is made up, who has
// used nothing. rec is what is published of the user.
func (k tryCaller) caller(tenant string, rec credential.Published) credential.Caller {
	out := credential.Caller{Tenant: tenant, Kind: credential.User, User: k.User, Groups: rec.Groups}
	if out.User == "" && k.Kind != "key" {
		out.User = ids.New("usr")
	}
	scopes := k.Scopes
	if scopes == nil {
		if scopes = []string{scope}; k.Kind == "key" && k.User != "" {
			scopes = append(scopes, credential.ActForUser)
		}
	}
	if k.Kind == "user" {
		out.Role, out.Attrs = rec.Role, rec.Attrs
		return out
	}
	out.Scopes = scopes
	if k.Kind == "app" {
		out.App, out.Attrs = true, rec.Attrs
		return out
	}
	out.Kind, out.Key = credential.Key, k.Key
	if out.Key == "" {
		out.Key = ids.New("key")
	}
	if k.Kind == "key" && k.User != "" {
		out.ActingRole, out.Attrs = rec.Role, rec.Attrs
	}
	return out
}

func (s *Tries) answer(w http.ResponseWriter, r *http.Request) error {
	member := credential.From(r.Context())
	if member.Kind != credential.User || member.App || member.User == "" ||
		slices.ContainsFunc(tryNeeds, func(p string) bool { return !authz.RoleHolds(member.Role, p) }) {
		return errs.New("forbidden")
	}
	// A body that is slow to arrive holds no place.
	var ask tryAsk
	if err := httpx.Decode(r, &ask, tryBody); err != nil {
		return err
	}
	header, err := ask.check()
	if err != nil {
		return err
	}
	if !s.places.Take(member.User) {
		return errs.New("rate_limited", map[string]any{"retry_after": 1})
	}
	defer s.places.Give(member.User)
	within := s.within
	if within == 0 {
		within = tryWithin
	}
	ctx, cancel := context.WithTimeout(r.Context(), within)
	defer cancel()
	out, err := s.run(ctx, member, asmember.Token(r), ask, header)
	switch {
	case r.Context().Err() != nil:
		return r.Context().Err()
	case err != nil:
		return err
	}
	w.Header().Set("Cache-Control", "private, no-store")
	return httpx.JSON(w, http.StatusOK, out)
}

// run tries the call. token is the member's own, for the one read of trykey.go.
func (s *Tries) run(ctx context.Context, member credential.Caller, token string, ask tryAsk, header http.Header) (*triedCall, error) {
	g := s.Gateway
	index := g.Catalogue()
	if index == nil {
		return nil, errs.New("meter_unavailable")
	}
	_, _, name, _ := asks(ask.Body)
	if index.ByName[name] == nil && index.BySlug[name] == nil {
		name = "" // it may be anything that somebody wrote
	}
	k := ask.Caller
	if g.Queue.Publish(ctx, Tried, queue.Actor{Kind: member.Kind, ID: member.User},
		map[string]any{"kind": k.Kind, "user": k.User, "key": k.Key, "door": ask.Door, "name": name}) != nil {
		return nil, errs.New("queue_unavailable")
	}
	var rec credential.Published
	userThere := false
	if k.User != "" {
		var found bool
		var err error
		// Also when `as` takes its place: whoever is named must be there, or the answer would tell who is.
		if rec, found, err = g.Users(ctx, k.User); err != nil {
			return nil, errs.New("cache_unavailable")
		} else if !found && k.Key == "" {
			return nil, errs.New("not_found")
		}
		userThere = found
	}
	if k.As != nil {
		rec = credential.Published{Role: k.As.Role, Groups: k.As.Groups, Attrs: k.As.Attrs}
	}
	caller, noted := k.caller(member.Tenant, rec), &trial{record: rec}
	if caller.Kind == credential.Key {
		var told bool
		var err error
		if noted.refused, told, err = s.key(ctx, token, k, userThere, &caller); err != nil {
			return nil, err
		}
		noted.untold = !told
	}
	// This copy takes no calls, so nobody else reads the health of the routes for it.
	if g.Health != nil && g.Health.Refresh(ctx, routesOf(index)) != nil {
		return nil, errs.New("cache_unavailable")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "/", bytes.NewReader(ask.Body))
	if err != nil {
		return nil, err
	}
	req.Header = header
	req.SetPathValue("driver", ask.Driver)
	req.SetPathValue("path", ask.Path)
	// The step "read" takes the catalogue again, as in a call, and the answer names the version of that one.
	c := &call{g: g, w: &recorder{header: http.Header{}}, r: req, ctx: ctx, id: ids.New(domain.PrefixCall), start: g.Clock.Now(),
		status: "ok", caller: caller, index: index, req: driver.Request{Door: ask.Door, Path: ask.Path}, trial: noted}
	defer func() { g.free(c.taken) }()
	refused, err := c.try()
	if err != nil {
		return nil, err
	}
	out, err := c.tell(ctx, refused, ask.Body, func(id string) string {
		if id == c.caller.User && k.User == "" || id == c.caller.Key && k.Key == "" {
			return ""
		}
		return id
	})
	if ctx.Err() != nil {
		return nil, errs.New("cache_unavailable")
	}
	return out, err
}

func routesOf(index *catalog.Index) (routes []string) {
	for _, m := range index.Catalogue.Models {
		for _, r := range m.Routes {
			routes = append(routes, r.ID)
		}
	}
	return routes
}
