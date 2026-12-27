//go:build integration

package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/testkit"
)

func keyID(raw string) string { return "key_" + raw[4:30] }

// heimdall stands for the one route that tells of a key. It never shows a secret.
type heimdall struct {
	mu    sync.Mutex
	url   string
	keys  map[string]map[string]any
	asked []string // the credential and the path of each request
	// answer, when set, answers in place of the key.
	answer http.HandlerFunc
}

func (d *heimdall) add(id string, fields map[string]any, scopes []string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.keys == nil {
		d.keys = map[string]map[string]any{}
	}
	one := map[string]any{"id": id, "name": "a name", "hint": "abcd", "owner_user": fields["user"], "scopes": scopes, "expires_at": nil, "revoked_at": nil}
	if at, ok := fields["expires_at"].(int64); ok {
		one["expires_at"] = time.UnixMilli(at).UTC().Format("2006-01-02T15:04:05.000Z")
	}
	d.keys[id] = one
}

func (d *heimdall) set(answer http.HandlerFunc) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.answer = answer
}

func (d *heimdall) requests() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string{}, d.asked...)
}

func (d *heimdall) serve(t *testing.T) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.url != "" {
		return d.url
	}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		d.mu.Lock()
		d.asked = append(d.asked, r.Method+" "+r.URL.Path+" "+r.Header.Get("Authorization"))
		answer := d.answer
		id := strings.TrimPrefix(r.URL.Path, "/heimdall/v1/keys/")
		found := maps.Clone(d.keys[id])
		d.mu.Unlock()
		switch {
		case answer != nil:
			answer(w, r)
		case found == nil:
			w.WriteHeader(http.StatusNotFound)
		default:
			_ = json.NewEncoder(w).Encode(found)
		}
	}))
	t.Cleanup(s.Close)
	d.url = s.URL
	return d.url
}

// The same keys go through the door and through the try, and get the same.
func TestTryKey_SameAsTheDoor(t *testing.T) {
	h := newHarness(t, options{})
	gone := func(raw, user string) {
		require.NoError(t, h.cache.Client.Del(t.Context(), testkit.KeyEntry(raw)))
		if user != "" {
			require.NoError(t, h.cache.Client.Del(t.Context(), testkit.UserEntry(user)))
		}
	}
	revoked := func(raw string) {
		entry := cache.Key("heimdall", "revoked", "key", keyID(raw))
		require.NoError(t, h.cache.Client.Set(t.Context(), entry, "1", time.Minute))
		t.Cleanup(func() { assert.NoError(t, h.cache.Client.Del(context.Background(), entry)) })
	}
	past, later := time.Now().Add(-time.Second).UnixMilli(), time.Now().Add(time.Hour).UnixMilli()
	for name, x := range map[string]struct {
		make func() (raw, acts, owner string)
		want string // the code, or empty for a call that is let through
	}{
		"a key": {func() (string, string, string) { return h.apiKey(t, nil, scope), "", "" }, ""},
		"it ends later": {func() (string, string, string) {
			return h.apiKey(t, map[string]any{"expires_at": later}, scope), "", ""
		}, ""},
		"expired":         {func() (string, string, string) { return h.apiKey(t, map[string]any{"expires_at": past}, scope), "", "" }, "invalid_key"},
		"another scope":   {func() (string, string, string) { return h.apiKey(t, nil, "muninn.user"), "", "" }, "forbidden"},
		"no scope at all": {func() (string, string, string) { return h.apiKey(t, nil), "", "" }, "forbidden"},
		"revoked": {func() (string, string, string) {
			raw := h.apiKey(t, nil, scope)
			gone(raw, "")
			revoked(raw)
			h.heimdall.keys[keyID(raw)]["revoked_at"] = "2026-12-24T10:00:00.000Z"
			return raw, "", ""
		}, "invalid_key"},
		"revoked, and listed as it was before": {func() (string, string, string) {
			raw := h.apiKey(t, nil, scope)
			revoked(raw)
			return raw, "", ""
		}, "invalid_key"},
		"it names a user": {func() (string, string, string) {
			return h.apiKey(t, nil, scope, "act_for_user"), h.user(t, nil), ""
		}, ""},
		"it names a user and may not": {func() (string, string, string) { return h.apiKey(t, nil, scope), h.user(t, nil), "" }, "forbidden"},
		"it names a suspended user": {func() (string, string, string) {
			raw, user := h.apiKey(t, nil, scope, "act_for_user"), h.user(t, nil)
			require.NoError(t, h.cache.Client.Del(t.Context(), testkit.UserEntry(user)))
			return raw, user, ""
		}, "forbidden"},
		"expired, and it names a user": {func() (string, string, string) {
			return h.apiKey(t, map[string]any{"expires_at": past}, scope, "act_for_user"), h.user(t, nil), ""
		}, "invalid_key"},
		"a user's own": {func() (string, string, string) {
			user := h.user(t, nil)
			return h.apiKey(t, map[string]any{"user": user}, scope), "", user
		}, ""},
		"a user's own, expired": {func() (string, string, string) {
			user := h.user(t, nil)
			return h.apiKey(t, map[string]any{"user": user, "expires_at": past}, scope), "", user
		}, "invalid_key"},
		"a user's own, another scope": {func() (string, string, string) {
			user := h.user(t, nil)
			return h.apiKey(t, map[string]any{"user": user}, "muninn.user"), "", user
		}, "forbidden"},
		"of a suspended user": {func() (string, string, string) {
			user := h.user(t, nil)
			raw := h.apiKey(t, map[string]any{"user": user}, scope)
			gone(raw, user)
			return raw, "", user
		}, "invalid_key"},
	} {
		t.Run(name, func(t *testing.T) {
			raw, acts, owner := x.make()
			var header []string
			caller := map[string]any{"kind": "key", "key": keyID(raw)}
			if acts != "" {
				header, caller["user"] = []string{"Odin-User", acts}, acts
			}
			if owner != "" {
				caller["kind"], caller["user"] = "user_key", owner
			}
			resp := h.request(t.Context(), raw, path, chat, header...)
			body := read(t, resp)
			got := h.trier().try(asking(chat, string(asJSON(t, caller))))
			if x.want == "" {
				require.Equal(t, 200, resp.StatusCode, body)
				assert.Equal(t, "allowed", got.Outcome)
				assert.Nil(t, got.Error)
				return
			}
			require.Contains(t, body, `"`+x.want+`"`)
			assert.Equal(t, "refused", got.Outcome)
			assert.Equal(t, "access", got.last())
			assert.Empty(t, got.DependsOn)
			if assert.NotNil(t, got.Error) {
				assert.Equal(t, x.want, got.Error.Code)
				assert.Equal(t, resp.StatusCode, got.Error.Status)
			}
			// What the member writes of the scopes does not make up for what the key has not.
			caller["scopes"] = []string{scope, "act_for_user"}
			assert.Equal(t, "refused", h.trier().try(asking(chat, string(asJSON(t, caller)))).Outcome)
		})
	}
}

// Nobody learns whether there is a key that they cannot see.
func TestTryKey_NotThereAndNotSeenAreOne(t *testing.T) {
	h := newHarness(t, options{})
	user := h.user(t, nil)
	own, other := keyID(h.apiKey(t, map[string]any{"user": user}, scope)), h.user(t, nil)
	installation := keyID(h.apiKey(t, nil, scope))
	x := h.trier()
	var first string
	for _, caller := range []string{
		`{"kind":"key","key":"` + ids.New("key") + `"}`, `{"kind":"key","key":"` + own + `"}`,
		`{"kind":"user_key","user":"` + other + `","key":"` + own + `"}`, `{"kind":"user_key","user":"` + user + `","key":"` + installation + `"}`,
	} {
		_, body, _ := x.post(x.token, asking(chat, caller))
		if first == "" {
			first = body
			assert.Contains(t, body, `"invalid_key"`)
		}
		assert.Equal(t, first, body, caller)
	}
	for _, status := range []int{403, 404} {
		h.heimdall.set(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) })
		_, body, _ := x.post(x.token, asking(chat, `{"kind":"key","key":"`+installation+`"}`))
		assert.Equal(t, first, body, status)
	}
}

// When Heimdall does not tell, nobody says that the call would be let through.
func TestTryKey_HeimdallAway_Unknown(t *testing.T) {
	h := newHarness(t, options{})
	id := keyID(h.apiKey(t, nil, scope))
	elsewhere := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Fail(t, "the token went elsewhere")
	}))
	t.Cleanup(elsewhere.Close)
	raw := func(status int, body string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status); _, _ = w.Write([]byte(body)) }
	}
	key := `{"id":"` + id + `","owner_user":null,"scopes":["huginn.call"],"expires_at":%,"revoked_at":null}`
	for name, answer := range map[string]http.HandlerFunc{
		"an error": raw(500, `{}`), "signed out": raw(401, `{}`), "too many": raw(429, `{}`), "no key": raw(200, `{}`), "no JSON": raw(200, `<html>`),
		"an end that is no time": raw(200, strings.Replace(key, "%", `"tomorrow"`, 1)),
		"too long":               raw(200, strings.Replace(key, "%", `null,"pad":"`+strings.Repeat("a", 1<<20)+`"`, 1)),
		"elsewhere": func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, elsewhere.URL+r.URL.Path, http.StatusTemporaryRedirect)
		},
		"late": func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() },
	} {
		t.Run(name, func(t *testing.T) {
			h.heimdall.set(answer)
			x := h.trier()
			if name == "late" {
				x.service.toldWithin = 50 * time.Millisecond
			}
			got := x.try(asking(chat, `{"kind":"key","key":"`+id+`"}`))
			assert.Equal(t, "unknown", got.Outcome)
			assert.Equal(t, []string{"key"}, got.DependsOn)
			// Also when another step would refuse: the key may be refused before with another code.
			got = x.try(asking(`{"model":"gone","messages":[]}`, `{"kind":"key","key":"`+id+`"}`))
			assert.Equal(t, "unknown", got.Outcome)
			assert.Equal(t, []string{"key"}, got.DependsOn)
		})
	}
}

// The token goes to the one read, and only for a key that is named, once the question is there and recorded.
func TestTryKey_TokenForOneReadOnly(t *testing.T) {
	var logs bytes.Buffer
	logx.Setup(&logs, "huginn", true)
	t.Cleanup(func() { logx.Setup(os.Stdout, "", false) })
	h := newHarness(t, options{})
	user := h.user(t, nil)
	id, own := keyID(h.apiKey(t, nil, scope)), keyID(h.apiKey(t, map[string]any{"user": user}, scope))
	x := h.trier()
	named := `{"kind":"key","key":"` + id + `"}`
	for _, caller := range []string{anApp, `{"kind":"user","user":"` + user + `"}`, `{"kind":"app","user":"` + user + `"}`, `{"kind":"user_key","user":"` + user + `"}`} {
		x.try(asking(chat, caller))
	}
	status, _, _ := x.post(x.token, asking(chat, named)+"{")
	assert.Equal(t, 400, status)
	status, _, _ = x.post(x.token, asking(chat, `{"kind":"user_key","as":{},"key":"`+own+`"}`))
	assert.Equal(t, 400, status, "a user's own key without the user")
	x.queue.SetDown(true)
	status, _, _ = x.post(x.token, asking(chat, named))
	assert.Equal(t, 503, status)
	x.queue.SetDown(false)
	assert.Empty(t, h.heimdall.requests())

	x.try(asking(chat, named))
	x.try(asking(chat, `{"kind":"user_key","user":"`+user+`","key":"`+own+`"}`))
	assert.Equal(t, []string{"GET /heimdall/v1/keys/" + id + " Bearer " + x.token, "GET /heimdall/v1/keys/" + own + " Bearer " + x.token}, h.heimdall.requests())
	h.heimdall.set(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(500) })
	_, body, _ := x.post(x.token, asking(chat, named))
	assert.NotContains(t, body, x.token)
	assert.NotContains(t, logs.String(), x.token)
	// Who called is the person who tries, whatever key the door was asked about.
	assert.Contains(t, logs.String(), `"caller":"user"`)
	assert.NotContains(t, logs.String(), `"caller":"key"`)
	for _, m := range x.queue.Sent("") {
		assert.NotContains(t, string(m.Data), x.token)
	}
}
