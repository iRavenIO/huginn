//go:build integration

package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver/fake"
	"github.com/iRavenIO/huginn/internal/respcache"
)

// cachedName is a harness whose name keeps answers in this scope.
func cachedName(t *testing.T, scope string, o options, list ...domain.Guard) *harness {
	t.Helper()
	more := o.edit
	o.edit = func(rows *domain.Rows) {
		if more != nil {
			more(rows)
		}
		rows.Names[0].CacheEnabled, rows.Names[0].CacheScope = true, scope
		rows.Guards = append(rows.Guards, list...)
	}
	return newHarness(t, o)
}

func saying(text string) fake.Answer {
	return fake.Answer{Body: `{"model":"up-alpha","choices":[{"index":0,"message":{"role":"assistant","content":"` + text +
		`"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":2}}`}
}

func streamAnswer(text string) fake.Answer {
	return fake.Answer{Events: append([]string{`{"model":"up-alpha","choices":[{"index":0,"delta":{"content":"` + text + `"}}]}`,
		`{"model":"up-alpha","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`}, usageTail...)}
}

// outcome makes the call and tells what the cache header says; the call must succeed.
func (h *harness) outcome(body string, header ...string) (cache, answer string) {
	h.t.Helper()
	resp, answer := h.call(body, header...)
	require.Equal(h.t, 200, resp.StatusCode, answer)
	h.g.calls.Wait()
	return resp.Header.Get("Odin-Cache"), answer
}

func (h *harness) cacheOf(body string, header ...string) string {
	h.t.Helper()
	c, _ := h.outcome(body, header...)
	return c
}

func TestHit_CostsNothing_RecordsSaved(t *testing.T) {
	h := cachedName(t, "user", options{})
	h.a.Script(saying("one"))
	first, a := h.outcome(chat)
	spent := h.counted()
	second, b := h.outcome(chat)
	assert.Equal(t, "miss", first)
	assert.Equal(t, "hit", second)
	assert.Equal(t, a, b)
	assert.Len(t, h.a.Asked(), 1)
	assert.Equal(t, spent, h.counted(), "a hit costs and holds nothing")
	records := h.records()
	require.Len(t, records, 2)
	miss, hit := records[0], records[1]
	assert.EqualValues(t, 0, miss["cached"])
	assert.EqualValues(t, 1, hit["cached"])
	assert.EqualValues(t, 0, hit["credits"])
	assert.EqualValues(t, miss["credits"], hit["saved_credits"])
	assert.EqualValues(t, 2, hit["output_token"])
	assert.Equal(t, "prv_a", hit["provider"])
	traces := h.traces()
	require.Len(t, traces, 2)
	assert.False(t, traces[0].Cached)
	assert.True(t, traces[1].Cached)
	assert.Zero(t, traces[1].Usage.OutputToken, "saved tokens are not used tokens")
}

func TestStream_HitIsByteForByte(t *testing.T) {
	h := cachedName(t, "user", options{})
	h.a.Script(streamAnswer("one"))
	first, a := h.outcome(streamed)
	second, b := h.outcome(streamed)
	assert.Equal(t, []string{"miss", "hit"}, []string{first, second})
	assert.Equal(t, a, b)
	assert.Contains(t, b, "[DONE]")
}

func TestStreamAndPlainApart(t *testing.T) {
	h := cachedName(t, "user", options{})
	h.a.Script(saying("plain"), streamAnswer("stream"))
	assert.Equal(t, "miss", h.cacheOf(chat))
	assert.Equal(t, "miss", h.cacheOf(streamed))
}

func TestScopeUser_NeverServesAnother(t *testing.T) {
	h := cachedName(t, "user", options{})
	key, one, two := h.actingKey(t), h.user(t, nil), h.user(t, nil)
	h.a.Script(saying("one"), saying("two"), saying("key"))
	for _, c := range []struct{ user, want string }{{one, "one"}, {two, "two"}, {one, "one"}, {two, "two"}} {
		status, body := h.as(key, c.user, chat)
		require.Equal(t, 200, status, body)
		assert.Contains(t, body, `"content":"`+c.want+`"`)
	}
	assert.Len(t, h.a.Asked(), 2)
	// A key that names no user has a scope of its own.
	_, body := h.outcome(chat)
	assert.Contains(t, body, `"content":"key"`)
}

func TestScopeShared(t *testing.T) {
	h := cachedName(t, "shared", options{})
	key, one, two := h.actingKey(t), h.user(t, nil), h.user(t, nil)
	h.a.Script(saying("first"), saying("second"), saying("third"))
	_, a := h.as(key, one, chat)
	h.g.calls.Wait()
	_, b := h.as(key, two, chat)
	assert.Equal(t, a, b)
	require.Len(t, h.a.Asked(), 1)
	// A guard that applies, and each change of one, leaves the old entries behind.
	flag := guarded("grd_1", 10, "input", "flag", "hold", `{"detector":"words","words":["nothing"]}`)
	h.publish(func(rows *domain.Rows) { rows.Guards = []domain.Guard{flag} })
	assert.Equal(t, "miss", h.cacheOf(chat))
	assert.Equal(t, "hit", h.cacheOf(chat))
	h.publish(func(rows *domain.Rows) {
		rows.Guards[0].Config = json.RawMessage(`{"detectors":[{"detector":"words","words":["other"]}]}`)
	})
	assert.Equal(t, "miss", h.cacheOf(chat))
}

func TestCanonical_KeyOrderAndIgnoredFields(t *testing.T) {
	h := cachedName(t, "user", options{})
	h.a.Script(saying("one"), saying("two"), saying("three"), saying("four"))
	assert.Equal(t, "miss", h.cacheOf(chat))
	same := `{ "user":"u1", "metadata":{"a":"1"}, "messages":[{"content":"hello","role":"user"}], "model":"house"}`
	assert.Equal(t, "hit", h.cacheOf(same))
	assert.Equal(t, "miss", h.cacheOf(`{"model":"house","temperature":0,"messages":[{"role":"user","content":"hello"}]}`))
}

func TestChangedName_Misses(t *testing.T) {
	for what, change := range map[string]func(*domain.Rows){
		"a route off":    func(r *domain.Rows) { r.Routes[1].Enabled = false },
		"a route":        func(r *domain.Rows) { r.Routes[0].Weight = 7 },
		"the policy":     func(r *domain.Rows) { r.Names[0].Policy = "cheapest" },
		"a model weight": func(r *domain.Rows) { r.Names[0].Models[0].Weight = 9 },
		"the upstream":   func(r *domain.Rows) { r.Providers[0].BaseURL += "/v2" },
		"a rule's policy": func(r *domain.Rows) {
			r.Rules = []domain.Rule{ruled("rul_1", 10, `[]`, `{"use_policy":"cheapest"}`)}
		},
	} {
		t.Run(what, func(t *testing.T) {
			h := cachedName(t, "user", options{})
			h.a.Script(saying("one"), saying("two"))
			h.b.Script(saying("two"))
			require.Equal(t, "miss", h.cacheOf(chat))
			require.Equal(t, "hit", h.cacheOf(chat))
			h.publish(change)
			assert.Equal(t, "miss", h.cacheOf(chat))
		})
	}
	// What is of no concern to the answer keeps the entries.
	h := cachedName(t, "user", options{})
	h.a.Script(saying("one"))
	require.Equal(t, "miss", h.cacheOf(chat))
	h.publish(func(r *domain.Rows) { r.Ceilings[0].WarnPercent = 50 })
	assert.Equal(t, "hit", h.cacheOf(chat))
}

// twiceMiss requires that neither of two equal calls is answered from the cache.
func twiceMiss(t *testing.T, h *harness, body string, a fake.Answer, header ...string) {
	t.Helper()
	h.a.Script(a, a)
	for range 2 {
		assert.NotEqual(t, "hit", h.cacheOf(body, header...))
	}
	assert.Len(t, h.a.Asked(), 2)
}

func TestNotCached_Tools(t *testing.T) {
	twiceMiss(t, cachedName(t, "user", options{}),
		`{"model":"house","messages":[{"role":"user","content":"hello"}],"tools":[{"type":"function","function":{"name":"f","parameters":{}}}]}`, saying("one"))
}

func TestNotCached_NoStore(t *testing.T) {
	h := cachedName(t, "user", options{})
	twiceMiss(t, h, chat, saying("one"), "Odin-Cache", "no-store")
	// Nothing was read either.
	h.a.Script(saying("kept"), saying("fresh"))
	h.cacheOf(chat)
	_, body := h.outcome(chat, "Odin-Cache", "no-store")
	assert.Contains(t, body, "fresh")
}

func TestNotCached_Wish(t *testing.T) {
	h := cachedName(t, "user", options{})
	key := h.overKey()
	h.a.Script(saying("one"), saying("two"), saying("three"))
	h.send(key, chat)
	for range 2 {
		status, body := h.send(key, chat, "Odin-Policy", "priority")
		require.Equal(t, 200, status, body)
		h.g.calls.Wait()
	}
	assert.Len(t, h.a.Asked(), 3)
}

func TestNotCached_GuardCall(t *testing.T) {
	h := cachedName(t, "user", options{edit: func(rows *domain.Rows) {
		judgeName(rows)
		rows.Names[1].CacheEnabled, rows.Names[1].CacheScope = true, "shared"
	}}, onInput("refuse", "refuse"))
	h.b.Script(says(passes), says(passes))
	h.a.Script(saying("one"))
	assert.Equal(t, "miss", h.cacheOf(chat))
	// The input guard runs on a hit too, and asks its model again.
	assert.Equal(t, "hit", h.cacheOf(chat))
	assert.Len(t, h.b.Asked(), 2)
}

// What the provider keeps between calls makes the same body mean another thing.
func TestNotCached_StateAtTheProvider(t *testing.T) {
	for _, member := range []string{`"previous_response_id":"r1"`, `"conversation":"c1"`} {
		h := cachedName(t, "user", options{})
		h.a.Script(fake.Answer{Body: `{"status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}}`},
			fake.Answer{Body: `{"status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}}`})
		for range 2 {
			resp, body := h.sendTo(each{path: "/huginn/v1/responses", request: `{"model":"house","input":"hi",` + member + `}`})
			require.Equal(t, 200, resp.StatusCode, body)
			assert.Equal(t, "off", resp.Header.Get("Odin-Cache"))
		}
	}
}

func TestNotCached_CutOrFailed(t *testing.T) {
	cut := streamAnswer("half")
	cut.Events, cut.Cut = cut.Events[:1], true
	failed := fake.Answer{Events: []string{`{"model":"up-alpha","choices":[{"index":0,"delta":{"content":"half"}}]}`,
		`{"error":{"message":"overloaded"}}`}}
	for name, a := range map[string]fake.Answer{"cut": cut, "an error event": failed} {
		t.Run(name, func(t *testing.T) {
			h := cachedName(t, "user", options{})
			h.a.Script(a, streamAnswer("whole"))
			h.call(streamed)
			h.g.calls.Wait()
			got, body := h.outcome(streamed)
			assert.Equal(t, "miss", got, body)
		})
	}
	t.Run("an error status", func(t *testing.T) {
		h := cachedName(t, "user", options{})
		h.a.Script(fake.Answer{Status: 400, Body: `{"error":{"message":"bad"}}`}, saying("good"))
		h.call(chat)
		h.g.calls.Wait()
		assert.Equal(t, "miss", h.cacheOf(chat))
	})
}

func TestNotCached_CallerLeft(t *testing.T) {
	h := cachedName(t, "user", options{})
	release := make(chan struct{})
	a := streamAnswer("one")
	a.Last = release
	h.a.Script(a, streamAnswer("two"))
	ctx, leave := context.WithCancel(t.Context())
	resp := h.request(ctx, h.key, path, streamed)
	_, err := resp.Body.Read(make([]byte, 1))
	require.NoError(t, err)
	leave()
	h.g.calls.Wait()
	close(release)
	assert.Equal(t, "miss", h.cacheOf(streamed))
}

func TestNotCached_PassedByOnError(t *testing.T) {
	for _, g := range []domain.Guard{onInput("refuse", "allow"), modelGuard("grd_m", 20, "output", "refuse", "hold", "allow", "answer")} {
		h := cachedName(t, "user", options{edit: judgeName}, g)
		h.b.Script(fake.Answer{Status: 500, Body: `{}`}, says(passes), says(passes))
		h.a.Script(saying("one"), saying("two"))
		assert.Equal(t, "miss", h.cacheOf(chat))
		assert.Equal(t, "miss", h.cacheOf(chat), "what was not judged is not kept")
		assert.Equal(t, "hit", h.cacheOf(chat))
	}
}

func TestOver1MB_NotStored(t *testing.T) {
	h := cachedName(t, "user", options{})
	big := saying(strings.Repeat("a", respcache.MaxAnswer))
	twiceMiss(t, h, chat, big)
}

func TestHit_MaskedAsSentAndFlagRepeated(t *testing.T) {
	h := cachedName(t, "user", options{},
		guarded("grd_1", 10, "output", "mask", "hold", emails),
		guarded("grd_2", 20, "output", "flag", "hold", `{"detector":"words","words":["secretly"]}`))
	h.a.Script(saying("secretly mail ann@example.com"))
	_, a := h.outcome(chat)
	got, b := h.outcome(chat)
	require.Equal(t, "hit", got)
	assert.Equal(t, a, b)
	assert.Contains(t, b, "[email]")
	assert.NotContains(t, b, "ann@example.com")
	traces := h.traces()
	require.Len(t, traces, 2)
	assert.Contains(t, traces[1].Guards, map[string]any{"guard": "grd_2", "action": "flag", "detector": "words", "stage": "output"})
}

func TestHit_UnderAFullCeiling(t *testing.T) {
	h := cachedName(t, "user", options{})
	h.a.Script(saying("one"))
	require.Equal(t, "miss", h.cacheOf(chat))
	h.publish(func(r *domain.Rows) { r.Ceilings[0].Limit = 1 })
	assert.Equal(t, "hit", h.cacheOf(chat))
	resp, body := h.call(`{"model":"house","messages":[{"role":"user","content":"other"}]}`)
	assert.Equal(t, 429, resp.StatusCode, body)
}

// A cache that does not answer, and an entry that cannot be read, are a miss and nothing else.
func TestCache_UnreachableOrUnreadableIsAMiss(t *testing.T) {
	h := cachedName(t, "user", options{})
	h.a.Script(saying("one"), saying("two"), saying("three"))
	require.Equal(t, "miss", h.cacheOf(chat))
	_, err := h.cache.Client.Run(t.Context(), scribble, nil, h.cache.p+"huginn:{resp}:*")
	require.NoError(t, err)
	_, body := h.outcome(chat)
	assert.Contains(t, body, "two")
	h.g.responses = respcache.Store{Cache: unreachable{h.cache}}
	_, body = h.outcome(chat)
	assert.Contains(t, body, "three")
}

func TestDeletedUser_EntriesGone(t *testing.T) {
	for _, scope := range []string{"user", "shared"} {
		t.Run(scope, func(t *testing.T) {
			h := cachedName(t, scope, options{})
			key, one, two := h.actingKey(t), h.user(t, nil), h.user(t, nil)
			other := `{"model":"house","messages":[{"role":"user","content":"of another"}]}`
			h.a.Script(saying("one"), saying("two"), saying("three"), saying("four"))
			h.as(key, one, chat)
			h.as(key, two, other)
			h.g.calls.Wait()
			store := respcache.Store{Cache: answers{h.cache}}
			for range 2 { // the event may come twice
				require.NoError(t, store.DeleteUser(t.Context(), one))
			}
			_, body := h.as(key, two, other)
			assert.Contains(t, body, "two", "another user's entry stays")
			_, body = h.as(key, one, chat)
			assert.Contains(t, body, "three")
			h.g.calls.Wait()
			_, body = h.as(key, one, chat)
			assert.Contains(t, body, "four", "nothing is kept of a deleted user")
		})
	}
}

// The entries of a user who made many calls go in several short steps, and all of them go.
func TestDeletedUser_ManyEntries(t *testing.T) {
	h := cachedName(t, "shared", options{})
	user, store := h.user(t, nil), respcache.Store{Cache: answers{h.cache}}
	entry := respcache.Entry{Status: 200, Body: []byte("x")}
	for i := range 1100 {
		require.NoError(t, store.Put(t.Context(), respcache.Key("shared", fmt.Sprint(i)), user, entry, time.Hour))
	}
	require.NoError(t, store.DeleteUser(t.Context(), user))
	for i := range 1100 {
		_, found := store.Get(t.Context(), respcache.Key("shared", fmt.Sprint(i)))
		require.False(t, found, i)
	}
}

func TestDeletedUser_DuringACall(t *testing.T) {
	h := cachedName(t, "shared", options{})
	key, one := h.actingKey(t), h.user(t, nil)
	release := make(chan struct{})
	a := saying("late")
	a.Wait = release
	h.a.Script(a, saying("fresh"))
	done := make(chan int)
	go func() { status, _ := h.as(key, one, chat); done <- status }()
	require.Eventually(t, func() bool { return len(h.a.Asked()) == 1 }, time.Minute, time.Millisecond)
	require.NoError(t, respcache.Store{Cache: answers{h.cache}}.DeleteUser(t.Context(), one))
	close(release)
	require.Equal(t, 200, <-done)
	h.g.calls.Wait()
	_, body := h.outcome(chat)
	assert.Contains(t, body, "fresh")
}

func TestContentNeverLogged(t *testing.T) {
	var logs bytes.Buffer
	logx.Setup(&logs, "huginn", true)
	t.Cleanup(func() { logx.Setup(testLog{t}, "huginn", false) })
	h := cachedName(t, "user", options{})
	marker := "marker" + ids.New("tst")
	body := `{"model":"house","messages":[{"role":"user","content":"` + marker + `"}]}`
	h.a.Script(saying(marker))
	h.cacheOf(body)
	require.Equal(t, "hit", h.cacheOf(body))
	_, err := h.cache.Client.Run(t.Context(), scribble, nil, h.cache.p+"huginn:{resp}:*")
	require.NoError(t, err)
	h.a.Script(saying(marker))
	h.cacheOf(body)
	h.g.calls.Wait()
	assert.NotContains(t, logs.String(), marker)
	published, _ := h.traced()
	assert.NotContains(t, published, marker)
}

type testLog struct{ t *testing.T }

func (testLog) Write(b []byte) (int, error) { return len(b), nil }

// scribble makes every value under a pattern unreadable.
var scribble = cache.NewScript("for _, k in ipairs(redis.call('KEYS', ARGV[1])) do redis.call('SET', k, 'x', 'KEEPTTL') end return 0")

// answers is the harness's cache with its own word also before a key that is only read.
type answers struct{ prefixed }

func (a answers) Get(ctx context.Context, key string) (string, bool, error) {
	return a.prefixed.Get(ctx, a.p+key)
}

type unreachable struct{ cache.Client }

func (unreachable) Get(context.Context, string) (string, bool, error) {
	return "", false, errors.New("away")
}

func (unreachable) Run(context.Context, *cache.Script, []string, ...any) (any, error) {
	return nil, errors.New("away")
}

func TestCanonical_StateAndTwice(t *testing.T) {
	for body, want := range map[string]bool{
		`{"model":"m","background":false,"conversation":null}`: true,
		`{"model":"m","background":true}`:                      false,
		`{"a":[{"b":1,"b":2}]}`:                                false,
		`{"a":1} {}`:                                           false,
		`[1]`:                                                  false,
	} {
		_, ok := canonical([]byte(body))
		assert.Equal(t, want, ok, body)
	}
}
