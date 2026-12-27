package gateway

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"
)

// A key is asked for by its id, once, however many keys there are.
func TestListed_OneRead(t *testing.T) {
	id, gone := ids.New("key"), ids.New("key")
	var asked []string
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked = append(asked, r.URL.RequestURI())
		assert.Equal(t, "Bearer the-token", r.Header.Get("Authorization"))
		if r.URL.Path != "/heimdall/v1/keys/"+id {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = fmt.Fprintf(w, `{"id":%q,"owner_user":null,"scopes":["huginn.call"],"expires_at":"2030-01-02T03:04:05.678Z","revoked_at":null}`, id)
	}))
	t.Cleanup(s.Close)
	x := &Tries{BaseURL: s.URL + "/"}

	got, err := x.listed(t.Context(), "the-token", tryCaller{Kind: "key", Key: id})
	require.NoError(t, err)
	end := int64(1893553445678)
	assert.Equal(t, &keyRecord{KeyID: id, Scopes: []string{"huginn.call"}, ExpiresAt: &end}, got)
	assert.Equal(t, []string{"/heimdall/v1/keys/" + id}, asked)

	asked = nil
	got, err = x.listed(t.Context(), "the-token", tryCaller{Kind: "key", Key: gone})
	require.NoError(t, err)
	assert.Nil(t, got)
	assert.Equal(t, []string{"/heimdall/v1/keys/" + gone}, asked)

	_, err = x.listed(t.Context(), "", tryCaller{Kind: "key", Key: id})
	assert.ErrorIs(t, err, errNotTold, "a request without a token of its own")
}

// Only what Heimdall says plainly counts, also when it tells of what was not asked for.
func TestListed_WhatCounts(t *testing.T) {
	id, user, other := ids.New("key"), ids.New("usr"), ids.New("usr")
	one := func(owner, ends, revoked string) string {
		return `{"id":"` + id + `","owner_user":` + owner + `,"scopes":["huginn.call"],"expires_at":` + ends + `,"revoked_at":` + revoked + `}`
	}
	key, own := tryCaller{Kind: "key", Key: id}, tryCaller{Kind: "user_key", Key: id, User: user}
	for name, x := range map[string]struct {
		k      tryCaller
		status int
		body   string
		there  bool
		told   bool
	}{
		"a key":                     {key, 200, one(`null`, `null`, `null`), true, true},
		"a user's own":              {own, 200, one(`"`+user+`"`, `null`, `null`), true, true},
		"revoked":                   {key, 200, one(`null`, `null`, `"2026-12-24T10:00:00.000Z"`), false, true},
		"a user's, not the house's": {key, 200, one(`"`+user+`"`, `null`, `null`), false, true},
		"another user's":            {own, 200, one(`"`+other+`"`, `null`, `null`), false, true},
		"the house's, not a user's": {own, 200, one(`null`, `null`, `null`), false, true},
		"not allowed to look":       {key, 403, `{}`, false, true},
		"no such key":               {own, 404, `{}`, false, true},
		"an end that is no time":    {key, 200, one(`null`, `"soon"`, `null`), false, false},
		"no key":                    {key, 200, `{}`, false, false},
		"a Heimdall without it":     {key, 405, ``, false, false},
		"an error":                  {key, 500, one(`null`, `null`, `null`), false, false},
		"signed out":                {key, 401, `{}`, false, false},
	} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(x.status)
			_, _ = w.Write([]byte(x.body))
		}))
		got, err := (&Tries{BaseURL: s.URL}).listed(t.Context(), "the-token", x.k)
		s.Close()
		assert.Equal(t, x.there, got != nil, name)
		assert.Equal(t, x.told, err == nil, name)
	}
}

// The reader of credentials judges the record, and a cache that does not answer is no verdict.
func TestAtDoor(t *testing.T) {
	clk := testkit.Clock(time.Now())
	stores := testkit.Cache(clk)
	s := &Tries{Gateway: &Gateway{Config: Config{Tenant: "tnt_1", Clock: clk}}, Published: stores}
	id, before, after := ids.New("key"), clk.Now().Add(-time.Second).UnixMilli(), clk.Now().Add(time.Hour).UnixMilli()
	says := func(actFor string, record *keyRecord) string {
		t.Helper()
		refused, err := s.atDoor(t.Context(), id, actFor, record)
		require.NoError(t, err)
		if refused == nil {
			return ""
		}
		return refused.Code
	}
	assert.Empty(t, says("", &keyRecord{KeyID: id}))
	assert.Empty(t, says("", &keyRecord{KeyID: id, ExpiresAt: &after}))
	assert.Equal(t, "invalid_key", says("", &keyRecord{KeyID: id, ExpiresAt: &before}))
	assert.Equal(t, "invalid_key", says("", nil))
	assert.Equal(t, "forbidden", says(ids.New("usr"), &keyRecord{KeyID: id}))
	_, noted, err := stores.Get(t.Context(), cache.Key("heimdall", "key_used", id))
	require.NoError(t, err)
	assert.False(t, noted, "a try is no use of the key")

	require.NoError(t, stores.Set(t.Context(), cache.Key("heimdall", "revoked", "key", id), "1", 0))
	assert.Equal(t, "invalid_key", says("", &keyRecord{KeyID: id}))
	s.Published = awayCache{}
	_, err = s.atDoor(t.Context(), id, "", &keyRecord{KeyID: id})
	assert.ErrorContains(t, err, "cache_unavailable")
}

// While it is not known what the key is, nothing is certain, neither that the call passes nor that it is refused.
func TestOutcome_KeyNotTold(t *testing.T) {
	for _, refused := range []*errs.Error{nil, errs.New("not_found")} {
		c := &call{trial: &trial{untold: true, steps: []stepSaid{{"access", "refused"}}}}
		outcome, depends := c.outcome(refused)
		assert.Equal(t, "unknown", outcome)
		assert.Equal(t, []string{"key"}, depends)
	}
}

type awayCache struct{ cache.Client }

func (awayCache) Get(context.Context, string) (string, bool, error) {
	return "", false, errs.New("cache_unavailable")
}
