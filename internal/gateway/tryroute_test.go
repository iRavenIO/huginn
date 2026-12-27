package gateway

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
)

func asked(t *testing.T, body string) tryAsk {
	t.Helper()
	var a tryAsk
	require.NoError(t, json.Unmarshal([]byte(body), &a), body)
	return a
}

// What is wrong is named by its place, and never repeated.
func TestTry_AskChecked(t *testing.T) {
	chatOf := func(rest string) string { return `{"door":"openai_chat","body":{},` + rest + `}` }
	as := func(caller string) string { return chatOf(`"caller":` + caller) }
	with := func(rest string) string { return chatOf(`"caller":{"kind":"key"},` + rest) }
	native := func(rest string) string {
		return `{"door":"native","body":{},"caller":{"kind":"key"},` + rest + `}`
	}
	usr, key := ids.New("usr"), ids.New("key")
	for _, x := range [][2]string{
		{"door", `{"door":"zq7","body":{},"caller":{"kind":"key"}}`},
		{"driver", native(`"path":"x"`)},
		{"driver", native(`"path":"x","driver":"` + strings.Repeat("x", 65) + `"`)},
		{"driver", with(`"driver":"fake"`)},
		{"path", native(`"driver":"fake"`)},
		{"path", native(`"driver":"fake","path":"` + strings.Repeat("x", 257) + `"`)},
		{"path", with(`"path":"x"`)},
		{"body", `{"door":"openai_chat","caller":{"kind":"key"}}`},
		{"caller.kind", `{"door":"openai_chat","body":{}}`},
		{"caller.kind", as(`{"kind":"zq7"}`)},
		{"caller.user", as(`{"kind":"user"}`)},
		{"caller.user", as(`{"kind":"user","user":"zq7"}`)},
		{"caller.user", as(`{"kind":"user_key","as":{},"key":"` + key + `"}`)},
		{"caller.key", as(`{"kind":"user","user":"` + usr + `","key":"` + key + `"}`)},
		{"caller.key", as(`{"kind":"key","key":"odk_zq7"}`)},
		{"caller.scopes", as(`{"kind":"user","user":"` + usr + `","scopes":[]}`)},
		{"caller.scopes", as(`{"kind":"key","scopes":["a\nb"]}`)},
		{"caller.scopes", as(`{"kind":"key","scopes":[` + strings.Repeat(`"a",`, 20) + `"a"]}`)},
		{"caller.as", as(`{"kind":"key","as":{}}`)},
		{"caller.as", as(`{"kind":"user","as":{"groups":["zq7"]}}`)},
		{"headers", with(`"headers":{"Authorization":"zq7"}`)},
		{"headers", with(`"headers":{"x-api-key":"zq7"}`)},
		{"headers", with(`"headers":{"odin-user":"zq7"}`)},
		{"headers", with(`"headers":{"odin-policy":"a","Odin-Policy":"b"}`)},
		{"headers", with(`"headers":{"accept":"a\r\nb"}`)},
		{"headers", with(`"headers":{"accept":" a"}`)},
		{"headers", with(`"headers":{"accept":"` + strings.Repeat("a", 257) + `"}`)},
		{"tags", with(`"tags":{"Zq 7":"a"}`)},
		{"tags", with(`"tags":{"a":"` + strings.Repeat("a", 1000) + `"}`)},
		{"tags", with(`"tags":{"a":"","b":"","c":"","d":"","e":"","f":"","g":"","h":"","i":""}`)},
	} {
		a := asked(t, x[1])
		_, err := a.check()
		var e *errs.Error
		require.ErrorAs(t, err, &e, x[1])
		assert.Equal(t, map[string]any{"field": x[0]}, e.Details, x[1])
	}

	a := asked(t, `{"door":"native","driver":"fake","path":"completions","body":null,"caller":{"kind":"key"},
		"headers":{"odin-policy":"split","Accept":"text/plain"},"tags":{"team":"red"}}`)
	h, err := a.check()
	require.NoError(t, err)
	assert.Equal(t, "split", h.Get("Odin-Policy"))
	assert.Equal(t, "text/plain", h.Get("Accept"))
	assert.Equal(t, "red", h.Get("Odin-Tag-Team"))
	assert.Len(t, h, 3)
}

// The caller of a try is what the reader of credentials makes of the real one.
func TestTry_CallerMade(t *testing.T) {
	usr, key := ids.New("usr"), ids.New("key")
	rec := credential.Published{Role: "admin", Groups: []string{"grp_1"}, Attrs: map[string]string{"plan": "gold"}}
	for _, x := range []struct {
		k    tryCaller
		want credential.Caller
	}{
		{tryCaller{Kind: "user", User: usr}, credential.Caller{Kind: "user", User: usr, Role: rec.Role, Groups: rec.Groups, Attrs: rec.Attrs}},
		{tryCaller{Kind: "app", User: usr}, credential.Caller{Kind: "user", User: usr, App: true, Scopes: []string{scope}, Groups: rec.Groups, Attrs: rec.Attrs}},
		{tryCaller{Kind: "user_key", User: usr, Key: key}, credential.Caller{Kind: "key", User: usr, Key: key, Scopes: []string{scope}, Groups: rec.Groups}},
		{tryCaller{Kind: "key", User: usr, Key: key}, credential.Caller{Kind: "key", User: usr, Key: key, Scopes: []string{scope, credential.ActForUser},
			ActingRole: rec.Role, Groups: rec.Groups, Attrs: rec.Attrs}},
		{tryCaller{Kind: "key", User: usr, Key: key, Scopes: []string{}}, credential.Caller{Kind: "key", User: usr, Key: key, Scopes: []string{},
			ActingRole: rec.Role, Groups: rec.Groups, Attrs: rec.Attrs}},
	} {
		x.want.Tenant = "tnt_1"
		assert.Equal(t, x.want, x.k.caller("tnt_1", rec), x.k)
	}
	alone := tryCaller{Kind: "key"}.caller("tnt_1", credential.Published{})
	assert.Empty(t, alone.User)
	assert.True(t, ids.Valid(alone.Key, "key"))
	made := tryCaller{Kind: "user_key", As: &tryAs{}}.caller("tnt_1", credential.Published{})
	assert.True(t, ids.Valid(made.User, "usr"))
	assert.True(t, ids.Valid(made.Key, "key"))
}
