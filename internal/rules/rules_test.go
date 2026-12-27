package rules

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/domain"
)

func rule(t *testing.T, id, when, then string) Rule {
	t.Helper()
	r, err := Parse(domain.Rule{ID: id, When: json.RawMessage(when), Then: json.RawMessage(then), Enabled: true})
	require.NoError(t, err, "%s %s", when, then)
	return r
}

var full = Input{Name: "house", Door: "openai_chat", Stream: true, HasTools: true, HasImages: true, InputTokens: 100,
	Caller: "user", User: &User{Role: "admin", Groups: []string{"grp_a", "grp_b"},
		Attrs: map[string]string{"plan": "pro", "seats": "12.5"}},
	Key: "key_1", Tags: map[string]string{"team": "red", "n": "-3"}}

// check asks whether one condition holds for the call of full, or for one without anything optional.
func check(t *testing.T, field, op, value string, on Input, want bool) {
	t.Helper()
	r := rule(t, "rul_1", `[{"field":"`+field+`","op":"`+op+`","value":`+value+`}]`, `{"refuse":"no"}`)
	assert.Equal(t, want, Match(r, Facts(on)), "%s %s %s", field, op, value)
}

type at struct {
	op, value string
	want      bool
}

func field(t *testing.T, name string, cases ...at) {
	t.Helper()
	for _, c := range cases {
		check(t, name, c.op, c.value, full, c.want)
	}
}

func text(t *testing.T, name, have string) {
	t.Helper()
	q := `"` + have + `"`
	field(t, name, at{"eq", q, true}, at{"eq", `"x"`, false}, at{"ne", `"x"`, true}, at{"ne", q, false},
		at{"in", `["x",` + q + `]`, true}, at{"in", `["x"]`, false}, at{"not_in", `["x"]`, true}, at{"not_in", `[` + q + `]`, false},
		at{"exists", "true", true}, at{"exists", "false", false})
}

func boolean(t *testing.T, name string) {
	t.Helper()
	field(t, name, at{"eq", "true", true}, at{"eq", "false", false}, at{"ne", "false", true}, at{"in", "[true]", true},
		at{"not_in", "[true]", false}, at{"exists", "true", true})
}

func TestMatch_name(t *testing.T)       { text(t, "name", "house") }
func TestMatch_door(t *testing.T)       { text(t, "door", "openai_chat") }
func TestMatch_caller(t *testing.T)     { text(t, "caller", "user") }
func TestMatch_user_role(t *testing.T)  { text(t, "user.role", "admin") }
func TestMatch_key_id(t *testing.T)     { text(t, "key.id", "key_1") }
func TestMatch_user_attr(t *testing.T)  { text(t, "user.attr.plan", "pro") }
func TestMatch_tag(t *testing.T)        { text(t, "tag.team", "red") }
func TestMatch_stream(t *testing.T)     { boolean(t, "stream") }
func TestMatch_has_tools(t *testing.T)  { boolean(t, "has_tools") }
func TestMatch_has_images(t *testing.T) { boolean(t, "has_images") }

func TestMatch_input_tokens(t *testing.T) {
	field(t, "input_tokens", at{"eq", "100", true}, at{"eq", "101", false}, at{"ne", "101", true},
		at{"in", "[1,100]", true}, at{"not_in", "[1]", true}, at{"gt", "99", true}, at{"gt", "100", false},
		at{"lt", "100.5", true}, at{"lt", "100", false}, at{"exists", "true", true})
}

// A list matches "in" when any member is in the value, and "not_in" when none is. "eq" is the same members.
func TestMatch_user_groups(t *testing.T) {
	field(t, "user.groups", at{"in", `["grp_b"]`, true}, at{"in", `["grp_c"]`, false}, at{"not_in", `["grp_c"]`, true},
		at{"not_in", `["grp_b","grp_c"]`, false}, at{"eq", `["grp_b","grp_a"]`, true}, at{"eq", `["grp_a"]`, false},
		at{"ne", `["grp_a"]`, true}, at{"exists", "true", true})
}

func TestMatch_eq(t *testing.T) {
	check(t, "name", "eq", `"house"`, full, true)
	check(t, "name", "eq", `"House"`, full, false)
}

func TestMatch_ne(t *testing.T) {
	check(t, "name", "ne", `"other"`, full, true)
	check(t, "name", "ne", `"house"`, full, false)
}

func TestMatch_in(t *testing.T) {
	check(t, "door", "in", `["embeddings","openai_chat"]`, full, true)
	check(t, "door", "in", `[]`, full, false)
}

func TestMatch_not_in(t *testing.T) {
	check(t, "door", "not_in", `["embeddings"]`, full, true)
	check(t, "door", "not_in", `["openai_chat"]`, full, false)
}

// gt and lt take an attribute or tag as a decimal number, and are false for one that is not.
func TestMatch_gt(t *testing.T) {
	check(t, "user.attr.seats", "gt", "12", full, true)
	check(t, "user.attr.seats", "gt", "12.5", full, false)
	check(t, "tag.n", "gt", "-4", full, true)
	for _, bad := range []string{"", "pro", "1e3", "0x10", "Inf", "NaN", "1,5", " 5", "+5", "5.", ".5", "1_000"} {
		on := full
		on.Tags = map[string]string{"n": bad}
		check(t, "tag.n", "gt", "-1000000", on, false)
		check(t, "tag.n", "lt", "1000000", on, false)
	}
}

func TestMatch_lt(t *testing.T) {
	check(t, "user.attr.seats", "lt", "13", full, true)
	check(t, "tag.n", "lt", "-3", full, false)
}

func TestMatch_exists(t *testing.T) {
	check(t, "tag.team", "exists", "true", full, true)
	check(t, "tag.other", "exists", "true", full, false)
	check(t, "tag.other", "exists", "false", full, true)
}

func TestMissingFieldIsFalse_ExceptExists(t *testing.T) {
	bare := Input{Name: "house", Door: "openai_chat", Caller: "key"}
	for _, f := range []string{"user.role", "user.groups", "user.attr.plan", "key.id", "tag.team"} {
		value, list := `"x"`, `["x"]`
		if f == "user.groups" {
			value = `["x"]`
		}
		check(t, f, "eq", value, bare, false)
		check(t, f, "ne", value, bare, false)
		check(t, f, "in", list, bare, false)
		check(t, f, "not_in", list, bare, false)
		check(t, f, "exists", "true", bare, false)
		check(t, f, "exists", "false", bare, true)
	}
	// A user without a group has the list, empty.
	none := bare
	none.User = &User{Groups: []string{}}
	check(t, "user.groups", "not_in", `["x"]`, none, true)
	check(t, "user.role", "exists", "false", none, true)
}

// A user's own key has the user.* fields of its user, as an installation key that names a user does.
func TestMatch_UserOfAKey(t *testing.T) {
	own := full
	own.Caller = "user_key"
	check(t, "user.role", "eq", `"admin"`, own, true)
	named := full
	named.Caller = "key"
	check(t, "user.role", "eq", `"admin"`, named, true)
}

func TestFirstMatchWins(t *testing.T) {
	list := []Rule{
		rule(t, "rul_1", `[{"field":"name","op":"eq","value":"x"}]`, `{"refuse":"one"}`),
		rule(t, "rul_2", `[{"field":"name","op":"eq","value":"house"},{"field":"stream","op":"eq","value":true}]`, `{"use_name":"b"}`),
		rule(t, "rul_3", `[]`, `{"refuse":"three"}`),
	}
	got, checked := Evaluate(list, Facts(full))
	require.NotNil(t, got)
	assert.Equal(t, "rul_2", got.ID)
	zero := 0
	assert.Equal(t, []Checked{{Rule: "rul_1", Failed: &zero}, {Rule: "rul_2", Matched: true}}, checked)

	got, checked = Evaluate(list[:2], Facts(Input{Name: "house"}))
	assert.Nil(t, got)
	one := 1
	assert.Equal(t, []Checked{{Rule: "rul_1", Failed: &zero}, {Rule: "rul_2", Failed: &one}}, checked)
}

// A rule of a newer version matches nothing and stops nothing.
func TestEvaluate_UnreadableMatchesNothing(t *testing.T) {
	list, unread := Compile([]domain.Rule{
		{ID: "rul_1", When: json.RawMessage(`[{"field":"moon.phase","op":"eq","value":"full"}]`), Then: json.RawMessage(`{"refuse":"no"}`)},
		{ID: "rul_2", When: json.RawMessage(`[]`), Then: json.RawMessage(`{"charge_twice":true}`)},
		{ID: "rul_3", When: json.RawMessage(`[]`), Then: json.RawMessage(`{"refuse":"yes"}`)},
	})
	assert.Equal(t, []string{"rul_1", "rul_2"}, unread)
	got, checked := Evaluate(list, Facts(full))
	require.NotNil(t, got)
	assert.Equal(t, "rul_3", got.ID)
	assert.Equal(t, []Checked{{Rule: "rul_1", Unreadable: true}, {Rule: "rul_2", Unreadable: true}, {Rule: "rul_3", Matched: true}}, checked)
}

func TestParse_Refused(t *testing.T) {
	for _, when := range []string{
		`null`, `{}`, `[{}]`, `[{"field":"name","op":"eq"}]`, `[{"field":"name","op":"like","value":"a"}]`,
		`[{"field":"body","op":"eq","value":"a"}]`, `[{"field":"tag.","op":"eq","value":"a"}]`,
		`[{"field":"tag.A","op":"eq","value":"a"}]`, `[{"field":"name","op":"eq","value":1}]`,
		`[{"field":"name","op":"eq","value":"a","more":1}]`, `[{"field":"stream","op":"eq","value":"true"}]`,
		`[{"field":"input_tokens","op":"eq","value":"1"}]`, `[{"field":"input_tokens","op":"gt","value":"1"}]`,
		`[{"field":"input_tokens","op":"gt","value":1e999}]`, `[{"field":"name","op":"in","value":"a"}]`,
		`[{"field":"name","op":"in","value":[1]}]`, `[{"field":"name","op":"exists","value":"yes"}]`,
		`[{"field":"user.attr.x","op":"eq","value":5}]`, `[{"field":"user.groups","op":"eq","value":"a"}]`,
		`[{"field":"name","op":"eq","value":null}]`,
		`[{"field":"name","op":"gt","value":1}]`, `[{"field":"door","op":"lt","value":1}]`, `[{"field":"caller","op":"gt","value":1}]`,
		`[{"field":"stream","op":"gt","value":1}]`, `[{"field":"has_tools","op":"lt","value":1}]`,
		`[{"field":"has_images","op":"gt","value":1}]`, `[{"field":"user.role","op":"gt","value":1}]`,
		`[{"field":"user.groups","op":"lt","value":1}]`, `[{"field":"key.id","op":"gt","value":1}]`,
	} {
		_, err := Parse(domain.Rule{When: json.RawMessage(when), Then: json.RawMessage(`{"refuse":"no"}`)})
		assert.Error(t, err, when)
	}
	for _, then := range []string{`{}`, `null`, `{"refuse":""}`, `{"refuse":"Not Short"}`, `{"refuse":"no","use_name":"a"}`,
		`{"use_name":""}`, `{"use_policy":"random"}`, `{"use_name":1}`, `{"other":"x"}`} {
		_, err := Parse(domain.Rule{When: json.RawMessage(`[]`), Then: json.RawMessage(then)})
		assert.Error(t, err, then)
	}
}

func TestReadTags(t *testing.T) {
	h := http.Header{}
	h.Set("Odin-Tag-Team_1", "red")
	h.Set("Content-Type", "x")
	h.Set("Odin-Tag-long", strings.Repeat("é", 64))
	got, bad := ReadTags(h)
	assert.Empty(t, bad)
	assert.Equal(t, map[string]string{"team_1": "red", "long": strings.Repeat("é", 64)}, got)
	for name, set := range map[string]func(http.Header){
		"odin-tag-long":                       func(h http.Header) { h.Set("Odin-Tag-long", strings.Repeat("a", 65)) },
		"odin-tag-a-b":                        func(h http.Header) { h.Set("Odin-Tag-a-b", "x") },
		"odin-tag-":                           func(h http.Header) { h["Odin-Tag-"] = []string{"x"} },
		"odin-tag-" + strings.Repeat("a", 33): func(h http.Header) { h.Set("Odin-Tag-"+strings.Repeat("a", 33), "x") },
		"odin-tag-i": func(h http.Header) {
			for _, n := range strings.Split("abcdefghi", "") {
				h.Set("Odin-Tag-"+n, "x")
			}
		},
	} {
		h := http.Header{}
		set(h)
		_, bad := ReadTags(h)
		assert.Equal(t, name, bad)
	}
}

// A past call lacks some fields. A rule that depends on one of them is neither matched nor passed over.
func TestJudge_UnknownIsNotFalse(t *testing.T) {
	unknown := func(field string) ([]any, bool) {
		switch field {
		case "user.role":
			return nil, true
		case "caller":
			return []any{"user_key", "key"}, true
		}
		return nil, false
	}
	facts := map[string]any{"name": "chat", "stream": true}
	for when, want := range map[string]struct {
		matches bool
		field   string
	}{
		`[{"field":"name","op":"eq","value":"chat"}]`:                                                  {true, ""},
		`[{"field":"user.role","op":"ne","value":"admin"}]`:                                            {false, "user.role"},
		`[{"field":"user.role","op":"exists","value":false}]`:                                          {false, "user.role"},
		`[{"field":"user.role","op":"eq","value":"admin"},{"field":"stream","op":"eq","value":false}]`: {false, ""},
		`[{"field":"caller","op":"ne","value":"user"}]`:                                                {true, ""},
		`[{"field":"caller","op":"eq","value":"user"}]`:                                                {false, ""},
		`[{"field":"caller","op":"eq","value":"key"}]`:                                                 {false, "caller"},
	} {
		r, err := Parse(domain.Rule{ID: "r", When: json.RawMessage(when), Then: json.RawMessage(`{"refuse":"no"}`)})
		require.NoError(t, err)
		matches, field := r.Judge(unknown, facts)
		require.Equal(t, want.matches, matches, when)
		require.Equal(t, want.field, field, when)
		first, open := EvaluatePast([]Rule{r}, unknown, facts)
		require.Equal(t, want.matches, first != nil, when)
		require.Equal(t, want.field, open, when)
	}
	// One name that matches for certain settles it, whatever another would say.
	r, err := Parse(domain.Rule{ID: "r", When: json.RawMessage(`[{"field":"name","op":"eq","value":"chat"}]`), Then: json.RawMessage(`{"refuse":"no"}`)})
	require.NoError(t, err)
	matches, field := r.Judge(unknown, map[string]any{"name": "slug"}, facts)
	require.True(t, matches)
	require.Empty(t, field)
}

// A list that is known in part: only what the rest cannot change is certain.
func TestJudge_ListKnownInPart(t *testing.T) {
	unknown := func(field string) ([]any, bool) { return []any{Some{"a", "b"}}, field == "user.groups" }
	for when, want := range map[string][2]bool{ // matches, open
		`{"op":"in","value":["a"]}`:         {true, false},
		`{"op":"in","value":["c"]}`:         {false, true},
		`{"op":"not_in","value":["a"]}`:     {false, false},
		`{"op":"not_in","value":["c"]}`:     {false, true},
		`{"op":"exists","value":true}`:      {true, false},
		`{"op":"eq","value":["a","b"]}`:     {false, true},
		`{"op":"eq","value":["a","b","c"]}`: {false, true},
		`{"op":"eq","value":["a"]}`:         {false, false},
		`{"op":"ne","value":["a"]}`:         {true, false},
	} {
		r := rule(t, "r", `[{"field":"user.groups",`+when[1:]+`]`, `{"refuse":"no"}`)
		matches, open := r.Judge(unknown, map[string]any{"user.groups": []string{"a", "b"}})
		require.Equal(t, want, [2]bool{matches, open != ""}, when)
	}
}
