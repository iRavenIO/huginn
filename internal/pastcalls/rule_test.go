package pastcalls

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/iRavenIO/huginn/internal/domain"
)

func saved(id string, position int64, when, then string) domain.Rule {
	return domain.Rule{ID: id, Position: position, Title: "saved", When: json.RawMessage(when), Then: json.RawMessage(then), Enabled: true, Version: 1}
}

const isChat = `[{"field":"name","op":"eq","value":"chat"}]`

func TestPastRule_Effects(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "x"), call("c2", "x", past{"input": `{"model":"tiny","messages":[]}`, "model_name": "tiny"}))
	out := b.ok(rulesPath, ruleBody(isChat, `{"refuse":"no"}`))
	assert.Equal(t, 1.0, would(t, out)["refuse"])
	assert.Equal(t, []any{past{"trace": "one", "call": "c1", "at": "2026-12-22T10:00:00Z", "effect": "refuse"}}, out["calls"])
	assert.Equal(t, 2.0, out["tried"])
	out = b.ok(rulesPath, ruleBody(isChat, `{"use_name":"tiny"}`))
	assert.Equal(t, 1.0, would(t, out)["change"])
}

func TestPastRule_OnlyADifferenceCounts(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "x"))
	b.store.rows.Rules = []domain.Rule{saved(rulOld, 10, isChat, `{"use_name":"tiny"}`)}
	// The draft stands last, and the saved rule matches before it.
	assert.Empty(t, b.ok(rulesPath, ruleBody(`[]`, `{"refuse":"no"}`))["calls"])
	// Before it, it counts.
	assert.Equal(t, []string{"c1"}, spans(b.ok(rulesPath, ruleBody(`[]`, `{"refuse":"no"}`, `,"position":10`))))
	// Before it with the same result, nothing changes.
	assert.Empty(t, b.ok(rulesPath, ruleBody(`[]`, `{"use_name":"tiny"}`, `,"position":1`))["calls"])
}

func TestPastRule_ReplacesSaved(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "x"))
	b.store.rows.Rules = []domain.Rule{saved(rulOld, 10, isChat, `{"use_name":"tiny"}`), saved(rulTwo, 20, `[]`, `{"use_policy":"cheapest"}`)}
	// Switched off, the next rule decides.
	out := b.ok(rulesPath, `{"id":"`+rulOld+`","rule":{"enabled":false}}`)
	assert.Equal(t, 1.0, would(t, out)["change"])
	assert.Empty(t, b.ok(rulesPath, `{"id":"`+rulOld+`","rule":{"title":"another"}}`)["calls"])
	assert.Equal(t, 1.0, would(t, b.ok(rulesPath, `{"id":"`+rulOld+`","rule":{"then":{"refuse":"no"}}}`))["refuse"])
	b.refused(404, "not_found", b.owner, rulesPath, `{"id":"`+rulOld[:len(rulOld)-1]+`z","rule":{"enabled":false}}`)
}

func TestPastRule_AskedNameNotServedName(t *testing.T) {
	b := newBench(t)
	// It asked for chat, and a rule of that time gave it tiny.
	led := call("c1", "x", past{"model_name": "tiny", "name": "tiny", "rule": rulOld})
	b.saga.keep("one", led)
	assert.Equal(t, []string{"c1"}, spans(b.ok(rulesPath, ruleBody(isChat, `{"refuse":"no"}`))))
	assert.Empty(t, b.ok(rulesPath, ruleBody(`[{"field":"name","op":"eq","value":"tiny"}]`, `{"refuse":"no"}`))["calls"])
	// Without the question nobody knows what was asked for.
	b = newBench(t)
	b.saga.keep("one", call("c1", "", led, past{"input": ""}))
	out := b.ok(rulesPath, ruleBody(isChat, `{"refuse":"no"}`))
	assert.Equal(t, map[string]any{"not_kept": 1.0}, skipped(out))
}

func TestPastRule_Slug(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "", past{"input": `{"model":"big-model","messages":[]}`, "model_name": "big-model"}))
	assert.Equal(t, []string{"c1"}, spans(b.ok(rulesPath, ruleBody(isChat, `{"refuse":"no"}`))))
}

func TestPastRule_FactsAreEnough(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "", past{"input": "", "output": "", "tags": past{"team": "a"}}))
	for _, when := range []string{isChat, `[{"field":"door","op":"eq","value":"openai_chat"}]`, `[{"field":"user.groups","op":"in","value":["grp_a"]}]`,
		`[{"field":"tag.team","op":"eq","value":"a"},{"field":"stream","op":"eq","value":false}]`} {
		assert.Equal(t, []string{"c1"}, spans(fresh(b).ok(rulesPath, ruleBody(when, `{"refuse":"no"}`))), when)
	}
	for _, when := range []string{`[{"field":"input_tokens","op":"gt","value":0}]`, `[{"field":"has_tools","op":"eq","value":false}]`} {
		out := fresh(b).ok(rulesPath, ruleBody(when, `{"refuse":"no"}`))
		assert.Equal(t, map[string]any{"not_kept": 1.0}, skipped(out), when)
	}
}

func TestPastRule_FromTheQuestion(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "a question of some length"),
		call("c2", "", past{"input": `{"model":"chat","messages":[{"role":"user","content":"x"}],"tools":[{"type":"function","function":{"name":"f","parameters":{}}}]}`}))
	assert.Equal(t, []string{"c2"}, spans(b.ok(rulesPath, ruleBody(`[{"field":"has_tools","op":"eq","value":true}]`, `{"refuse":"no"}`))))
	assert.Equal(t, []string{"c1", "c2"}, spans(b.ok(rulesPath, ruleBody(`[{"field":"input_tokens","op":"gt","value":0}]`, `{"refuse":"no"}`))))
}

func TestPastRule_UnknownRoleIsNotFalse(t *testing.T) {
	admins := `[{"field":"user.role","op":"ne","value":"admin"}]`
	for name, x := range map[string]struct {
		call  past
		when  string
		calls []string
		skip  map[string]any
	}{
		"a role":                  {call("c1", "x"), admins, nil, past{"user_facts": 1.0}},
		"an attribute":            {call("c1", "x"), `[{"field":"user.attr.team","op":"exists","value":false}]`, nil, past{"user_facts": 1.0}},
		"another condition fails": {call("c1", "x"), `[{"field":"user.role","op":"eq","value":"admin"},{"field":"door","op":"eq","value":"embeddings"}]`, nil, past{}},
		"no user, so no role":     {call("c1", "x", past{"user": "", "caller": "key", "key": "key_1", "groups": nil}), admins, nil, past{}},
		"whose key":               {call("c1", "x", past{"caller": "user_key"}), `[{"field":"caller","op":"eq","value":"key"}]`, nil, past{"user_facts": 1.0}},
		"a key, whoever's":        {call("c1", "x", past{"caller": "user_key"}), `[{"field":"caller","op":"ne","value":"user"}]`, []string{"c1"}, past{}},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t)
			b.saga.keep("one", x.call)
			out := b.ok(rulesPath, ruleBody(x.when, `{"refuse":"no"}`))
			assert.Equal(t, x.calls, spans(out))
			assert.Equal(t, x.skip, skipped(out))
		})
	}
	// A saved rule before the draft that needs the role hides what the draft would do.
	b := newBench(t)
	b.saga.keep("one", call("c1", "x"))
	b.store.rows.Rules = []domain.Rule{saved(rulOld, 10, admins, `{"use_name":"tiny"}`)}
	assert.Equal(t, past{"user_facts": 1.0}, skipped(b.ok(rulesPath, ruleBody(isChat, `{"refuse":"no"}`))))
	// A draft that does not match changes nothing, whatever that rule says.
	assert.Equal(t, 1.0, b.ok(rulesPath, ruleBody(`[{"field":"name","op":"eq","value":"tiny"}]`, `{"refuse":"no"}`))["tried"])
}

func TestPastRule_DraftIsChecked(t *testing.T) {
	b := newBench(t)
	for field, body := range map[string]string{
		"then":          ruleBody(`[]`, `{}`),
		"when":          ruleBody(`[{"field":"nonsense","op":"eq","value":1}]`, `{"refuse":"no"}`),
		"then.use_name": ruleBody(`[]`, `{"use_name":"nobody"}`),
		"position":      ruleBody(`[]`, `{"refuse":"no"}`, `,"position":-1`),
	} {
		e := fresh(b).refused(400, "invalid_request", b.owner, rulesPath, body)
		assert.Equal(t, field, e["details"].(map[string]any)["field"])
	}
}
