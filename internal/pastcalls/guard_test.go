package pastcalls

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/guards"
)

// An answer with more texts beside each other than the guards take counts as one that cannot be read.
func TestPastGuard_TooManyTexts(t *testing.T) {
	var stream strings.Builder
	for i := range guards.MaxOpen + 1 {
		fmt.Fprintf(&stream, "data: {\"choices\":[{\"index\":%d,\"delta\":{\"content\":\"a\"}}]}\n\n", i)
	}
	for _, action := range []string{"mask", "refuse", "flag"} {
		set, unread := guards.Compile([]domain.Guard{{ID: "grd_1", Kind: "pattern", Stage: "output", Action: action, Config: []byte(`{"detectors":[{"detector":"email"}]}`)}})
		require.Zero(t, unread)
		assert.Equal(t, verdict{skip: notReadable}, answerVerdict(set, stream.String(), true), action)
	}
}

func TestPastGuard_Effects(t *testing.T) {
	stream := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ask ann@exa\"}}]}\n\n" +
		"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"mple.com now\"}}]}\n\ndata: [DONE]\n\n"
	tool := `{"model":"chat","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"f","description":"d","parameters":{"type":"object","properties":{"to":{"type":"string","enum":["ann@example.com"]}}}}}]}`
	for name, x := range map[string]struct {
		call          past
		stage, action string
		effect        string // empty: none
		more          past
	}{
		"refused":                {call("c", "to "+private), "input", "refuse", "refuse", past{"detector": "email"}},
		"masked":                 {call("c", "to "+private), "input", "mask", "mask", past{"detector": "email"}},
		"flagged":                {call("c", "to "+private), "input", "flag", "flag", past{"detector": "email"}},
		"nothing found":          {call("c", "to nobody"), "input", "refuse", "", nil},
		"a mask that cannot be":  {call("c", "", past{"input": tool}), "input", "mask", "refuse", past{"detector": "email", "reason": "not_maskable"}},
		"answer refused":         {call("c", "", past{"output": answered(private)}), "output", "refuse", "refuse", past{"detector": "email"}},
		"answer masked":          {call("c", "", past{"output": answered(private)}), "output", "mask", "mask", past{"detector": "email"}},
		"answer flagged":         {call("c", "", past{"output": answered(private)}), "output", "flag", "flag", past{"detector": "email"}},
		"the question is not it": {call("c", private), "output", "refuse", "", nil},
		"across two events":      {call("c", "", past{"stream": true, "output": stream}), "output", "mask", "mask", past{"detector": "email"}},
		"stream flagged":         {call("c", "", past{"stream": true, "output": stream}), "output", "flag", "flag", past{"detector": "email"}},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t)
			b.saga.keep("one", x.call)
			out := b.ok(guardsPath, emails(x.stage, x.action))
			assert.Equal(t, 1.0, out["tried"], out)
			want := map[string]any{"refuse": 0.0, "mask": 0.0, "flag": 0.0, "change": 0.0}
			if x.effect == "" {
				assert.Empty(t, out["calls"])
			} else {
				want[x.effect] = 1.0
				one := past{"trace": "one", "call": "c", "at": "2026-12-22T10:00:00Z", "effect": x.effect}
				for k, v := range x.more {
					one[k] = v
				}
				assert.Equal(t, []any{one}, out["calls"])
			}
			assert.Equal(t, want, would(t, out))
		})
	}
}

func TestPastGuard_ChunkRunsAsHold(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "", past{"output": answered(private)}))
	out := b.ok(guardsPath, `{"guard":{"title":"d","kind":"pattern","stage":"output","action":"refuse","stream_mode":"chunk","config":{"detectors":[{"detector":"email"}]}}}`)
	assert.Equal(t, []string{"c1"}, spans(out))
}

func TestPastGuard_AlreadyMasked(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "to [email]"), call("c2", "to nobody"), call("c3", "x", past{"output": answered("[email]")}))
	out := b.ok(guardsPath, emails("input", "refuse"))
	assert.Equal(t, 1.0, out["already_masked"])
	assert.Equal(t, 3.0, out["tried"])
	assert.Empty(t, out["calls"])
}

func TestPastGuard_NamesAndSlug(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", private), call("c2", private, past{"model_name": "tiny"}),
		call("c3", private, past{"model_name": "big-model"}), call("c4", private, past{"model_name": "gone"}))
	body := `{"guard":{"title":"d","kind":"pattern","stage":"input","action":"refuse","names":["` + namChat + `"],"config":{"detectors":[{"detector":"email"}]}}}`
	out := b.ok(guardsPath, body)
	assert.Equal(t, []string{"c1", "c3"}, spans(out), "the name, and the slug of a model it holds")
	assert.Equal(t, 2.0, out["tried"])
	assert.Equal(t, 2.0, out["not_applied"])
	// Saga is asked for these names only, so that the newest traces are ones it applies to.
	for _, a := range b.saga.requests("")[:2] {
		assert.Contains(t, a.query, "name=chat&name=big-model")
	}
	// A guard for all names applies to every call.
	assert.Equal(t, 4.0, b.ok(guardsPath, emails("input", "refuse"))["tried"])
	// Vectors hold no text that a model produced.
	b = newBench(t)
	b.saga.keep("one", call("c1", "", past{"door": "embeddings", "input": `{"model":"chat","input":"x"}`, "output": `{"data":[]}`}))
	assert.Equal(t, 1.0, b.ok(guardsPath, emails("output", "refuse"))["not_applied"])
}

func TestPastGuard_ReplacesSaved(t *testing.T) {
	b := newBench(t)
	b.store.rows.Guards = []domain.Guard{{ID: grdOld, Position: 10, Title: "old", Kind: "pattern", Stage: "input", Action: "refuse", StreamMode: "hold",
		OnError: "refuse", Names: []string{}, Enabled: true, Version: 3, Config: json.RawMessage(`{"detectors":[{"detector":"email"}]}`)}}
	b.saga.keep("one", call("c1", private))
	// What is not sent is as it is saved.
	out := b.ok(guardsPath, `{"id":"`+grdOld+`","guard":{"action":"flag"}}`)
	assert.Equal(t, 1.0, would(t, out)["flag"])
	assert.Contains(t, string(b.queue.Sent("")[0].Message.Data), grdOld)
	b.refused(404, "not_found", b.owner, guardsPath, `{"id":"grd_01hzzzzzzzzzzzzzzzzzzzzzzz","guard":{"action":"flag"}}`)
}

func TestPastGuard_DraftIsChecked(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", "hello"))
	for field, body := range map[string]string{
		"config.detectors": guardBody("input", "refuse", ``),
		"guard":            `{"guard":{"nonsense":1}}`,
		"version":          `{"guard":{"version":1,"action":"flag"}}`,
		"names":            `{"guard":{"kind":"pattern","stage":"input","action":"flag","names":["nam_01hzzzzzzzzzzzzzzzzzzzzzzz"],"config":{"detectors":[{"detector":"email"}]}}}`,
	} {
		e := fresh(b).refused(400, "invalid_request", b.owner, guardsPath, body)
		require.Equal(t, field, e["details"].(map[string]any)["field"])
	}
	assert.Empty(t, b.saga.requests(""))
	// A draft needs no title yet.
	fresh(b).ok(guardsPath, `{"guard":{"kind":"pattern","stage":"input","action":"flag","config":{"detectors":[{"detector":"email"}]}}}`)
}
