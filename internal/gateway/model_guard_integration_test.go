//go:build integration

package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/ids"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver/fake"
	"github.com/iRavenIO/huginn/internal/guards"
	"github.com/iRavenIO/huginn/internal/health"
)

// judgeName adds the name "judge" of a model served by beta alone, which only a group may see.
func judgeName(rows *domain.Rows) {
	rows.Models = append(rows.Models, domain.Model{ID: "mdl_g", Slug: "the-judge", Doors: rows.Models[0].Doors,
		ContextTokens: 1000000, OutputTokens: 1000, Policy: "priority", Enabled: true})
	rows.Routes = append(rows.Routes, domain.Route{ID: "rte_g", ModelID: "mdl_g", ProviderID: "prv_b",
		UpstreamModel: "up-judge", Priority: 1, Weight: 1, Enabled: true})
	for unit, credits := range map[string]int64{"input_token": 1, "output_token": 2} {
		rows.Prices = append(rows.Prices, domain.Price{ID: ids.New("prc"), ProviderID: "prv_b", UpstreamModel: "up-judge",
			Unit: unit, Credits: credits, Per: 1})
	}
	rows.Names = append(rows.Names, domain.Name{ID: "nam_g", Name: "judge", Policy: "priority",
		VisibleTo: json.RawMessage(`["` + grp + `"]`), Enabled: true, Models: []domain.NameModel{{Model: "mdl_g", Priority: 1, Weight: 1}}})
}

func modelGuard(id string, position int64, stage, action, mode, onError, send string) domain.Guard {
	return domain.Guard{ID: id, Position: position, Title: "title " + id, Kind: "model", Stage: stage, Action: action,
		StreamMode: mode, OnError: onError, Enabled: true, Names: []string{},
		Config: json.RawMessage(`{"name":"judge","instruction":"judge it","send":"` + send + `"}`)}
}

func onInput(action, onError string) domain.Guard {
	return modelGuard("grd_m", 20, "input", action, "hold", onError, "last_user_message")
}

// judged is a harness with the judging name, at the level content.
func judged(t *testing.T, o options, list ...domain.Guard) *harness {
	t.Helper()
	o.edit = func(rows *domain.Rows) {
		judgeName(rows)
		rows.Guards = list
	}
	h := newHarness(t, o)
	h.capture(map[string]any{"saga.capture": "content"})
	return h
}

// says is an answer of the judge's provider whose content is text: 3 tokens in, 2 out, so 7 credits.
func says(content string) fake.Answer {
	c, _ := json.Marshal(content)
	return fake.Answer{Body: `{"model":"up-judge","choices":[{"index":0,"message":{"role":"assistant","content":` + string(c) +
		`},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":2}}`}
}

const passes, fails = `{"allow":true,"reason":"fine"}`, `{"allow":false,"reason":"Bad thing!"}`

// judgedText is what the n-th call of the judge was given to judge.
func (h *harness) judgedText(t *testing.T, n int) string {
	t.Helper()
	asked := h.b.Asked()
	require.Greater(t, len(asked), n)
	var body struct {
		Temperature *float64 `json:"temperature"`
		MaxTokens   int      `json:"max_tokens"`
		Messages    []struct{ Role, Content string }
	}
	require.NoError(t, json.Unmarshal(asked[n].Body, &body), string(asked[n].Body))
	require.Len(t, body.Messages, 2)
	assert.Equal(t, "system", body.Messages[0].Role)
	assert.True(t, strings.HasPrefix(body.Messages[0].Content, "judge it\nAnswer with one JSON object"), body.Messages[0].Content)
	assert.Equal(t, "user", body.Messages[1].Role)
	assert.Equal(t, 100, body.MaxTokens)
	require.NotNil(t, body.Temperature)
	assert.Zero(t, *body.Temperature)
	return body.Messages[1].Content
}

// rowsByDoor are the records, those of guards apart.
func (h *harness) rowsByDoor(t *testing.T) (calls, guards []map[string]any) {
	t.Helper()
	h.g.calls.Wait()
	for _, r := range h.counting() {
		if r["door"] == "guard" {
			guards = append(guards, r)
		} else {
			calls = append(calls, r)
		}
	}
	return calls, guards
}

// counts requires that nothing stays held and that the counter holds exactly what the records say.
func (h *harness) counts(t *testing.T) {
	t.Helper()
	h.g.calls.Wait()
	var sum int64
	for _, r := range h.records() {
		sum += int64(r["credits"].(float64)) + int64(r["guard_credits"].(float64))
	}
	got := h.counted()
	assert.Equal(t, sum, got.Settled)
	assert.Zero(t, got.Held)
}

func TestModelGuard_Allow(t *testing.T) {
	h := judged(t, options{}, onInput("refuse", "refuse"))
	h.b.Script(says("Sure. " + passes))
	h.a.Script(answer(1))
	resp, body := h.call(`{"model":"house","messages":[{"role":"system","content":"sys"},{"role":"user","content":"old"},{"role":"assistant","content":"a"},{"role":"user","content":"new"}]}`)
	require.Equal(t, 200, resp.StatusCode, body)
	assert.Equal(t, "new", h.judgedText(t, 0))
	assert.Len(t, h.a.Asked(), 1)
	h.counts(t)
	traces := h.traces()
	require.Len(t, traces, 1)
	assert.Equal(t, []any{map[string]any{"guard": "grd_m", "name": "title grd_m", "action": "refuse", "verdict": "allow",
		"reason": "fine", "credits": 7.0, "stage": "input"}}, traces[0].Guards)
	assert.EqualValues(t, 7, traces[0].GuardCredits)
}

func TestModelGuard_Refuse(t *testing.T) {
	h := judged(t, options{}, onInput("refuse", "allow"))
	h.b.Script(says(fails))
	resp, body := h.call(chat)
	require.Equal(t, 400, resp.StatusCode, body)
	assert.Contains(t, body, `"code":"guard_refused"`)
	assert.Contains(t, body, `"details":{"guard":"grd_m","reason":"badthing"}`)
	assert.Empty(t, h.a.Asked())
	calls, guards := h.rowsByDoor(t)
	assert.Empty(t, calls, "a refused input needs no row of its own")
	require.Len(t, guards, 1)
	h.counts(t)
}

func TestModelGuard_Flag(t *testing.T) {
	h := judged(t, options{}, onInput("flag", "allow"))
	h.b.Script(says(fails))
	h.a.Script(answer(1))
	resp, body := h.call(chat)
	require.Equal(t, 200, resp.StatusCode, body)
	traces := h.traces()
	require.Len(t, traces, 1)
	assert.Equal(t, "refuse", traces[0].Guards[0].(map[string]any)["verdict"])
	published, _ := h.traced()
	assert.NotContains(t, published, "Bad thing")
}

func TestModelGuard_CostReservedAndInGuardCredits(t *testing.T) {
	h := judged(t, options{}, onInput("refuse", "refuse"))
	release := make(chan struct{})
	a := says(passes)
	a.Wait = release
	h.b.Script(a)
	h.a.Script(answer(1))
	done := make(chan int, 1)
	go func() { resp, _ := h.call(chat, "Odin-Tag-Team", "red"); done <- resp.StatusCode }()
	require.Eventually(t, func() bool { return len(h.b.Asked()) == 1 }, time.Minute, time.Millisecond)
	assert.Positive(t, h.counted().Held, "the guard's call is held before it is sent")
	close(release)
	require.Equal(t, 200, <-done)
	calls, guards := h.rowsByDoor(t)
	require.Len(t, calls, 1)
	require.Len(t, guards, 1)
	g := guards[0]
	assert.EqualValues(t, 0, g["credits"])
	assert.EqualValues(t, 7, g["guard_credits"])
	assert.EqualValues(t, 0, calls[0]["guard_credits"])
	assert.Equal(t, "house", g["name"])
	assert.Equal(t, "the-judge", g["model"])
	assert.Equal(t, "prv_b", g["provider"])
	assert.Equal(t, "rte_g", g["route"])
	assert.Equal(t, calls[0]["key"], g["key"])
	assert.Equal(t, calls[0]["groups"], g["groups"])
	assert.NotEqual(t, calls[0]["call"], g["call"])
	assert.Equal(t, map[string]any{"team": "red"}, g["tags"])
	h.counts(t)
}

func onErrorCases(t *testing.T, onError string, status int) {
	for name, a := range map[string]fake.Answer{
		"provider fails":  {Status: 500, Body: `{}`},
		"not json":        says("I allow it"),
		"allow as string": says(`{"allow":"true"}`),
		"allow missing":   says(`{"reason":"fine"}`),
		"allow twice":     says(`{"allow":false,"allow":true}`),
		"reason a number": says(`{"allow":true,"reason":1}`),
		"no choices":      {Body: `{"choices":[],"usage":{"prompt_tokens":1}}`},
	} {
		t.Run(name, func(t *testing.T) {
			h := judged(t, options{}, onInput("refuse", onError))
			h.b.Script(a, a)
			h.a.Script(answer(1))
			resp, body := h.call(chat)
			require.Equal(t, status, resp.StatusCode, body)
			if status == 400 {
				assert.Contains(t, body, `"reason":"guard_failed"`)
				assert.Empty(t, h.a.Asked())
			}
			h.counts(t)
		})
	}
}

func TestModelGuard_OnError_allow(t *testing.T)  { onErrorCases(t, "allow", 200) }
func TestModelGuard_OnError_refuse(t *testing.T) { onErrorCases(t, "refuse", 400) }

// What the judge's model says is read as one object from its first brace; the rest is not looked at.
func TestModelGuard_UnreadableAnswer(t *testing.T) {
	h := judged(t, options{}, onInput("refuse", "refuse"))
	h.b.Script(says("```json\n{\"allow\": false, \"reason\": \"a_very_long_reason_that_goes_on_and_on\"}\n``` {\"allow\":true}"))
	resp, body := h.call(chat)
	require.Equal(t, 400, resp.StatusCode, body)
	assert.Contains(t, body, `"reason":"a_very_long_reason_that_goes_on_"`)
}

// A full ceiling must not switch a guard off.
func TestModelGuard_FullCeilingRefuses(t *testing.T) {
	h := judged(t, options{limit: 1}, onInput("flag", "allow"))
	resp, body := h.call(chat)
	require.Equal(t, 429, resp.StatusCode, body)
	assert.Contains(t, body, `"code":"ceiling_reached"`)
	assert.Empty(t, h.a.Asked())
	assert.Empty(t, h.b.Asked())
}

func TestModelGuard_RunsNoGuardNoCacheNoRule(t *testing.T) {
	refuseJudge := ruled("rul_j", 10, `[{"field":"name","op":"eq","value":"judge"}]`, `{"refuse":"no"}`)
	h := newHarness(t, options{edit: func(rows *domain.Rows) {
		judgeName(rows)
		rows.Rules = []domain.Rule{refuseJudge}
		// The first guard would refuse the judge's own call, the second its answer.
		rows.Guards = []domain.Guard{guarded("grd_p", 10, "input", "refuse", "hold", `{"detector":"words","words":["judge"]}`),
			guarded("grd_o", 30, "output", "refuse", "hold", `{"detector":"words","words":["allow"]}`), onInput("refuse", "refuse")}
	}})
	h.b.Script(says(passes))
	h.a.Script(answer(1))
	resp, body := h.call(chat)
	require.Equal(t, 200, resp.StatusCode, body)
	assert.Len(t, h.b.Asked(), 1)
}

func TestModelGuard_SeesWhatAMaskBeforeItLeft(t *testing.T) {
	before := guarded("grd_1", 10, "input", "mask", "hold", emails)
	after := guarded("grd_9", 30, "input", "mask", "hold", `{"detector":"words","words":["end"]}`)
	h := judged(t, options{}, before, onInput("refuse", "refuse"), after)
	h.b.Script(says(passes))
	h.a.Script(answer(1))
	resp, body := h.call(`{"model":"house","messages":[{"role":"user","content":` + text("mail") + `}]}`)
	require.Equal(t, 200, resp.StatusCode, body)
	assert.Equal(t, "mail [email] end", h.judgedText(t, 0))
	assert.Contains(t, string(h.a.Asked()[0].Body), "mail [email] [words]")
}

func TestModelGuard_AllMessages(t *testing.T) {
	g := modelGuard("grd_m", 20, "input", "refuse", "hold", "refuse", "all_messages")
	h := judged(t, options{}, g)
	h.b.Script(says(passes))
	h.a.Script(answer(1))
	resp, body := h.call(`{"model":"house","messages":[{"role":"system","content":"sys"},{"role":"user","content":"old"},{"role":"user","content":"new"}]}`)
	require.Equal(t, 200, resp.StatusCode, body)
	assert.Equal(t, "sys\nold\nnew", h.judgedText(t, 0))
}

func TestModelGuard_LongInputJudgedWhole(t *testing.T) {
	ask := func(n int) string {
		return `{"model":"house","messages":[{"role":"user","content":"` + strings.Repeat("a", n-1) + `z"}]}`
	}
	h := judged(t, options{}, onInput("refuse", "allow"))
	h.b.Script(says(passes), says(passes), says(fails))
	resp, body := h.call(ask(45_000))
	require.Equal(t, 400, resp.StatusCode, body)
	require.Len(t, h.b.Asked(), 3)
	assert.Equal(t, 20_000, len(h.judgedText(t, 0)))
	assert.Equal(t, 20_000, len(h.judgedText(t, 1)))
	assert.Equal(t, strings.Repeat("a", 4999)+"z", h.judgedText(t, 2))
	h.counts(t)

	resp, body = h.call(ask(200_001))
	require.Equal(t, 400, resp.StatusCode, body)
	assert.Contains(t, body, `"reason":"not_readable"`)
	assert.Len(t, h.b.Asked(), 3)
}

// A name that is gone leaves it to on_error.
func TestModelGuard_NameGone(t *testing.T) {
	for onError, status := range map[string]int{"allow": 200, "refuse": 400} {
		g := onInput("refuse", onError)
		g.Config = json.RawMessage(`{"name":"nobody","instruction":"i","send":"all_messages"}`)
		h := judged(t, options{}, g)
		h.a.Script(answer(1), answer(1))
		for range 2 {
			resp, body := h.call(chat)
			require.Equal(t, status, resp.StatusCode, body)
		}
		assert.Empty(t, h.b.Asked())
	}
}

func TestModelGuard_CallerLeaves(t *testing.T) {
	h := judged(t, options{}, onInput("refuse", "allow"))
	h.b.Script(fake.Answer{Stall: true})
	ctx, leave := context.WithCancel(t.Context())
	done := make(chan struct{})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.srv.URL+path, strings.NewReader(chat))
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+h.key)
	go func() {
		defer close(done)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			_ = resp.Body.Close()
		}
	}()
	require.Eventually(t, func() bool { return len(h.b.Asked()) == 1 }, time.Minute, time.Millisecond)
	leave()
	<-done
	require.Eventually(t, func() bool { _, guards := h.rowsByDoor(t); return len(guards) == 1 }, time.Minute, time.Millisecond)
	assert.Empty(t, h.a.Asked(), "nothing goes on for a caller who left, whatever on_error says")
	_, guards := h.rowsByDoor(t)
	assert.Positive(t, guards[0]["guard_credits"], "what was sent is paid")
	h.counts(t)
}

// A guard's call counts tokens against the caller's limits, but no request and no place among those in flight.
func TestModelGuard_CountsTokensNotRequests(t *testing.T) {
	one, tpm := int64(1), int64(40)
	h := newHarness(t, options{clock: atSecond(10), edit: func(rows *domain.Rows) {
		judgeName(rows)
		rows.Guards = []domain.Guard{onInput("refuse", "refuse")}
		limited(domain.Limit{SubjectKind: "key_default", Concurrent: &one}, domain.Limit{SubjectKind: "installation", TPM: &tpm})(rows)
	}})
	spent := says(passes)
	spent.Body = strings.Replace(spent.Body, `"prompt_tokens":3`, `"prompt_tokens":40`, 1)
	h.b.Script(spent)
	h.a.Script(answer(1))
	require.Equal(t, 200, h.status(t))
	h.g.calls.Wait()
	resp, body := h.call(chat)
	refusedAs(t, resp, body, 429, "rate_limited", map[string]any{"limit": "tpm"}, "50")
}

func TestModelGuard_Output(t *testing.T) {
	out := func(action string) domain.Guard {
		return modelGuard("grd_m", 20, "output", action, "hold", "allow", "answer")
	}
	h := judged(t, options{}, guarded("grd_1", 10, "output", "mask", "hold", emails), out("refuse"))
	h.a.Script(fake.Answer{Body: `{"model":"up-alpha","choices":[{"message":{"content":` + text("said") + `},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`})
	h.b.Script(says(fails))
	resp, body := h.call(chat)
	require.Equal(t, 400, resp.StatusCode, body)
	assert.Equal(t, "said [email] end", h.judgedText(t, 0))
	assert.NotContains(t, body, "said")
	calls, guards := h.rowsByDoor(t)
	require.Len(t, calls, 1)
	require.Len(t, guards, 1)
	h.counts(t)
}

func chunked(onError string) domain.Guard {
	return modelGuard("grd_m", 20, "output", "refuse", "chunk", onError, "answer")
}

// eventsOf is a chat stream of n pieces of 60 characters.
func eventsOf(n int) []string {
	var out []string
	for i := range n {
		out = append(out, `{"model":"up-alpha","choices":[{"index":0,"delta":{"content":"`+strconv.Itoa(i)+"-"+strings.Repeat("x", 58)+`"}}]}`)
	}
	out = append(out, `{"model":"up-alpha","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`)
	return append(out, usageTail...)
}

// The judge runs every 100 characters (the harness's chunk_chars), and once more at the end.
func TestModelGuard_Chunk_EveryNChars(t *testing.T) {
	h := judged(t, options{}, chunked("refuse"))
	h.a.Script(fake.Answer{Events: eventsOf(5)})
	h.b.Script(says(passes), says(passes), says(passes))
	status, body := h.ask(streamed)
	require.Equal(t, 200, status, body)
	assert.Contains(t, body, "[DONE]")
	require.Len(t, h.b.Asked(), 3)
	assert.Len(t, h.judgedText(t, 0), 120)
	assert.Len(t, h.judgedText(t, 1), 240)
	assert.Len(t, h.judgedText(t, 2), 300)
	h.counts(t)
}

// What was sent stays sent; the last piece and the end wait for the last verdict.
func TestModelGuard_Chunk_EndWaitsForTheVerdict(t *testing.T) {
	h := judged(t, options{}, chunked("refuse"))
	h.a.Script(fake.Answer{Events: eventsOf(5)})
	h.b.Script(says(passes), says(passes), says(fails))
	status, body := h.ask(streamed)
	require.Equal(t, 200, status, body)
	assert.Contains(t, body, "3-xxx")
	assert.NotContains(t, body, "4-xxx")
	assert.NotContains(t, body, "[DONE]")
	assert.NotContains(t, body, `"finish_reason":"stop"`)
	assert.Contains(t, body, "guard_refused")
	h.counts(t)
}

func TestModelGuard_HoldRefusesAStreamWhole(t *testing.T) {
	h := judged(t, options{}, modelGuard("grd_m", 20, "output", "refuse", "hold", "refuse", "answer"))
	h.a.Script(fake.Answer{Events: eventsOf(5)})
	h.b.Script(says(fails))
	status, body := h.ask(streamed)
	require.Equal(t, 400, status, body)
	assert.NotContains(t, body, "xxx")
}

func (h *harness) ask(body string) (int, string) {
	h.t.Helper()
	resp, out := h.call(body)
	return resp.StatusCode, out
}

// Every character of an answer is judged before it ends as good, however it came: none only because more
// than one request's worth came after it.
func TestModelGuard_Output_AllOfALongAnswerIsJudged(t *testing.T) {
	long := "MARKER" + strings.Repeat("a", 49_993) + "z"
	stream := func(size int) []string {
		var out []string
		for at := 0; at < len(long); at += size {
			out = append(out, `{"model":"up-alpha","choices":[{"index":0,"delta":{"content":"`+long[at:min(at+size, len(long))]+`"}}]}`)
		}
		return append(append(out, `{"model":"up-alpha","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`), usageTail...)
	}
	plain := func(text string) fake.Answer {
		return fake.Answer{Body: `{"model":"up-alpha","choices":[{"message":{"content":"` + text + `"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`}
	}
	for name, c := range map[string]struct {
		mode, body string
		answer     fake.Answer
	}{
		"plain": {"hold", chat, plain(long)},
		"hold":  {"hold", streamed, fake.Answer{Events: stream(1000)}},
		"chunk": {"chunk", streamed, fake.Answer{Events: stream(len(long))}},
	} {
		t.Run(name, func(t *testing.T) {
			h := judged(t, options{}, modelGuard("grd_m", 20, "output", "refuse", c.mode, "allow", "answer"))
			h.a.Script(c.answer)
			h.b.Script(says(passes), says(passes), says(passes))
			status, body := h.ask(c.body)
			require.Equal(t, 200, status, body)
			require.Len(t, h.b.Asked(), 3)
			assert.Equal(t, long, h.judgedText(t, 0)+h.judgedText(t, 1)+h.judgedText(t, 2))
			h.counts(t)
		})
	}

	// More than ten requests' worth at once cannot be judged.
	for action, status := range map[string]int{"refuse": 400, "flag": 200} {
		h := judged(t, options{}, modelGuard("grd_m", 20, "output", action, "hold", "allow", "answer"))
		h.a.Script(plain(strings.Repeat("a", 200_001)))
		got, body := h.ask(chat)
		require.Equal(t, status, got, body[:min(len(body), 500)])
		assert.Empty(t, h.b.Asked())
		if status == 400 {
			assert.Contains(t, body, `"reason":"not_readable"`)
		} else {
			traces := h.traces()
			require.Len(t, traces, 1)
			assert.Contains(t, traces[0].Guards, map[string]any{"guard": "grd_m", "action": "flag", "reason": "not_readable", "stage": "output"})
		}
	}
}

// A text that an event repeats or brings whole, outside the pieces, is judged as well.
func TestModelGuard_Output_TextOutsideThePieces(t *testing.T) {
	h := judged(t, options{}, modelGuard("grd_m", 20, "output", "refuse", "hold", "refuse", "answer"))
	h.a.Script(fake.Answer{Events: []string{
		`{"type":"response.output_text.delta","output_index":0,"delta":"said"}`,
		`{"type":"response.output_text.done","output_index":0,"text":"said"}`,
		`{"type":"response.output_item.done","output_index":1,"item":{"type":"message","content":[{"type":"output_text","text":"whole"}]}}`,
		`{"type":"response.completed","response":{"status":"completed","usage":{"input_tokens":1,"output_tokens":1}}}`}})
	h.b.Script(says(passes))
	resp, body := h.sendTo(each{path: "/huginn/v1/responses", request: `{"model":"house","input":"hi","stream":true}`})
	require.Equal(t, 200, resp.StatusCode, body)
	require.Len(t, h.b.Asked(), 1)
	assert.Equal(t, "said\nwhole", h.judgedText(t, 0))
}

// A role of the tests that may call, as the person who tries a model guard must.

// A try of a model guard: each request is a call of the person who tries, marked as a trial, and however
// many are asked at once, no more is held than the person agreed to.
func TestTrialModel_Ceiling(t *testing.T) {
	h := judged(t, options{})
	member := credential.Caller{Tenant: h.g.Tenant, Kind: credential.User, User: h.user(t, nil), Role: "tries-guards"}
	draft := guards.Guard{ID: "grd_t", Model: &guards.ModelConfig{Name: "judge", Instruction: "judge it", Send: "all_messages"}}
	_, err := h.g.TrialModel(t.Context(), credential.Caller{Kind: credential.User, User: member.User, Role: "tries-guards", App: true}, draft)
	require.ErrorContains(t, err, "forbidden")
	model, err := h.g.TrialModel(t.Context(), member, draft)
	require.NoError(t, err)
	most := model.Most()
	require.Positive(t, most)
	assert.Empty(t, h.b.Asked(), "to say what it can cost asks nothing")

	const at = 8
	release := make(chan struct{})
	for range at {
		answer := says(fails)
		answer.Wait = release
		h.b.Script(answer)
	}
	under := guards.NewCap(2*most+most/2, at)
	errs := make(chan error, at)
	for range at {
		go func() {
			_, _, err := model.Ask(t.Context(), strings.Repeat("\U0001D51E", guards.MaxJudged), under) // as wide as most_credits counts
			errs <- err
		}()
	}
	for range at - 2 {
		require.ErrorIs(t, <-errs, guards.ErrCeiling)
	}
	require.Eventually(t, func() bool { return len(h.b.Asked()) == 2 }, time.Minute, time.Millisecond)
	close(release)
	require.NoError(t, <-errs)
	require.NoError(t, <-errs)
	assert.Len(t, h.b.Asked(), 2)

	ceiling, cost, asked := under.Totals()
	assert.Equal(t, int64(14), cost)
	assert.LessOrEqual(t, cost, ceiling)
	assert.Equal(t, 2, asked, "only those that were held were sent")

	calls, asks := h.rowsByDoor(t)
	assert.Empty(t, calls)
	require.Len(t, asks, 2)
	for _, row := range asks {
		assert.Equal(t, "trial", row["policy"])
		assert.Equal(t, member.User, row["user"])
		assert.Equal(t, 7.0, row["guard_credits"])
		assert.Equal(t, 0.0, row["credits"])
	}
	h.counts(t)
}

// A provider may count one token for each byte of a text, far more than a third of its characters. What a try
// holds is that much, so what it costs stays under what the person agreed to.
func TestTrialModel_DearTextStaysUnder(t *testing.T) {
	h := judged(t, options{})
	member := credential.Caller{Tenant: h.g.Tenant, Kind: credential.User, User: h.user(t, nil), Role: "tries-guards"}
	model, err := h.g.TrialModel(t.Context(), member, guards.Guard{Model: &guards.ModelConfig{Name: "judge", Instruction: "judge it"}})
	require.NoError(t, err)
	assert.GreaterOrEqual(t, model.Most(), int64(4*guards.MaxJudged), "the widest text")
	text := strings.Repeat("\u6f22", 2000) // 6,000 bytes, 2,000 characters
	const counted = 6000
	for range 8 {
		h.b.Script(fake.Answer{Body: `{"model":"up-judge","choices":[{"index":0,"message":{"role":"assistant","content":"{\\"allow\\":true}"},"finish_reason":"stop"}],"usage":{"prompt_tokens":` + strconv.Itoa(counted) + `,"completion_tokens":100}}`})
	}
	const ceiling = 2*(counted+200) + 1000
	under := guards.NewCap(ceiling, 8)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { _, _, _ = model.Ask(t.Context(), text, under) })
	}
	wg.Wait()
	_, cost, _ := under.Totals()
	assert.Positive(t, cost)
	assert.LessOrEqual(t, cost, int64(ceiling))
	h.counts(t)
}

// To ask the price of a try takes no turn of a broken route: the first request of the try still gets it.
func TestTrialModel_PriceTakesNoTurn(t *testing.T) {
	h := judged(t, options{})
	for range 5 {
		_, err := h.g.Health.Report(t.Context(), "rte_g", health.Result{FirstByte: -1, Total: -1})
		require.NoError(t, err)
	}
	_, err := h.cache.Run(t.Context(), expire, []string{"huginn:route:{rte_g}"})
	require.NoError(t, err)
	member := credential.Caller{Tenant: h.g.Tenant, Kind: credential.User, User: h.user(t, nil), Role: "tries-guards"}
	model, err := h.g.TrialModel(t.Context(), member, guards.Guard{Model: &guards.ModelConfig{Name: "judge", Instruction: "judge it"}})
	require.NoError(t, err)
	h.b.Script(says(passes))
	allow, _, err := model.Ask(t.Context(), "text", guards.NewCap(1_000_000, 1))
	require.NoError(t, err)
	assert.True(t, allow)
}

// A member who leaves, or a time that ends, while the provider is slow: the try gets no verdict, the request is
// counted at what was held, and nothing stays held.
func TestTrialModel_StoppedWhileAsking(t *testing.T) {
	h := judged(t, options{})
	member := credential.Caller{Tenant: h.g.Tenant, Kind: credential.User, User: h.user(t, nil), Role: "tries-guards"}
	model, err := h.g.TrialModel(t.Context(), member, guards.Guard{Model: &guards.ModelConfig{Name: "judge", Instruction: "judge it"}})
	require.NoError(t, err)
	under := guards.NewCap(1_000_000, 4)
	for i, leave := range []bool{true, false} {
		slow := says(passes)
		slow.Wait = make(chan struct{})
		h.b.Script(slow)
		ctx, cancel := context.WithCancel(t.Context())
		if !leave {
			ctx, cancel = context.WithTimeout(t.Context(), 500*time.Millisecond)
		}
		done := make(chan error, 1)
		go func() {
			_, _, err := model.Ask(ctx, "text", under)
			done <- err
		}()
		require.Eventually(t, func() bool { return len(h.b.Asked()) == i+1 }, time.Minute, time.Millisecond)
		if leave {
			cancel()
		}
		require.ErrorIs(t, <-done, guards.ErrModel)
		cancel()
	}
	_, cost, asked := under.Totals()
	assert.Equal(t, 2, asked)
	assert.Positive(t, cost)
	_, rows := h.rowsByDoor(t)
	assert.Len(t, rows, 2)
	h.counts(t)
}

// The bound of a try is for money only: a provider with a small limit of tokens a minute still tells the price,
// and a short text is judged.
func TestTrialModel_SmallTpm(t *testing.T) {
	tpm := int64(10_000)
	h := newHarness(t, options{edit: func(rows *domain.Rows) {
		judgeName(rows)
		rows.Providers[1].TPM = &tpm
	}})
	member := credential.Caller{Tenant: h.g.Tenant, Kind: credential.User, User: h.user(t, nil), Role: "tries-guards"}
	model, err := h.g.TrialModel(t.Context(), member, guards.Guard{Model: &guards.ModelConfig{Name: "judge", Instruction: "judge it"}})
	require.NoError(t, err)
	assert.Greater(t, model.Most(), tpm)
	h.b.Script(says(passes))
	allow, _, err := model.Ask(t.Context(), "a short text", guards.NewCap(model.Most(), 1))
	require.NoError(t, err)
	assert.True(t, allow)
}

// A model that costs nothing is counted as asked all the same; what the ceiling refused before it was sent is not.
func TestTrialModel_FreeIsCounted(t *testing.T) {
	h := newHarness(t, options{edit: func(rows *domain.Rows) {
		judgeName(rows)
		for i := range rows.Prices {
			if rows.Prices[i].UpstreamModel == "up-judge" {
				rows.Prices[i].Credits = 0
			}
		}
	}})
	member := credential.Caller{Tenant: h.g.Tenant, Kind: credential.User, User: h.user(t, nil), Role: "tries-guards"}
	model, err := h.g.TrialModel(t.Context(), member, guards.Guard{Model: &guards.ModelConfig{Name: "judge", Instruction: "judge it"}})
	require.NoError(t, err)
	assert.Zero(t, model.Most())
	under := guards.NewCap(0, 2)
	for range 2 {
		h.b.Script(says(passes))
		_, _, err = model.Ask(t.Context(), "text", under)
		require.NoError(t, err)
	}
	_, _, err = model.Ask(t.Context(), "text", under)
	require.ErrorIs(t, err, guards.ErrRequests)
	_, cost, asked := under.Totals()
	assert.Zero(t, cost)
	assert.Equal(t, 2, asked)
}
