package pastcalls

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/driver/openai"
)

// fragile is a driver that cannot bear one text.
type fragile struct{ *openai.Driver }

func (fragile) TextParts(door driver.Door, body []byte) ([]driver.TextPart, error) {
	if strings.Contains(string(body), "a bad day") {
		panic("the value holds " + string(body))
	}
	return openai.New().TextParts(door, body)
}

// A panic in a goroutine of the try's own would end the program, and write its value where the program ends.
func TestPast_PanicOfADriver_CountedAndNotShown(t *testing.T) {
	b := newBench(t)
	b.service.Drivers = driver.NewRegistry(fragile{openai.New()})
	b.saga.keep("one", call("c1", "a bad day for "+private), call("c2", private))
	b.saga.keep("two", call("c3", private))
	out := b.ok(guardsPath, emails("input", "refuse"))
	assert.Equal(t, map[string]any{"program_error": 1.0}, skipped(out))
	assert.Equal(t, []string{"c2", "c3"}, spans(out))
	log := b.logs.String()
	assert.Contains(t, log, "past_calls.panicked")
	assert.Contains(t, log, "panic string at ")
	assert.Contains(t, log, "fragile.TextParts")
	assert.NotContains(t, log, "a bad day")
	assert.NotContains(t, log, private)
	assert.NotContains(t, log, "the value holds")
}

// slow is a guard of twenty patterns, each of which reads to the end of the text again and again with hundreds of
// ways open at every character: without a stop the try takes minutes.
func slow(t *testing.T) (body, text string) {
	t.Helper()
	var patterns []string
	for i := range 20 {
		patterns = append(patterns, fmt.Sprintf("x+(?:x?){500}[y%c]|x", 'A'+i))
	}
	config, err := json.Marshal(map[string]any{"detector": "regex", "patterns": patterns})
	require.NoError(t, err)
	return guardBody("input", "flag", string(config)), strings.Repeat("x", 400_000)
}

// matching is the function that matches a pattern, as a stack names it.
const matching = "guards.pattern.all("

// inSlow calls then once the trace "slow" is asked for and the worker is in its patterns. It looks for the
// function on the stacks, because after a fixed wait a slow machine may not be there yet, and the try would end
// without a stop in the patterns.
func inSlow(t *testing.T, b *bench, then func()) {
	b.saga.answers(func(_ http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != "/saga/v1/traces/slow" {
			return false
		}
		go func() {
			stacks := make([]byte, 1<<20)
			never := time.After(time.Minute)
			for !bytes.Contains(stacks[:runtime.Stack(stacks, true)], []byte(matching)) {
				select {
				case <-t.Context().Done():
					return
				case <-never:
					t.Errorf("%q was on no stack: has the function that matches the pattern another name?", matching)
					then()
					return
				case <-time.After(5 * time.Millisecond):
				}
			}
			then()
		}()
		return false
	})
}

func TestPast_TimeStopsASlowPattern(t *testing.T) {
	b := newBench(t)
	body, text := slow(t)
	b.saga.keep("quick", call("c1", "hello"))
	b.saga.keep("slow", call("c2", text))
	b.service.workers = 1
	end := make(chan struct{})
	b.service.bound = func(ctx context.Context) (context.Context, context.CancelFunc) {
		ctx, cancel := context.WithCancelCause(ctx)
		go func() { <-end; cancel(errTime) }()
		return ctx, func() { cancel(nil) }
	}
	// One worker asks for "slow" only when it is done with "quick".
	inSlow(t, b, func() { close(end) })
	began := time.Now()
	out := b.ok(guardsPath, body)
	assert.Less(t, time.Since(began), time.Minute)
	assert.Equal(t, "time", out["stopped"])
	assert.Equal(t, 1.0, out["looked"])
	assert.Zero(t, b.service.looking.Load(), "a worker lives on after the answer")
	assert.Zero(t, b.service.places.Taken())
	assert.NotContains(t, spans(out), "c2")
}

func TestPast_MemberGone_StopsASlowPattern(t *testing.T) {
	b := newBench(t)
	body, text := slow(t)
	b.saga.keep("slow", call("c1", text), call("c2", text))
	ctx, leave := context.WithCancel(t.Context())
	defer leave()
	r := httptest.NewRequestWithContext(ctx, "POST", guardsPath, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer "+b.owner)
	var left time.Time
	gone := make(chan struct{})
	inSlow(t, b, func() {
		left = time.Now()
		leave()
		close(gone)
	})
	b.handler.ServeHTTP(httptest.NewRecorder(), r)
	select {
	case <-gone:
	default:
		require.FailNow(t, "the try ended before the member left", "was %q ever on a stack?", matching)
	}
	assert.Less(t, time.Since(left), time.Minute)
	assert.Zero(t, b.service.looking.Load(), "a worker lives on after the member left")
	assert.Zero(t, b.service.places.Taken())
}

// Texts that make the work grow with the square of their length are stopped too.
func TestPast_TimeStopsManyFinds(t *testing.T) {
	names := map[string]any{}
	for i := range 20_000 {
		names[fmt.Sprintf("a%d@b.co", i)] = 1
	}
	arguments, _ := json.Marshal(names)
	quoted, _ := json.Marshal(string(arguments))
	for name, input := range map[string]string{
		"one text": chat(strings.Repeat("a@b.co ", 50_000)),
		"names of one object": `{"model":"chat","messages":[{"role":"assistant","tool_calls":[{"id":"c","type":"function","function":{"name":"f","arguments":` +
			string(quoted) + `}}]}]}`,
		"many messages": `{"model":"chat","messages":[` + strings.TrimSuffix(strings.Repeat(`{"role":"user","content":"a@b.co"},`, 14_000), ",") + `]}`,
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t)
			b.saga.keep("quick", call("c1", "hello"))
			b.saga.keep("slow", call("c2", "", past{"input": input}))
			b.service.workers = 1
			b.service.bound = func(ctx context.Context) (context.Context, context.CancelFunc) {
				return context.WithTimeoutCause(ctx, 2*time.Second, errTime)
			}
			// Without an end each of these takes many minutes, and the test does not end.
			b.ok(guardsPath, emails("input", "mask"))
			assert.Zero(t, b.service.looking.Load())
		})
	}
}

func TestPast_TextTooLong(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", strings.Repeat("x", maxText)), call("c2", private))
	out := b.ok(guardsPath, emails("input", "refuse"))
	assert.Equal(t, map[string]any{"too_large": 1.0}, skipped(out))
	out = b.ok(rulesPath, ruleBody(`[{"field":"input_tokens","op":"gt","value":0}]`, `{"refuse":"no"}`))
	assert.Equal(t, map[string]any{"too_large": 1.0}, skipped(out))
}

// The gateway keeps 256 groups of a caller. Of one with that many nobody knows whether there were more.
func TestPastRule_GroupsCutAt256(t *testing.T) {
	var groups []string
	for i := range 256 {
		groups = append(groups, fmt.Sprintf("grp_%03d", i))
	}
	in := func(op, group string) string {
		return `[{"field":"user.groups","op":"` + op + `","value":["` + group + `"]}]`
	}
	for name, x := range map[string]struct {
		groups []string
		when   string
		calls  []string
		skip   past
	}{
		"kept":             {groups, in("in", "grp_007"), []string{"c1"}, past{}},
		"not kept":         {groups, in("in", "grp_256"), nil, past{"user_facts": 1.0}},
		"kept, not in":     {groups, in("not_in", "grp_007"), nil, past{}},
		"not kept, not in": {groups, in("not_in", "grp_256"), nil, past{"user_facts": 1.0}},
		"one fewer":        {groups[:255], in("in", "grp_256"), nil, past{}},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t)
			b.saga.keep("one", call("c1", "x", past{"groups": x.groups}))
			out := b.ok(rulesPath, ruleBody(x.when, `{"refuse":"no"}`))
			assert.Equal(t, x.calls, spans(out))
			assert.Equal(t, x.skip, skipped(out))
		})
	}
}

const modelGuardBody = `{"guard":{"title":"m","kind":"model","stage":"input","action":"refuse","names":[],
	"config":{"name":"chat","instruction":"judge it","send":"all_messages"}}}`

// The steps that a program records itself are not Huginn's calls: they are in no number and take no place.
func TestPast_OnlyCallsOfHuginnCount(t *testing.T) {
	var foreign []past
	for i := range 50 {
		foreign = append(foreign, call(fmt.Sprint("f", i), private, past{"source": "api"}))
	}
	for _, body := range []string{modelGuardBody, emails("input", "refuse")} {
		b := newBench(t)
		b.saga.keep("foreign", foreign...)
		b.saga.keep("foreign, gone", foreign...)
		b.saga.keep("mixed", append(foreign[:49:49], call("c1", private))...)
		out := b.ok(guardsPath, body)
		assert.Equal(t, 1.0, out["looked"])
		if body == modelGuardBody {
			assert.Equal(t, map[string]any{"model_guard": 1.0}, skipped(out))
		} else {
			assert.Empty(t, skipped(out))
			assert.Equal(t, []string{"c1"}, spans(out))
		}
		assert.Equal(t, map[string]any{"not_kept": 1.0}, out["traces_not_read"], "traces, whose calls nobody knows")
	}
	// They do not use up the limit either.
	b := newBench(t)
	for i := range 20 {
		b.saga.keep(fmt.Sprint("f", i), foreign[:2]...)
	}
	b.saga.keep("ours", call("c1", private))
	assert.Equal(t, []string{"c1"}, spans(b.ok(guardsPath, emails("input", "refuse", `,"limit":3`))))
	var read, recorded []string
	for _, a := range b.saga.requests("/saga/v1/traces/") {
		read = append(read, strings.TrimPrefix(a.path, "/saga/v1/traces/"))
	}
	for _, m := range b.queue.Sent(Read) {
		var data struct{ Traces []string }
		require.NoError(t, json.Unmarshal(m.Message.Data, &data))
		recorded = append(recorded, data.Traces...)
	}
	assert.ElementsMatch(t, read, recorded, "every trace that was read is in a record")
}

// A try ends itself before it takes more than its share of what Saga allows the member.
func TestPast_Bounds_Requests(t *testing.T) {
	b := newBench(t)
	b.saga.keep("ours", call("c1", private))
	for i := range 300 {
		b.saga.keep(fmt.Sprint("f", i), call("f", "x", past{"source": "api"}))
	}
	out := b.ok(guardsPath, emails("input", "refuse"))
	assert.Equal(t, "rate", out["stopped"])
	assert.Equal(t, []string{"c1"}, spans(out))
	n := len(b.saga.requests(""))
	assert.Greater(t, n, mostTraces)
	assert.LessOrEqual(t, n, mostRequests)
	assert.LessOrEqual(t, triesMinute*mostRequests, 600)
}

func TestPast_WithoutContentRight_NoCountsEither(t *testing.T) {
	inRange := func(b *bench) { b.saga.keep("one", call("c1", "hello")) }
	for name, x := range map[string]struct {
		keep func(*bench)
		body string
	}{
		"a model guard":   {inRange, modelGuardBody},
		"no call":         {func(b *bench) { b.saga.keep("empty") }, emails("input", "refuse")},
		"no trace at all": {func(*bench) {}, emails("input", "refuse")},
		"no call of these names": {func(b *bench) { inRange(b); b.saga.elsewhere = true },
			`{"guard":{"kind":"pattern","stage":"input","action":"flag","names":["` + namChat + `"],"config":{"detectors":[{"detector":"email"}]}}}`},
		"no call that is Huginn's": {func(b *bench) { b.saga.keep("one", call("c1", "x", past{"source": "api"})) }, emails("input", "refuse")},
		"only an older one": {func(b *bench) {
			inRange(b)
			b.saga.answers(func(w http.ResponseWriter, r *http.Request) bool {
				recent := r.URL.Path == "/saga/v1/traces" && r.URL.Query().Get("from") > "2026-12-20"
				if recent {
					_, _ = w.Write([]byte(`{"traces":[],"next_cursor":null}`))
				}
				return recent
			})
		}, emails("input", "refuse")},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBench(t)
			x.keep(b)
			b.saga.reads = false
			e := b.refused(403, "forbidden", b.owner, guardsPath, x.body)
			assert.Empty(t, e["details"])
			b.saga.reads = true
			status, _ := fresh(b).send(b.owner, guardsPath, x.body)
			if name == "no trace at all" {
				assert.Equal(t, 403, status, "nothing says that they may")
			} else {
				assert.Equal(t, 200, status)
			}
			// A look for the sake of the right alone is a look.
			assert.Len(t, b.queue.Sent(Read), min(2, len(b.saga.requests("/saga/v1/traces/"))))
		})
	}
}
