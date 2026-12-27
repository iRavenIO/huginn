package pastcalls

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// keeps makes the stand-in refuse a range of more than so many days, with the words of the real Saga.
func (s *saga) keeps(kept float64) {
	s.answers(func(w http.ResponseWriter, r *http.Request) bool {
		q := r.URL.Query()
		if !q.Has("from") || days(q) <= kept {
			return false
		}
		w.WriteHeader(400)
		_, _ = w.Write([]byte(`{"error":{"code":"invalid_request","message":"The request is not well formed.","details":{"field":"from"},"request_id":"r"}}`))
		return true
	})
}

func days(q url.Values) float64 {
	from, _ := time.Parse(time.RFC3339Nano, q.Get("from"))
	to, _ := time.Parse(time.RFC3339Nano, q.Get("to"))
	return to.Sub(from).Hours() / 24
}

const tenDays = `,"from":"2026-12-13T12:00:00Z","to":"2026-12-23T12:00:00Z"`

func TestPast_RangeLongerThanKept(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", private))
	b.saga.keeps(7)
	for path, body := range map[string]string{guardsPath: emails("input", "refuse", tenDays), rulesPath: ruleBody(`[]`, `{"refuse":"no"}`, tenDays)} {
		e := b.refused(400, "invalid_request", b.owner, path, body)
		assert.Equal(t, map[string]any{"field": "from", "reason": "longer_than_kept"}, e["details"])
	}
	assert.Empty(t, b.queue.Sent(""), "nothing was read, so nothing is recorded")
	assert.Equal(t, 1.0, b.ok(guardsPath, emails("input", "refuse"))["tried"], "a range that is kept")
}

// Any other refusal of a request is a Saga that speaks otherwise, and no fault of the member.
func TestPast_OtherRefusalOfSaga(t *testing.T) {
	for _, body := range []string{
		`{"error":{"code":"invalid_request","details":{"field":"name"}}}`,
		`{"error":{"code":"invalid_request","details":{"field":["from"]}}}`,
		`{"error":{"code":"another","details":{"field":"from"}}}`,
		`{"error":"from"}`, `null`, ``, `<html>`,
		strings.Repeat(" ", 1<<20) + `{"error":{"code":"invalid_request","details":{"field":"from"}}}`,
	} {
		for _, at := range []string{"/saga/v1/traces", "/saga/v1/trace-counts", "/saga/v1/traces/one"} {
			b := newBench(t)
			b.saga.keep("one", call("c1", private))
			b.saga.answers(func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path == at {
					w.WriteHeader(400)
					_, _ = w.Write([]byte(body))
				}
				return r.URL.Path == at
			})
			e := b.refused(503, "store_unavailable", b.owner, guardsPath, emails("input", "refuse"))
			assert.Equal(t, map[string]any{"store": "trace"}, e["details"], at)
		}
	}
	// One trace has no range, whatever is said of it.
	b := newBench(t)
	b.saga.keep("one", call("c1", private))
	b.saga.answers(func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != "/saga/v1/traces/one" {
			return false
		}
		w.WriteHeader(400)
		_, _ = w.Write([]byte(`{"error":{"code":"invalid_request","details":{"field":"from"}}}`))
		return true
	})
	b.refused(503, "store_unavailable", b.owner, guardsPath, emails("input", "refuse"))
}

// The right to read content is settled with a trace of the last days when the range holds none: of as many days
// as Saga keeps.
func TestPast_RightSettledWithAShorterRange(t *testing.T) {
	empty := emails("input", "refuse", `,"from":"2026-12-01T00:00:00Z","to":"2026-12-02T00:00:00Z"`)
	for kept, asked := range map[int]int{31: 1, 7: 4, 1: 6} {
		t.Run(fmt.Sprint(kept, " days"), func(t *testing.T) {
			b := newBench(t)
			b.saga.keep("one", call("c1", private))
			tries := 0
			b.saga.answers(func(w http.ResponseWriter, r *http.Request) bool {
				q := r.URL.Query()
				switch {
				case !q.Has("from"):
					return false
				case strings.HasPrefix(q.Get("from"), "2026-12-01"):
					_, _ = w.Write([]byte(map[bool]string{true: `{"traces":[],"next_cursor":null}`, false: `{"all":0}`}[r.URL.Path == "/saga/v1/traces"]))
					return true
				}
				tries++
				if days(q) <= float64(kept) {
					return false
				}
				w.WriteHeader(400)
				_, _ = w.Write([]byte(`{"error":{"code":"invalid_request","details":{"field":"from"}}}`))
				return true
			})
			out := b.ok(guardsPath, empty)
			assert.Equal(t, 0.0, out["tried"])
			assert.Equal(t, asked, tries)
			b.saga.reads = false
			b.refused(403, "forbidden", b.owner, guardsPath, empty)
		})
	}
}

func TestPast_NotReached(t *testing.T) {
	b := newBench(t)
	for i := range 130 {
		b.saga.keep(fmt.Sprintf("t%03d", i), call(fmt.Sprintf("c%03d", i), private))
	}
	// The stand-in counts 1000 more than it lists.
	out := b.ok(guardsPath, emails("input", "refuse"))
	assert.Equal(t, []any{1130.0, 100.0, 1030.0}, []any{out["in_range"], out["looked"], out["not_reached"]})
	out = b.ok(guardsPath, emails("input", "refuse", `,"limit":3`))
	assert.Equal(t, []any{3.0, 1127.0}, []any{out["looked"], out["not_reached"]})

	// Traces without a call of Huginn, and those that could not be read, were reached. The list came to its end.
	b = newBench(t)
	b.saga.keep("no-call")
	b.saga.keep("program", call("p1", "x", past{"source": "api"}))
	b.saga.keep("gone", call("c0", "x"))
	b.saga.keep("one", call("c1", private))
	b.saga.answers(func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == "/saga/v1/traces/gone" {
			w.WriteHeader(404)
			return true
		}
		return false
	})
	out = b.ok(guardsPath, emails("input", "refuse"))
	assert.Equal(t, []any{1.0, 0.0}, []any{out["looked"], out["not_reached"]})
	assert.Equal(t, map[string]any{"not_kept": 1.0}, out["traces_not_read"])

	// With a limit that ends the try among them, each that was passed counts as reached.
	out = b.ok(guardsPath, emails("input", "refuse", `,"limit":1`))
	assert.Equal(t, []any{1.0, 0.0}, []any{out["looked"], out["not_reached"]})
	b.saga.keep("later", call("c2", private))
	out = b.ok(guardsPath, emails("input", "refuse", `,"limit":1`))
	assert.Equal(t, []any{1005.0, 1.0, 1001.0}, []any{out["in_range"], out["looked"], out["not_reached"]})
}

// What a try that ended early began and did not finish was not looked at.
func TestPast_NotReached_EndedEarly(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", private))
	b.saga.keep("two", call("c2", private))
	b.saga.keep("three", call("c3", private))
	b.service.workers = 1
	b.saga.answers(func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == "/saga/v1/traces/two" {
			w.WriteHeader(429)
			return true
		}
		return false
	})
	out := b.ok(guardsPath, emails("input", "refuse"))
	assert.Equal(t, []any{"rate", 1003.0, 1.0, 1002.0}, []any{out["stopped"], out["in_range"], out["looked"], out["not_reached"]})
}

func TestPast_Touched(t *testing.T) {
	b := newBench(t)
	b.saga.keep("one", call("c1", private, past{"user": "usr_a"}), call("c2", private, past{"user": "usr_b"}), call("c3", "hello", past{"user": "usr_untouched"}))
	b.saga.keep("two", call("c4", private, past{"user": "usr_a"}), call("c5", private, past{"user": "", "caller": "key"}))
	out := b.ok(guardsPath, emails("input", "refuse"))
	assert.Equal(t, map[string]any{"users": 2.0, "ids": []any{"usr_a", "usr_b"}, "without_user": 1.0}, out["touched"])
	out = b.ok(guardsPath, emails("output", "refuse"))
	assert.Equal(t, map[string]any{"users": 0.0, "ids": []any{}, "without_user": 0.0}, out["touched"])

	b = newBench(t)
	var many []past
	for i := range 600 {
		many = append(many, call(fmt.Sprint("c", i), private, past{"user": fmt.Sprint("usr_", i/2)}))
	}
	b.saga.keep("one", many...)
	touched := b.ok(guardsPath, emails("input", "refuse"))["touched"].(map[string]any)
	assert.Equal(t, 300.0, touched["users"], "the count holds all, also those of calls that are not listed")
	require.Len(t, touched["ids"], 100)
	assert.Equal(t, "usr_0", touched["ids"].([]any)[0])
}
