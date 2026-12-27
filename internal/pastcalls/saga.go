package pastcalls

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/iRavenIO/odin/pkg/errs"

	"github.com/iRavenIO/huginn/internal/asmember"
)

// The three routes of Saga that are read.
const (
	tracesPath = "/saga/v1/traces"
	countsPath = "/saga/v1/trace-counts"
)

const (
	// maxTrace is the most bytes of one trace that are read, and maxList those of the list.
	maxTrace = 8 << 20
	maxList  = 4 << 20
	// maxRefusal is the most of a refusal that is read.
	maxRefusal = 16 << 10
)

var (
	errTime     = errors.New("pastcalls: the time of a try is over")
	errRate     = errors.New("pastcalls: Saga takes no more requests of this member now")
	errGone     = errors.New("pastcalls: the trace is gone")
	errTooLarge = errors.New("pastcalls: the answer is too large")
	errRange    = errors.New("pastcalls: the range is longer than what Saga keeps")

	// A trace may have any id of this form, which a caller chose. "." and ".." are of the form and are a path.
	traceID = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,64}$`)
)

func readable(id string) bool { return traceID.MatchString(id) && id != "." && id != ".." }

// allowed are the paths that the reader may ask for.
func allowed(path string) bool {
	id, one := strings.CutPrefix(path, tracesPath+"/")
	return path == tracesPath || path == countsPath || one && readable(id)
}

// reader reads Saga for one member, with the member's own token.
type reader struct {
	base, token string
	client      *http.Client
	asked       atomic.Int32
}

func newReader(base, token string) (*reader, error) {
	client, err := asmember.Client(base, workers, allowed)
	if err != nil {
		return nil, err
	}
	return &reader{base: strings.TrimRight(base, "/"), token: token, client: client}, nil
}

func (s *reader) close() { s.client.CloseIdleConnections() }

func away() error { return errs.New("store_unavailable", map[string]any{"store": "trace"}) }

// get reads one answer. No error of it holds an address, a token or a word of the answer.
func (s *reader) get(ctx context.Context, path string, query url.Values, most int64, into any) error {
	// Saga counts every request of the member, so a try ends itself before the member's share is used up.
	if s.asked.Add(1) > mostRequests {
		return errRate
	}
	address := s.base + path
	if len(query) > 0 {
		address += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return away()
	}
	req.Header.Set("Authorization", "Bearer "+s.token)
	req.Header.Set("Accept", "application/json")
	resp, err := s.client.Do(req)
	if err != nil {
		return stoppedOr(ctx, away())
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized, http.StatusForbidden:
		return errs.New("forbidden")
	case http.StatusNotFound:
		return errGone
	case http.StatusTooManyRequests:
		return errRate
	case http.StatusBadRequest:
		if query.Has("from") && rangeRefused(resp.Body) {
			return errRange
		}
		return away()
	default:
		return away()
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, most+1))
	switch {
	case err != nil:
		return stoppedOr(ctx, away())
	case int64(len(b)) > most:
		return errTooLarge
	case json.Unmarshal(b, into) != nil:
		return away()
	}
	return nil
}

// rangeRefused tells whether a 400 is about the range. The ranges asked for are whole and in order, so it can only
// be longer than what is kept. Every other 400 is of a Saga that speaks otherwise than this program, and nothing
// the member could change.
func rangeRefused(body io.Reader) bool {
	var answer struct {
		Error struct {
			Code    string `json:"code"`
			Details struct {
				Field string `json:"field"`
			} `json:"details"`
		} `json:"error"`
	}
	b, err := io.ReadAll(io.LimitReader(body, maxRefusal))
	return err == nil && json.Unmarshal(b, &answer) == nil && answer.Error.Code == "invalid_request" && answer.Error.Details.Field == "from"
}

// stoppedOr is why ctx ended, when it has: a request that was stopped tells nothing about Saga.
func stoppedOr(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return err
}

// filter is what both the list and the count take.
type filter struct {
	from, to time.Time
	names    []string
}

func (f filter) query() url.Values {
	q := url.Values{"from": {f.from.Format(time.RFC3339Nano)}, "to": {f.to.Format(time.RFC3339Nano)}}
	if len(f.names) > 0 {
		q["name"] = f.names
	}
	return q
}

type listed struct {
	Trace string `json:"trace"`
	Calls int64  `json:"calls"` // of every source, so it only tells whether there is any
}

// whole is for the two reads without which there is nothing to try.
func whole(err error) error {
	if errors.Is(err, errGone) || errors.Is(err, errTooLarge) {
		return away()
	}
	return err
}

// list gives a page of the newest traces of the filter, and where the next one begins.
func (s *reader) list(ctx context.Context, f filter, limit int, cursor string) ([]listed, string, error) {
	var answer struct {
		Traces []listed `json:"traces"`
		Next   string   `json:"next_cursor"`
	}
	q := f.query()
	q.Set("limit", strconv.Itoa(limit))
	if cursor != "" {
		q.Set("cursor", cursor)
	}
	if err := s.get(ctx, tracesPath, q, maxList, &answer); err != nil {
		return nil, "", whole(err)
	}
	if answer.Traces == nil || len(answer.Traces) > limit {
		return nil, "", away()
	}
	return answer.Traces, answer.Next, nil
}

// count is how many traces the filter has in all.
func (s *reader) count(ctx context.Context, f filter) (int64, error) {
	var answer struct {
		All *int64 `json:"all"`
	}
	if err := s.get(ctx, countsPath, f.query(), maxList, &answer); err != nil {
		return 0, whole(err)
	}
	if answer.All == nil {
		return 0, away()
	}
	return *answer.All, nil
}

// span is what a try needs of one step of a trace.
type span struct {
	Kind      string            `json:"kind"`
	Source    string            `json:"source"`
	Span      string            `json:"span"`
	At        time.Time         `json:"at"`
	Status    string            `json:"status"`
	User      string            `json:"user"`
	Groups    []string          `json:"groups"`
	Caller    string            `json:"caller"`
	Key       string            `json:"key"`
	Name      string            `json:"model_name"` // the name that served
	Door      string            `json:"door"`
	Rule      string            `json:"rule"`
	Stream    bool              `json:"stream"`
	Tags      map[string]string `json:"tags"`
	Withheld  bool              `json:"withheld"`
	StandsFor int64             `json:"stands_for"`
	Input     string            `json:"input"`
	Output    string            `json:"output"`
	Cut       []string          `json:"cut"`
	LeftOut   bool              `json:"content_left_out"`
}

type tree struct {
	Spans     []span `json:"spans"`
	Content   *bool  `json:"content"`
	Truncated bool   `json:"truncated"`
}

// trace reads one trace with its content. A caller who may not read content gets the facts from Saga, and from
// here a refusal.
func (s *reader) trace(ctx context.Context, id string) (*tree, error) {
	if !readable(id) {
		return nil, errGone
	}
	var t tree
	if err := s.get(ctx, tracesPath+"/"+id, nil, maxTrace, &t); err != nil {
		return nil, err
	}
	if t.Content == nil || t.Spans == nil {
		return nil, away()
	}
	if !*t.Content {
		return nil, errs.New("forbidden")
	}
	return &t, nil
}
