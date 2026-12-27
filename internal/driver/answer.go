package driver

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"
)

// MaxBody bounds a plain answer of a chat or of embeddings.
const MaxBody = 128 << 20

// MaxCount bounds a count a provider reports, so that no price times a count can overflow or be negative.
const MaxCount = 1 << 40

// Count is a provider's number held within 0 and MaxCount.
func Count(n int64) int64 { return min(max(n, 0), MaxCount) }

// Codec reads one provider's answer and writes the caller's. It gets the events of a stream one at a
// time and keeps the usage it has seen, also when it returns an error.
type Codec interface {
	// Plain turns a whole answer of status 2xx into the caller's, with its text.
	Plain(body []byte) (out []byte, text string, err error)
	// Event turns one event into none or more whole events of the caller.
	Event(ev Event) (out [][]byte, text string, done bool, err error)
	// End is called when the stream stops without done. It returns ErrBroken unless the answer is whole.
	End() (out [][]byte, err error)
	// Refusal turns the body of a 400, 404 or 422 into the caller's.
	Refusal(status int, body []byte) []byte
	// Usage is what the provider counted so far; complete when its final count has arrived.
	Usage() (u Usage, complete bool)
}

// Reading says what the shared answer needs beside the codec.
type Reading struct {
	Codec     Codec
	RequestID string // the provider's header of the request's id
	Secret    string // taken out of a refusal, should the provider repeat it
	// Estimate is the input of the request, for an answer without a count.
	Estimate func() int64
	// ErrorBody is the caller's shape of a refusal whose body is not passed on.
	ErrorBody func(status int) []byte
}

type answer struct {
	host   string // of the provider's address
	r      Reading
	status int
	header http.Header
	body   io.ReadCloser
	events *Events
	queue  [][]byte
	texts  string
	chars  int64
	zipped string
	end    bool // nothing more is read
	done   bool // the last chunk was given
}

// Created is the time of an answer in seconds, from the provider's Date header, else 0.
func Created(resp *http.Response) int64 {
	t, err := time.Parse(http.TimeFormat, resp.Header.Get("Date"))
	if err != nil {
		return 0
	}
	return t.Unix()
}

// NewAnswer reads a provider's answer through a codec. The caller of NewAnswer closes the Answer.
func NewAnswer(req Request, resp *http.Response, r Reading) Answer {
	a := &answer{r: r, status: resp.StatusCode, header: http.Header{}, body: resp.Body}
	if resp.Request != nil {
		a.host = resp.Request.URL.Host
	}
	if v := resp.Header.Get(r.RequestID); r.RequestID != "" && v != "" {
		a.header.Set(r.RequestID, v)
	}
	if e := strings.TrimSpace(resp.Header.Get("Content-Encoding")); e != "" && !strings.EqualFold(e, "identity") {
		a.zipped = e
	}
	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	a.header.Set("Content-Type", "application/json")
	if a.ok() && (strings.HasPrefix(ct, "text/event-stream") || req.Stream && !strings.Contains(ct, "json")) {
		a.header.Set("Content-Type", "text/event-stream")
		a.events = NewEvents(resp.Body, MaxEvent)
	}
	return a
}

func (a *answer) ok() bool            { return a.status >= 200 && a.status < 300 }
func (a *answer) Status() int         { return a.status }
func (a *answer) Header() http.Header { return a.header.Clone() }

func (a *answer) Close() error {
	if a.body.Close() != nil {
		return ErrBroken
	}
	return nil
}

// Usage is the provider's final count. Without one, the input is what the provider had counted, else
// the estimate, and the output is at least a third of the characters produced.
func (a *answer) Usage() Usage {
	if !a.ok() {
		return Usage{}
	}
	u, complete := a.r.Codec.Usage()
	if complete {
		return u
	}
	if u.InputToken+u.CachedInputToken+u.CacheWriteToken == 0 {
		u.InputToken = a.r.Estimate()
	}
	u.OutputToken = max(u.OutputToken, CharTokens(a.chars)-u.ReasoningToken)
	u.Estimated = true
	return u
}

// fault keeps of an error only what says that the caller left, time ran out or what was wrong.
func fault(err error) error {
	for _, known := range []error{context.Canceled, context.DeadlineExceeded, ErrTooLarge, ErrProvider} {
		if errors.Is(err, known) {
			return known
		}
	}
	return ErrBroken
}

// Next returns one event of a stream, or the whole body once. After done it returns io.EOF.
func (a *answer) Next() ([]byte, string, bool, error) {
	if a.done {
		return nil, "", true, io.EOF
	}
	if a.events == nil {
		a.done = true
		return a.plain()
	}
	for len(a.queue) == 0 && !a.end {
		if err := a.pull(); err != nil {
			a.done = true
			return nil, "", true, fault(err)
		}
	}
	var chunk []byte
	if len(a.queue) > 0 {
		chunk, a.queue = a.queue[0], a.queue[1:]
	}
	text := a.texts
	a.texts = ""
	a.done = a.end && len(a.queue) == 0
	return chunk, text, a.done, nil
}

// pull reads one event of the provider into the queue.
func (a *answer) pull() error {
	if a.zipped != "" {
		return ErrBroken
	}
	ev, err := a.events.Next()
	if err == io.EOF {
		a.end = true
		a.queue, err = a.r.Codec.End()
		return err
	}
	if err != nil {
		return err
	}
	out, text, done, err := a.r.Codec.Event(ev)
	a.queue, a.texts, a.end = out, a.texts+text, done
	a.chars += int64(utf8.RuneCountInString(text))
	return err
}

func (a *answer) plain() ([]byte, string, bool, error) {
	raw, err := io.ReadAll(io.LimitReader(a.body, MaxBody+1))
	if err != nil {
		return nil, "", true, fault(err)
	}
	if len(raw) > MaxBody {
		return nil, "", true, ErrTooLarge
	}
	if !a.ok() {
		return a.refusal(raw), "", true, nil
	}
	if a.zipped != "" {
		return nil, "", true, ErrBroken
	}
	out, text, err := a.r.Codec.Plain(raw)
	a.chars = int64(utf8.RuneCountInString(text))
	if err != nil {
		return nil, "", true, fault(err)
	}
	return out, text, true, nil
}

// refusal passes on the provider's words only where the caller is meant to read them (400, 404, 422),
// with the key and the provider's host taken out.
func (a *answer) refusal(raw []byte) []byte {
	if a.status != 400 && a.status != 404 && a.status != 422 {
		return a.r.ErrorBody(a.status)
	}
	if a.zipped != "" {
		z, err := gzip.NewReader(bytes.NewReader(raw))
		if !strings.EqualFold(a.zipped, "gzip") || err != nil {
			return a.r.ErrorBody(a.status)
		}
		if raw, err = io.ReadAll(io.LimitReader(z, MaxBody)); err != nil {
			return a.r.ErrorBody(a.status)
		}
	}
	if a.r.Secret != "" {
		raw = bytes.ReplaceAll(raw, []byte(a.r.Secret), []byte("[removed]"))
	}
	if a.host != "" {
		raw = bytes.ReplaceAll(raw, []byte(a.host), []byte("[removed]"))
	}
	return a.r.Codec.Refusal(a.status, raw)
}
