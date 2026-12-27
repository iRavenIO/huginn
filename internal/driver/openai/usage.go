package openai

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/iRavenIO/huginn/internal/driver"
)

// maxBody bounds a plain answer; a batch of 2048 embeddings is about this large.
const maxBody = 128 << 20

type answer struct {
	d        *Driver
	req      driver.Request
	status   int
	header   http.Header
	body     io.ReadCloser
	events   *driver.Events // nil for a plain answer
	secret   string
	host     string // of the provider's address
	encoding string
	opaque   []byte // the buffer of a compressed stream
	drop     bool   // the usage event was asked for by the driver, not by the caller

	chars int64
	got   *driver.Usage
	done  bool
}

// Read wraps the provider's answer. The caller of Read closes the Answer.
func (d *Driver) Read(req driver.Request, resp *http.Response) (driver.Answer, error) {
	a := &answer{d: d, req: req, status: resp.StatusCode, header: http.Header{}, body: resp.Body}
	for _, name := range []string{"Content-Type", headerRequestID} {
		if v := resp.Header.Get(name); v != "" {
			a.header.Set(name, v)
		}
	}
	if resp.Request != nil {
		a.secret = strings.TrimPrefix(resp.Request.Header.Get("Authorization"), "Bearer ")
		if resp.Request.URL != nil {
			a.host = resp.Request.URL.Host
		}
	}
	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	// An answer compressed against what was asked is passed on as it is, and named, so that the caller can read
	// it. Nothing is read from it, so its usage is the estimate.
	if e := strings.TrimSpace(resp.Header.Get("Content-Encoding")); e != "" && !strings.EqualFold(e, "identity") {
		a.encoding = e
		a.header.Set("Content-Encoding", e)
	}
	stream := strings.HasPrefix(ct, "text/event-stream") || req.Stream && !strings.Contains(ct, "json")
	if a.ok() && stream && a.encoding != "" {
		a.opaque = make([]byte, 32<<10)
	} else if a.ok() && stream {
		a.events = driver.NewEvents(resp.Body, driver.MaxEvent)
		a.drop = req.Door == driver.DoorOpenAIChat && !asksUsage(req.Body)
	}
	return a, nil
}

// asksUsage reads stream_options.include_usage by its exact name, as the provider does.
func asksUsage(body []byte) bool {
	d, err := driver.Parse(body)
	if err != nil {
		return false
	}
	top, _ := d.Members(d.Root(), nil)
	options, _ := driver.Find(top, "stream_options")
	members, _ := d.Members(options, nil)
	v, ok := driver.Find(members, "include_usage")
	return ok && d.Raw(v) == "true"
}

func (a *answer) ok() bool            { return a.status >= 200 && a.status < 300 }
func (a *answer) Status() int         { return a.status }
func (a *answer) Header() http.Header { return a.header.Clone() }
func (a *answer) Close() error {
	if a.body.Close() != nil {
		return driver.ErrBroken
	}
	return nil
}

// Usage is the provider's count, or the estimate when none arrived. A refusal uses nothing.
func (a *answer) Usage() driver.Usage {
	switch {
	case a.got != nil:
		return *a.got
	case !a.ok():
		return driver.Usage{}
	}
	est, _ := a.d.Estimate(a.req) // a request that was sent has been read before
	return driver.Usage{InputToken: est.InputTokens, OutputToken: driver.CharTokens(a.chars), Estimated: true}
}

// fault keeps of a read error only what says that the caller left or time ran out.
func fault(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	case errors.Is(err, driver.ErrTooLarge):
		return driver.ErrTooLarge
	}
	return driver.ErrBroken
}

// Next returns the next event of a stream, or the whole body once. After done it returns io.EOF.
func (a *answer) Next() ([]byte, string, bool, error) {
	if a.done {
		return nil, "", true, io.EOF
	}
	if a.opaque != nil {
		n, err := a.body.Read(a.opaque)
		if err != nil {
			a.done = true
			if err != io.EOF {
				return nil, "", true, fault(err)
			}
		}
		return a.opaque[:n], "", a.done, nil
	}
	if a.events == nil {
		return a.plain()
	}
	for {
		ev, err := a.events.Next()
		if err != nil {
			a.done = true
			// The responses stream has no closing marker; its last event sets done before this. A native
			// stream has no known end, so a clean one is whole.
			if err == io.EOF && a.req.Door == driver.DoorNative {
				return nil, "", true, nil
			}
			return nil, "", true, fault(err)
		}
		if string(ev.Data) == "[DONE]" {
			a.done = true
			return ev.Raw, "", true, nil
		}
		var m message
		if ev.Data != nil {
			// What is not JSON is passed on; it tells nothing to count.
			_ = json.Unmarshal(ev.Data, &m)
		}
		a.take(m.Usage)
		if m.Response != nil {
			a.take(m.Response.Usage)
		}
		// An error event holds the provider's own words, so it is not passed on.
		if ev.Name == "error" || m.Type == "error" || m.Type == "response.failed" || present(m.Error) {
			a.done = true
			return nil, "", true, driver.ErrProvider
		}
		if a.drop && m.Choices != nil && len(m.Choices) == 0 && present(m.Usage) {
			continue
		}
		var text strings.Builder
		for _, c := range m.Choices {
			c.Delta.write(&text)
		}
		var delta string
		if strings.HasSuffix(m.Type, ".delta") && !strings.Contains(m.Type, "audio") && json.Unmarshal(m.Delta, &delta) == nil {
			text.WriteString(delta)
		}
		a.chars += int64(utf8.RuneCountInString(text.String()))
		a.done = m.Type == "response.completed" || m.Type == "response.incomplete"
		return ev.Raw, text.String(), a.done, nil
	}
}

func (a *answer) plain() ([]byte, string, bool, error) {
	a.done = true
	raw, err := io.ReadAll(io.LimitReader(a.body, maxBody+1))
	if err != nil {
		return nil, "", true, fault(err)
	}
	if len(raw) > maxBody {
		return nil, "", true, driver.ErrTooLarge
	}
	if !a.ok() {
		return a.refusal(raw), "", true, nil
	}
	var m message
	_ = json.Unmarshal(raw, &m) // a native answer need not be JSON
	a.take(m.Usage)
	if m.Status == "failed" {
		return nil, "", true, driver.ErrProvider
	}
	var text strings.Builder
	for _, c := range m.Choices {
		c.Message.write(&text)
	}
	for _, o := range m.Output {
		text.WriteString(o.Arguments)
		for _, c := range o.Content {
			text.WriteString(c.Text)
			text.WriteString(c.Refusal)
		}
	}
	a.chars = int64(utf8.RuneCountInString(text.String()))
	return raw, text.String(), true, nil
}

// refusal passes on the provider's body only where the caller is meant to read it (400, 404, 422),
// with the key and the provider's host taken out should the provider have repeated them.
func (a *answer) refusal(raw []byte) []byte {
	readable := true
	if a.encoding != "" {
		// The key cannot be looked for in compressed bytes: they are opened here, or the body is not passed on.
		raw, readable = opened(a.encoding, raw)
		a.header.Del("Content-Encoding")
	}
	if readable && (a.status == 400 || a.status == 404 || a.status == 422) {
		if a.secret != "" {
			raw = bytes.ReplaceAll(raw, []byte(a.secret), []byte("[removed]"))
		}
		if a.host != "" {
			raw = bytes.ReplaceAll(raw, []byte(a.host), []byte("[removed]"))
		}
		return raw
	}
	a.header.Set("Content-Type", "application/json")
	return a.d.ErrorBody(a.req.Door, a.status, "upstream_error", "The provider refused the call.")
}

// opened reads a gzip body of at most maxBody bytes. Another encoding is not read.
func opened(encoding string, raw []byte) ([]byte, bool) {
	if !strings.EqualFold(encoding, "gzip") {
		return nil, false
	}
	z, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, false
	}
	out, err := io.ReadAll(io.LimitReader(z, maxBody+1))
	return out, err == nil && len(out) <= maxBody
}

type message struct {
	Type   string          `json:"type"`
	Status string          `json:"status"`
	Error  json.RawMessage `json:"error"`
	Usage  json.RawMessage `json:"usage"`
	Delta  json.RawMessage `json:"delta"`
	// Choices stays nil when the field is absent.
	Choices []struct {
		Delta   said `json:"delta"`
		Message said `json:"message"`
	} `json:"choices"`
	Output []struct {
		Arguments string `json:"arguments"`
		Content   []struct {
			Text    string `json:"text"`
			Refusal string `json:"refusal"`
		} `json:"content"`
	} `json:"output"`
	Response *struct {
		Usage json.RawMessage `json:"usage"`
	} `json:"response"`
}

// said is the text of a chat message or of a piece of one.
type said struct {
	Content   string `json:"content"`
	Refusal   string `json:"refusal"`
	ToolCalls []struct {
		Function struct {
			Arguments string `json:"arguments"`
		} `json:"function"`
	} `json:"tool_calls"`
}

func (s said) write(b *strings.Builder) {
	b.WriteString(s.Content)
	b.WriteString(s.Refusal)
	for _, c := range s.ToolCalls {
		b.WriteString(c.Function.Arguments)
	}
}

func present(v json.RawMessage) bool { return len(v) > 0 && string(v) != "null" }

type details struct {
	Cached    int64 `json:"cached_tokens"`
	Written   int64 `json:"cache_write_tokens"`
	Reasoning int64 `json:"reasoning_tokens"`
}

// take reads a usage object of a chat, a response or an embedding. One without a count of input is
// no usage.
func (a *answer) take(raw json.RawMessage) {
	if !present(raw) {
		return
	}
	var u struct {
		Prompt            *int64  `json:"prompt_tokens"`
		Completion        int64   `json:"completion_tokens"`
		PromptDetails     details `json:"prompt_tokens_details"`
		CompletionDetails details `json:"completion_tokens_details"`
		Input             *int64  `json:"input_tokens"`
		Output            int64   `json:"output_tokens"`
		InputDetails      details `json:"input_tokens_details"`
		OutputDetails     details `json:"output_tokens_details"`
	}
	if json.Unmarshal(raw, &u) != nil {
		return
	}
	in, out, inDetails, outDetails := u.Prompt, u.Completion, u.PromptDetails, u.CompletionDetails
	if in == nil {
		in, out, inDetails, outDetails = u.Input, u.Output, u.InputDetails, u.OutputDetails
	}
	if in == nil {
		return
	}
	// No count of a provider may make a cost negative: each part is held inside its total.
	total := bound(*in)
	cached := min(bound(inDetails.Cached), total)
	written := min(bound(inDetails.Written), total-cached)
	produced := bound(out)
	reasoning := min(bound(outDetails.Reasoning), produced)
	a.got = &driver.Usage{
		InputToken: total - cached - written, CachedInputToken: cached, CacheWriteToken: written,
		OutputToken: produced - reasoning, ReasoningToken: reasoning,
	}
}
