// Package driver is the interface between the gateway and the providers' protocols, with the parts that every driver shares.
package driver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"unicode/utf8"
)

// Door is a format a program speaks.
type Door string

// The doors.
const (
	DoorOpenAIChat        Door = "openai_chat"
	DoorOpenAIResponses   Door = "openai_responses"
	DoorAnthropicMessages Door = "anthropic_messages"
	DoorEmbeddings        Door = "embeddings"
	DoorNative            Door = "native"
)

// Target is where one try goes.
type Target struct {
	BaseURL, Secret, UpstreamModel string
	Options                        map[string]any
}

// String never holds the secret, so that a target printed by mistake tells nothing.
func (t Target) String() string { return "target(model=" + t.UpstreamModel + ")" }

// GoString is String, for the %#v form.
func (t Target) GoString() string { return t.String() }

// LogValue is String, for the logger.
func (t Target) LogValue() slog.Value { return slog.StringValue(t.String()) }

// Request is what the caller sent.
type Request struct {
	Door   Door
	Path   string // for the door "native": the rest of the path after /huginn/p/<driver>/
	Header http.Header
	Body   []byte
	Stream bool
}

// Usage counts the units of a call. The units do not overlap: cached and cache-write tokens are not
// part of InputToken, and reasoning tokens are not part of OutputToken, so that each is priced once.
type Usage struct {
	InputToken, CachedInputToken, CacheWriteToken, OutputToken, ReasoningToken, Character int64
	Image, Request                                                                        int
	AudioSecond, VideoSecond                                                              float64
	Estimated                                                                             bool
}

// Estimate is what a request is expected to use. MaxOutputTokens is the limit of one answer, 0 when the request
// sets none. Answers is how many answers the request asks for when more than one, else 0.
type Estimate struct {
	InputTokens, MaxOutputTokens int64
	Other                        Usage
	Answers                      int64
	HasTools, HasImages          bool
}

// Driver speaks one provider's protocol.
type Driver interface {
	Name() string
	Doors() []Door
	Describe() Description
	Estimate(req Request) (Estimate, error)
	Build(ctx context.Context, req Request, t Target) (*http.Request, error)
	Read(req Request, resp *http.Response) (Answer, error)
	Classify(resp *http.Response, err error) Outcome
	ErrorBody(door Door, status int, code, message string) []byte
	TextParts(door Door, body []byte) ([]TextPart, error)
	ReplaceText(door Door, body []byte, parts []TextPart) ([]byte, error)
}

// Answer wraps a provider's answer.
type Answer interface {
	Status() int
	Header() http.Header
	Next() (chunk []byte, text string, done bool, err error)
	Usage() Usage
	Close() error
}

// Outcome says what the gateway does after one try.
type Outcome int

// The outcomes.
const (
	OK Outcome = iota
	RetrySameRoute
	NextCandidate
	ReturnToCaller
)

// TextPart is one piece of text a caller sent, at a JSON pointer of the body.
type TextPart struct {
	Pointer string
	Text    string
	// Fixed says that changing the text would break the call: it is signed, or a name or a schema of a tool.
	Fixed bool
}

// Description is one driver as GET /drivers shows it.
type Description struct {
	Name    string   `json:"name"`
	Doors   []Door   `json:"doors"`
	BaseURL BaseURL  `json:"base_url"`
	Options []Option `json:"options"`
	Models  []Model  `json:"models"`
}

// BaseURL is either the one address a driver uses, or free for the owner to type.
type BaseURL struct {
	Fixed string `json:"fixed,omitempty"`
	Free  bool   `json:"free,omitempty"`
}

// Option is one field of a provider's options.
type Option struct {
	Name     string `json:"name"`
	Label    string `json:"label"`
	Type     string `json:"type"`
	Required bool   `json:"required"`
}

// Model is a known model with its limits and list prices. The prices are suggestions only.
type Model struct {
	UpstreamModel string             `json:"upstream_model"`
	Doors         []Door             `json:"doors"`
	ContextTokens int64              `json:"context_tokens"`
	OutputTokens  int64              `json:"output_tokens"`
	Prices        map[string][]Price `json:"prices"` // by unit
	// Efforts are the levels of reasoning_effort that a translated chat may ask of the model.
	Efforts []string `json:"-"`
}

// Price is Credits (millionths of a US dollar) for each Per units, from TierFrom input tokens.
type Price struct {
	TierFrom int64 `json:"tier_from"`
	Credits  int64 `json:"credits"`
	Per      int64 `json:"per"`
}

// The faults of an answer. None holds any text of the provider or any address.
var (
	ErrProvider = errors.New("driver: the provider reported an error")
	ErrBroken   = errors.New("driver: the answer broke off")
	ErrTooLarge = errors.New("driver: the answer is too large")
)

// CharTokens is the count of tokens for characters where no counter exists: a third, rounded up.
func CharTokens(characters int64) int64 { return (characters + 2) / 3 }

// MaxDepth is how many objects and lists of a request may stand inside each other.
const MaxDepth = 128

// ErrNotObject says that a body is not one JSON object, is nested too deeply, or names a member twice.
var ErrNotObject = errors.New("driver: the body is not a JSON object with distinct members")

// Span is where a value stands in a document.
type Span struct{ Start, End int }

// Member is one member of an object.
type Member struct {
	Name  string
	Value Span
}

// Document is a JSON object that is read one level at a time, so that reading it takes little more
// memory than the text itself. Names are matched exactly, as a provider matches them.
type Document struct{ text string }

// Parse checks that body is one object, valid and no deeper than MaxDepth.
func Parse(body []byte) (Document, error) {
	depth := 0
	for i := 0; i < len(body); i++ {
		switch body[i] {
		case '"':
			for i++; i < len(body) && body[i] != '"'; i++ {
				if body[i] == '\\' {
					i++
				}
			}
		case '{', '[':
			if depth++; depth > MaxDepth {
				return Document{}, ErrNotObject
			}
		case '}', ']':
			depth--
		}
	}
	return parse(body)
}

func parse(body []byte) (Document, error) {
	if !json.Valid(body) {
		return Document{}, ErrNotObject
	}
	d := Document{string(body)}
	if d.text[d.space(0)] != '{' {
		return Document{}, ErrNotObject
	}
	return d, nil
}

// Root is the object itself.
func (d Document) Root() Span {
	i := d.space(0)
	return Span{i, d.end(i)}
}

// Raw is the text of a value.
func (d Document) Raw(s Span) string { return d.text[s.Start:s.End] }

// String decodes a value that is a string.
func (d Document) String(s Span) (string, bool) {
	raw := d.Raw(s)
	if raw == "" || raw[0] != '"' {
		return "", false
	}
	if !strings.ContainsRune(raw, '\\') && utf8.ValidString(raw) {
		return raw[1 : len(raw)-1], true
	}
	var v string
	err := json.Unmarshal([]byte(raw), &v)
	return v, err == nil
}

// Members returns the members of an object, in buf if it has room. A value that is not an object has
// none. A member named twice is refused: two readers may not agree on which one counts.
func (d Document) Members(s Span, buf []Member) ([]Member, error) {
	buf = buf[:0]
	if s.End <= s.Start || d.text[s.Start] != '{' {
		return buf, nil
	}
	var seen map[string]bool // only for an object with many members
	for i := d.space(s.Start + 1); d.text[i] != '}'; {
		end := d.end(i)
		name, ok := d.String(Span{i, end})
		if !ok {
			return buf, ErrNotObject
		}
		i = d.space(d.space(end) + 1)
		if len(buf) == 16 && seen == nil {
			seen = map[string]bool{}
			for _, m := range buf {
				seen[m.Name] = true
			}
		}
		if seen != nil {
			if seen[name] {
				return buf, ErrNotObject
			}
			seen[name] = true
		} else if _, twice := Find(buf, name); twice {
			return buf, ErrNotObject
		}
		value := Span{i, d.end(i)}
		buf = append(buf, Member{name, value})
		i = d.next(value.End)
	}
	return buf, nil
}

// Find returns the value of the member with exactly this name.
func Find(members []Member, name string) (Span, bool) {
	for _, m := range members {
		if m.Name == name {
			return m.Value, true
		}
	}
	return Span{}, false
}

// Items calls f for each item of a list. A value that is not a list has none.
func (d Document) Items(s Span, f func(i int, item Span)) {
	if s.End <= s.Start || d.text[s.Start] != '[' {
		return
	}
	i := d.space(s.Start + 1)
	for n := 0; d.text[i] != ']'; n++ {
		end := d.end(i)
		f(n, Span{i, end})
		i = d.next(end)
	}
}

func (d Document) space(i int) int {
	for i < len(d.text) && (d.text[i] == ' ' || d.text[i] == '\t' || d.text[i] == '\r' || d.text[i] == '\n') {
		i++
	}
	return i
}

// next passes the comma after a value, if there is one.
func (d Document) next(i int) int {
	if i = d.space(i); d.text[i] == ',' {
		i = d.space(i + 1)
	}
	return i
}

// end returns where the value at i of a valid document stops. It does not call itself.
func (d Document) end(i int) int {
	depth := 0
	for ; i < len(d.text); i++ {
		switch d.text[i] {
		case '"':
			for i++; d.text[i] != '"'; i++ {
				if d.text[i] == '\\' {
					i++
				}
			}
			if depth == 0 {
				return i + 1
			}
		case '{', '[':
			depth++
		case '}', ']':
			// At depth 0 this closes what holds a number or a word, which ends here.
			if depth == 0 {
				return i
			}
			if depth--; depth == 0 {
				return i + 1
			}
		case ',', ':', ' ', '\t', '\r', '\n':
			if depth == 0 {
				return i
			}
		}
	}
	return i
}

// Splice returns body with the bytes of one span replaced.
func Splice(body []byte, s Span, value []byte) []byte {
	out := make([]byte, 0, len(body)-(s.End-s.Start)+len(value))
	out = append(append(out, body[:s.Start]...), value...)
	return append(out, body[s.End:]...)
}

// Change is what stands in place of one span of a body.
type Change struct {
	Span  Span
	Value []byte
}

// SpliceAll returns body with every change made, in one pass. The spans do not overlap; their order is free.
func SpliceAll(body []byte, changes []Change) []byte {
	slices.SortFunc(changes, func(a, b Change) int { return a.Span.Start - b.Span.Start })
	size := len(body)
	for _, c := range changes {
		size += len(c.Value) - (c.Span.End - c.Span.Start)
	}
	out := make([]byte, 0, size)
	from := 0
	for _, c := range changes {
		out = append(append(out, body[from:c.Span.Start]...), c.Value...)
		from = c.Span.End
	}
	return append(out, body[from:]...)
}

// Quote writes a string as JSON without escaping <, > and &.
func Quote(s string) []byte {
	var b bytes.Buffer
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	_ = e.Encode(s) // a string always encodes
	return bytes.TrimSuffix(b.Bytes(), []byte("\n"))
}

// ReplaceModel puts name in the fields "model", "response.model", "message.model" and
// "modelVersion" of a plain answer or of one event of a stream. Every other byte is kept.
// What has no such field is returned as it is.
func ReplaceModel(chunk []byte, name string) []byte {
	if t := bytes.TrimLeft(chunk, " \t\r\n"); len(t) > 0 && t[0] == '{' {
		return replaceModel(chunk, name)
	}
	data, ok := eventData(chunk)
	if !ok {
		return chunk
	}
	changed := replaceModel(data, name)
	if bytes.Equal(changed, data) {
		return chunk
	}
	return replaceData(chunk, changed)
}

// replaceModel does not limit the depth: an answer may hold the request's schemas one level deeper.
func replaceModel(body []byte, name string) []byte {
	d, err := parse(body)
	if err != nil {
		return body
	}
	top, err := d.Members(d.Root(), nil)
	if err != nil {
		return body
	}
	var at []Span
	for _, field := range []string{"model", "modelVersion"} {
		if s, ok := Find(top, field); ok {
			at = append(at, s)
		}
	}
	for _, field := range []string{"response", "message"} {
		r, ok := Find(top, field)
		if !ok {
			continue
		}
		inner, err := d.Members(r, nil)
		if s, ok := Find(inner, "model"); ok && err == nil {
			at = append(at, s)
		}
	}
	// From the end, so that the places before stay true.
	slices.SortFunc(at, func(a, b Span) int { return b.Start - a.Start })
	for _, s := range at {
		if d.text[s.Start] == '"' {
			body = Splice(body, s, Quote(name))
		}
	}
	return body
}
