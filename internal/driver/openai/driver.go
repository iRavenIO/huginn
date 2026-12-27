// Package openai is the driver of the provider openai and of every provider compatible with it.
package openai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/errs"

	"github.com/iRavenIO/huginn/internal/driver"
)

// Driver speaks the protocol of the provider openai. It holds no state and starts no goroutine.
type Driver struct{}

// New makes the driver.
func New() *Driver { return &Driver{} }

var _ driver.Driver = (*Driver)(nil)

// Name is "openai".
func (*Driver) Name() string { return "openai" }

// Doors are the driver's own. anthropic_messages is added by package xlate.
func (*Driver) Doors() []driver.Door {
	return []driver.Door{driver.DoorOpenAIChat, driver.DoorOpenAIResponses, driver.DoorEmbeddings, driver.DoorNative}
}

// Describe tells the panel what a provider of this driver takes. The address is free, since a
// compatible provider has its own.
func (d *Driver) Describe() driver.Description {
	return driver.Description{
		Name: d.Name(), Doors: d.Doors(), BaseURL: driver.BaseURL{Free: true},
		Options: []driver.Option{
			{Name: "organization", Label: "Organization", Type: "string"},
			{Name: "project", Label: "Project", Type: "string"},
		},
		Models: known(),
	}
}

func invalid(field string) error {
	return errs.New("invalid_request", map[string]any{"field": field})
}

var errTarget = errors.New("openai: the provider's address, key or options cannot be used")

// Build makes the outgoing request. Only the headers named here are sent, so nothing of the caller's
// own headers, its credential and the odin- headers included, reaches the provider.
func (*Driver) Build(ctx context.Context, req driver.Request, t driver.Target) (*http.Request, error) {
	method, path := http.MethodPost, ""
	switch req.Door {
	case driver.DoorOpenAIChat:
		path = pathChat
	case driver.DoorOpenAIResponses:
		path = pathResponses
	case driver.DoorEmbeddings:
		path = pathEmbeddings
	case driver.DoorNative:
		if !safePath(req.Path) {
			return nil, invalid("path")
		}
		path = "/" + req.Path
		// A request carries no method: one without a body is a read.
		if len(req.Body) == 0 {
			method = http.MethodGet
		}
	default:
		return nil, invalid("door")
	}

	u, err := url.Parse(t.BaseURL)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || u.User != nil ||
		u.RawQuery != "" || u.Fragment != "" || !printable(t.Secret) || t.Secret == "" {
		return nil, errTarget
	}

	// Only OpenAI itself is known to read service_tier as written in its documentation.
	body, err := outgoing(req, t.UpstreamModel, strings.TrimSuffix(strings.ToLower(u.Hostname()), ".") == "api.openai.com")
	if err != nil {
		return nil, err
	}
	out, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(t.BaseURL, "/")+path, bytes.NewReader(body))
	if err != nil {
		return nil, errTarget
	}

	contentType := "application/json"
	if req.Door == driver.DoorNative && req.Header.Get("Content-Type") != "" {
		contentType = req.Header.Get("Content-Type")
	}
	if method == http.MethodPost {
		out.Header.Set("Content-Type", contentType)
	}
	switch accept := req.Header.Get("Accept"); {
	case accept != "":
		out.Header.Set("Accept", accept)
	case req.Stream:
		out.Header.Set("Accept", "text/event-stream")
	default:
		out.Header.Set("Accept", "application/json")
	}
	for _, name := range allowed {
		if v := req.Header.Get(name); v != "" {
			out.Header.Set(name, v)
		}
	}
	// The answer is read for its usage and its trace, so a plain one is asked for.
	out.Header.Set("Accept-Encoding", "identity")
	out.Header.Set("Authorization", "Bearer "+t.Secret)
	for option, header := range map[string]string{"organization": headerOrganization, "project": headerProject} {
		v, ok := t.Options[option]
		if !ok {
			continue
		}
		s, ok := v.(string)
		if !ok || !printable(s) {
			return nil, errTarget
		}
		if s != "" {
			out.Header.Set(header, s)
		}
	}
	return out, nil
}

// outgoing changes the model's name and, for a chat stream, asks for the usage. For OpenAI itself it also asks
// for the standard tier, since the tier "auto" takes what the project is set to, which may cost more.
func outgoing(req driver.Request, model string, own bool) ([]byte, error) {
	r, err := read(req.Door, req.Body, nil)
	if err != nil {
		// A native body need not be JSON, but one that begins as an object is held to the same rules.
		if req.Door == driver.DoorNative && !bytes.HasPrefix(bytes.TrimSpace(req.Body), []byte("{")) {
			return req.Body, nil
		}
		return nil, err
	}
	body := req.Body
	if s, ok := driver.Find(r.top, "model"); ok {
		body = driver.Splice(body, s, driver.Quote(model))
	} else if req.Door != driver.DoorNative {
		return nil, invalid("model")
	}
	if own && (req.Door == driver.DoorOpenAIChat || req.Door == driver.DoorOpenAIResponses) {
		if body, err = standardTier(body); err != nil {
			return nil, err
		}
	}
	if req.Door != driver.DoorOpenAIChat || !r.stream {
		return body, nil
	}
	doc, err := driver.Parse(body)
	if err != nil {
		return nil, invalid("body")
	}
	top, err := doc.Members(doc.Root(), nil)
	if err != nil {
		return nil, invalid("body")
	}
	const whole = `{"include_usage":true}`
	s, ok := driver.Find(top, "stream_options")
	if !ok {
		// The object has a model, so it is not empty.
		at := bytes.IndexByte(body, '{') + 1
		return driver.Splice(body, driver.Span{Start: at, End: at}, []byte(`"stream_options":`+whole+`,`)), nil
	}
	options, err := doc.Members(s, nil)
	if err != nil {
		return nil, invalid("stream_options")
	}
	if v, ok := driver.Find(options, "include_usage"); ok {
		return driver.Splice(body, v, []byte("true")), nil
	}
	switch value := doc.Raw(s); {
	case value != "null" && value[0] != '{':
		return nil, invalid("stream_options")
	case value == "null" || len(options) == 0:
		return driver.Splice(body, s, []byte(whole)), nil
	}
	return driver.Splice(body, driver.Span{Start: s.Start + 1, End: s.Start + 1}, []byte(`"include_usage":true,`)), nil
}

// standardTier writes "service_tier":"default". What else the field may hold was refused before.
func standardTier(body []byte) ([]byte, error) {
	doc, err := driver.Parse(body)
	if err != nil {
		return nil, invalid("body")
	}
	top, err := doc.Members(doc.Root(), nil)
	if err != nil {
		return nil, invalid("body")
	}
	if s, ok := driver.Find(top, "service_tier"); ok {
		return driver.Splice(body, s, []byte(`"default"`)), nil
	}
	// The object has a model, so it is not empty.
	at := bytes.IndexByte(body, '{') + 1
	return driver.Splice(body, driver.Span{Start: at, End: at}, []byte(`"service_tier":"default",`)), nil
}

func printable(s string) bool {
	for _, c := range []byte(s) {
		if c < 0x20 || c > 0x7e {
			return false
		}
	}
	return true
}

// safePath accepts only plain segments, so that a native path cannot leave the base address.
func safePath(p string) bool {
	for _, part := range strings.Split(p, "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
		for _, c := range []byte(part) {
			if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.IndexByte("._-:~", c) >= 0) {
				return false
			}
		}
	}
	return true
}

// Classify is the table that every driver shares.
func (*Driver) Classify(resp *http.Response, err error) driver.Outcome {
	return driver.Classify(resp, err)
}

// ErrorBody is an error in the shape of this provider's doors.
func (*Driver) ErrorBody(_ driver.Door, status int, code, message string) []byte {
	kind := "invalid_request_error"
	switch {
	case status == http.StatusTooManyRequests:
		kind = "rate_limit_error"
	case status >= 500:
		kind = "service_unavailable_error"
	}
	type body struct {
		Message string  `json:"message"`
		Type    string  `json:"type"`
		Param   *string `json:"param"`
		Code    string  `json:"code"`
	}
	out, _ := json.Marshal(map[string]body{"error": {Message: message, Type: kind, Code: code}}) // strings only
	return out
}

var errNoText = errors.New("openai: the text of this door cannot be read")

// maxParts bounds the pieces of text one request may give to guards, since each takes memory.
const maxParts = 100_000

// read is the one reader of a caller's body. It reads each member by its exact name, a level at a
// time, and gives text each string that a guard may change.
func read(door driver.Door, body []byte, text func(w *walker, v driver.Span)) (*walker, error) {
	doc, err := driver.Parse(body)
	if err != nil {
		return nil, invalid("body")
	}
	w := &walker{doc: doc, text: text}
	w.top = w.object(doc.Root())
	switch door {
	case driver.DoorOpenAIChat:
		w.member(w.top, "messages", func(v driver.Span) { w.each(v, w.message) })
		w.member(w.top, "prediction", func(v driver.Span) { w.member(w.object(v), "content", w.content) })
	case driver.DoorOpenAIResponses:
		w.member(w.top, "instructions", w.say)
		w.member(w.top, "input", func(v driver.Span) {
			w.say(v)
			w.each(v, w.message)
		})
	case driver.DoorEmbeddings:
		w.member(w.top, "input", func(v driver.Span) {
			w.say(v)
			w.each(v, w.input)
		})
	case driver.DoorNative:
		// The bodies of completions and moderations. Only a guard reads them: no count depends on it.
		if text == nil {
			break
		}
		w.member(w.top, "messages", func(v driver.Span) { w.each(v, w.message) })
		w.member(w.top, "suffix", w.say)
		for _, name := range []string{"prompt", "input"} {
			w.member(w.top, name, func(v driver.Span) {
				w.say(v)
				w.each(v, w.nativeInput)
			})
		}
	}
	if w.err != nil {
		return nil, invalid("body")
	}
	if s, ok := driver.Find(w.top, "stream"); ok {
		w.stream = doc.Raw(s) == "true"
	}
	for _, name := range []string{"tools", "functions"} {
		if s, ok := driver.Find(w.top, name); ok && doc.Raw(s) != "null" && doc.Raw(s) != "[]" {
			w.tools = true
		}
	}
	// A background answer comes before its usage, so the call would not be counted.
	if door == driver.DoorOpenAIResponses || door == driver.DoorNative {
		if s, ok := driver.Find(w.top, "background"); ok && doc.Raw(s) != "false" && doc.Raw(s) != "null" {
			return nil, errs.New("invalid_request", map[string]any{"feature": "background"})
		}
	}
	if err := w.paid(door); err != nil {
		return nil, err
	}
	return w, w.limits(door)
}

// paid refuses what the provider would bill beside the tokens, or at a higher price: no price covers it.
func (w *walker) paid(door driver.Door) error {
	set := func(name string) (string, bool) {
		s, ok := driver.Find(w.top, name)
		if !ok || w.doc.Raw(s) == "null" {
			return "", false
		}
		return w.doc.Raw(s), true
	}
	if s, ok := driver.Find(w.top, "service_tier"); ok {
		if v, _ := w.doc.String(s); w.doc.Raw(s) != "null" && v != "auto" && v != "default" {
			return invalid("service_tier")
		}
	}
	var refused []string
	switch door {
	case driver.DoorOpenAIChat:
		refused = []string{"web_search_options", "audio"}
		if s, ok := driver.Find(w.top, "modalities"); ok && w.doc.Raw(s) != "null" {
			text := true
			w.doc.Items(s, func(_ int, item driver.Span) {
				v, _ := w.doc.String(item)
				text = text && v == "text"
			})
			if !text || w.doc.Raw(s)[0] != '[' {
				return invalid("modalities")
			}
		}
	case driver.DoorOpenAIResponses:
		// A stored prompt may bring tools of its own.
		refused = []string{"prompt"}
	default:
		return nil
	}
	for _, name := range refused {
		if _, ok := set(name); ok {
			return invalid(name)
		}
	}
	if s, ok := driver.Find(w.top, "tools"); ok && !w.ownTools(s) {
		return invalid("tools")
	}
	// An item of a response's input may declare tools too.
	if s, ok := driver.Find(w.top, "input"); ok && door == driver.DoorOpenAIResponses {
		own := true
		w.doc.Items(s, func(_ int, item driver.Span) {
			m, err := w.doc.Members(item, nil)
			t, has := driver.Find(m, "tools")
			own = own && err == nil && (!has || w.ownTools(t))
		})
		if !own {
			return invalid("input")
		}
	}
	return nil
}

// ownTools tells whether every tool of a list is one that the caller runs.
func (w *walker) ownTools(v driver.Span) bool {
	raw := w.doc.Raw(v)
	if raw == "null" {
		return true
	}
	own := raw[0] == '['
	w.doc.Items(v, func(_ int, item driver.Span) {
		m, err := w.doc.Members(item, nil)
		s, _ := driver.Find(m, "type")
		kind := ""
		if s.End > s.Start {
			kind, _ = w.doc.String(s)
		}
		own = own && err == nil && (kind == "function" || kind == "custom")
	})
	return own
}

// toolTexts gives the texts of the tools that are defined beside the messages, and in items of an input.
func (w *walker) toolTexts(add func(driver.TextPart, driver.Span)) bool {
	ok := true
	for _, name := range []string{"tools", "functions"} {
		if s, has := driver.Find(w.top, name); has {
			ok = driver.ToolTexts(w.doc, "/"+name, s, add) && ok
		}
	}
	if s, has := driver.Find(w.top, "input"); has {
		w.doc.Items(s, func(i int, item driver.Span) {
			m, _ := w.doc.Members(item, nil) // an input of texts or of numbers has no tools
			if t, has := driver.Find(m, "tools"); has {
				ok = driver.ToolTexts(w.doc, "/input/"+strconv.Itoa(i)+"/tools", t, add) && ok
			}
		})
	}
	return ok
}

type step struct {
	name  string // empty for an item of a list
	index int
}

type walker struct {
	doc  driver.Document
	top  []driver.Member
	path []step
	bufs [8][]driver.Member // one for each level that is read
	text func(w *walker, v driver.Span)
	err  error

	stream, tools, images bool
	output                int64 // the limit of output tokens of one answer, or 0
	answers               int64 // how many answers the request asks for
	data                  int64 // characters of base64 data
	escaped               int64 // characters that only escaping added to text
	tokens                int64 // input given as token numbers
	signed                int   // how deep inside what is signed the reading is
}

// keep marks what is read inside a signed object, until the returned function is called.
func (w *walker) keep(m []driver.Member) func() {
	if !driver.Signed(w.doc, m) && !slices.ContainsFunc(m, func(x driver.Member) bool { return x.Name == "extra_content" }) {
		return func() {}
	}
	w.signed++
	return func() { w.signed-- }
}

// pointer is the JSON pointer of the value being read. The names on the way are all fixed ones.
func (w *walker) pointer() string {
	var b []byte
	for _, s := range w.path {
		b = append(b, '/')
		if s.name != "" {
			b = append(b, s.name...)
		} else {
			b = strconv.AppendInt(b, int64(s.index), 10)
		}
	}
	return string(b)
}

func (w *walker) object(v driver.Span) []driver.Member {
	level := len(w.path)
	m, err := w.doc.Members(v, w.bufs[level])
	w.bufs[level] = m
	if err != nil {
		w.err = err
	}
	return m
}

func (w *walker) member(m []driver.Member, name string, f func(driver.Span)) {
	if v, ok := driver.Find(m, name); ok {
		w.path = append(w.path, step{name: name})
		f(v)
		w.path = w.path[:len(w.path)-1]
	}
}

func (w *walker) each(v driver.Span, f func(driver.Span)) {
	w.doc.Items(v, func(i int, item driver.Span) {
		w.path = append(w.path, step{index: i})
		f(item)
		w.path = w.path[:len(w.path)-1]
	})
}

// say takes a value that is text, if it is a string.
func (w *walker) say(v driver.Span) {
	raw := w.doc.Raw(v)
	if raw[0] != '"' {
		return
	}
	for i := 1; i < len(raw)-1; i++ {
		if raw[i] != '\\' {
			continue
		}
		switch {
		case raw[i+1] != 'u':
			w.escaped++
			i++
		case raw[i+2]|0x20 == 'd' && raw[i+3]|0x20 >= 'c' && raw[i+3]|0x20 <= 'f':
			w.escaped += 6 // the second half of a pair adds nothing
			i += 5
		default:
			w.escaped += 5
			i += 5
		}
	}
	if w.text != nil {
		w.text(w, v)
	}
}

// message reads a message of a chat or an item of a response's input.
func (w *walker) message(v driver.Span) {
	m := w.object(v)
	defer w.keep(m)()
	w.member(m, "content", w.content)
	w.member(m, "output", w.content)
	w.member(m, "arguments", w.say)
	w.member(m, "refusal", w.say)
	// What a model showed of its thinking, sent back as history, and the free input of a tool.
	w.member(m, "reasoning_content", w.say)
	w.member(m, "reasoning", w.say)
	w.member(m, "summary", w.content)
	w.member(m, "input", w.say)
	w.member(m, "function_call", w.function)
	w.member(m, "tool_calls", func(v driver.Span) {
		w.each(v, func(v driver.Span) {
			c := w.object(v)
			defer w.keep(c)()
			w.member(c, "function", w.function)
			w.member(c, "custom", func(v driver.Span) { w.member(w.object(v), "input", w.say) })
		})
	})
}

func (w *walker) function(v driver.Span) { w.member(w.object(v), "arguments", w.say) }

// content is a string or a list of parts.
func (w *walker) content(v driver.Span) {
	w.say(v)
	w.each(v, w.part)
}

func (w *walker) part(v driver.Span) {
	m := w.object(v)
	defer w.keep(m)()
	w.member(m, "text", w.say)
	w.member(m, "refusal", w.say)
	w.member(m, "file_data", w.base64)
	w.member(m, "file", func(v driver.Span) { w.member(w.object(v), "file_data", w.base64) })
	w.member(m, "image_url", func(v driver.Span) {
		w.images = true
		w.base64(v)
		w.member(w.object(v), "url", w.base64)
	})
	if s, ok := driver.Find(m, "type"); ok && w.doc.Raw(s) == `"input_image"` {
		w.images = true
	}
}

// base64 marks the data of a picture or a file given in the body, which is not read as text.
func (w *walker) base64(v driver.Span) {
	raw := w.doc.Raw(v)
	if strings.HasPrefix(raw, `"data:`) && strings.Contains(raw[:min(len(raw), 200)], ";base64,") {
		w.data += int64(len(raw) - 2)
	}
}

// input is one item of an embeddings input: a text, a token number, or a list of token numbers.
func (w *walker) input(v driver.Span) {
	switch w.doc.Raw(v)[0] {
	case '"':
		w.say(v)
	case '[':
		w.doc.Items(v, func(int, driver.Span) { w.tokens++ })
	default:
		w.tokens++
	}
}

// nativeInput is one item of a prompt or of an input: a text, a part with text, or token numbers.
func (w *walker) nativeInput(v driver.Span) {
	if w.doc.Raw(v)[0] == '{' {
		w.part(v)
		return
	}
	w.input(v)
}

// The most answers one prompt may ask for, and the most prompts of one request.
const (
	maxChoices = 128
	maxPrompts = 1 << 20
)

// limits reads how many tokens of output the request allows one answer, and how many answers it asks for.
func (w *walker) limits(door driver.Door) error {
	var names []string
	switch door {
	case driver.DoorOpenAIChat:
		names = []string{"max_tokens", "max_completion_tokens", "n"}
	case driver.DoorOpenAIResponses:
		names = []string{"max_output_tokens"}
	case driver.DoorNative:
		names = []string{"max_tokens", "n", "best_of"}
	}
	choices := int64(1)
	for _, name := range names {
		s, ok := driver.Find(w.top, name)
		if !ok || w.doc.Raw(s) == "null" {
			continue
		}
		// A number too large for a float reads as infinite, and is bounded like any large one.
		f, err := strconv.ParseFloat(w.doc.Raw(s), 64)
		if err != nil && !errors.Is(err, strconv.ErrRange) || !(f > 0) {
			return invalid(name)
		}
		v := int64(min(math.Ceil(f), 1<<40))
		switch {
		case name != "n" && name != "best_of":
			w.output = max(w.output, v)
		case v > maxChoices && door == driver.DoorNative:
			return invalid(name)
		default:
			// The provider refuses more than this; a larger one must not overflow here.
			choices = max(choices, min(v, maxChoices))
		}
	}
	// A list of texts, or of lists of tokens, is that many prompts; a list of tokens is one.
	prompts := int64(0)
	if s, ok := driver.Find(w.top, "prompt"); ok && door == driver.DoorNative {
		tokens := false
		w.doc.Items(s, func(i int, item driver.Span) {
			if c := w.doc.Raw(item)[0]; i == 0 && (c == '-' || c >= '0' && c <= '9') {
				tokens = true
			}
			prompts++
		})
		if tokens {
			prompts = 1
		}
		if prompts > maxPrompts {
			return invalid("prompt")
		}
	}
	w.answers = choices * max(prompts, 1)
	return nil
}

func (w *walker) string(v driver.Span) string {
	s, _ := w.doc.String(v)
	return s
}

// TextParts returns the text of the caller that a guard may change. A text given as token numbers cannot be
// read, which is an error, so that a guard cannot take it for a request without text.
func (*Driver) TextParts(door driver.Door, body []byte) ([]driver.TextPart, error) {
	parts, _, err := textParts(door, body)
	return parts, err
}

func textParts(door driver.Door, body []byte) ([]driver.TextPart, []driver.Span, error) {
	if door != driver.DoorOpenAIChat && door != driver.DoorOpenAIResponses && door != driver.DoorEmbeddings &&
		door != driver.DoorNative {
		return nil, nil, errNoText
	}
	var (
		parts []driver.TextPart
		spans []driver.Span
		over  bool
	)
	put := func(p driver.TextPart, v driver.Span) {
		if len(parts) == maxParts {
			over = true
			return
		}
		parts, spans = append(parts, p), append(spans, v)
	}
	w, err := read(door, body, func(w *walker, v driver.Span) {
		// What is over the bound is not built: it takes memory.
		if over = over || len(parts) == maxParts; !over {
			put(driver.TextPart{Pointer: w.pointer(), Text: w.string(v), Fixed: w.signed > 0}, v)
		}
	})
	if err == nil && door != driver.DoorEmbeddings && !w.toolTexts(put) {
		err = invalid("body")
	}
	switch {
	case err == nil && over:
		err = invalid("body")
	case err == nil && w.tokens > 0:
		err = errNoText
	}
	if err != nil {
		return nil, nil, err
	}
	return parts, spans, nil
}

// ReplaceText writes new text at places that TextParts gave. Every other byte is kept.
func (*Driver) ReplaceText(door driver.Door, body []byte, parts []driver.TextPart) ([]byte, error) {
	have, spans, err := textParts(door, body)
	if err != nil {
		return nil, err
	}
	change := make(map[string]string, len(parts))
	for _, p := range parts {
		change[p.Pointer] = p.Text
	}
	changes := make([]driver.Change, 0, len(change))
	for i, h := range have {
		if text, ok := change[h.Pointer]; ok {
			changes = append(changes, driver.Change{Span: spans[i], Value: driver.Quote(text)})
		}
	}
	if len(changes) != len(change) {
		return nil, errNoText
	}
	return driver.SpliceAll(body, changes), nil
}

// Estimate counts generously, since it is what gets reserved: a third of a token for each character
// of the request, names, schemas and tool definitions included. Only the base64 data of a picture or a
// file is left out. Embeddings have no other cost than their input.
func (*Driver) Estimate(req driver.Request) (driver.Estimate, error) {
	var est driver.Estimate
	// Of a native body only the limits are read; its input is counted by the gateway.
	if req.Door == driver.DoorNative {
		w, err := read(req.Door, req.Body, nil)
		switch {
		case err != nil && !bytes.HasPrefix(bytes.TrimSpace(req.Body), []byte("{")):
			return est, nil
		case err != nil:
			return est, err
		}
		est.MaxOutputTokens = w.output
		if w.answers > 1 {
			est.Answers = w.answers
		}
		return est, nil
	}
	var chars int64
	embeddings := req.Door == driver.DoorEmbeddings
	w, err := read(req.Door, req.Body, func(w *walker, v driver.Span) {
		if embeddings {
			chars += int64(utf8.RuneCountInString(w.string(v)))
		}
	})
	if err != nil {
		return est, err
	}
	if !embeddings {
		chars = int64(utf8.RuneCount(req.Body)) - w.data - w.escaped
	}
	est.InputTokens = driver.CharTokens(chars) + w.tokens
	est.MaxOutputTokens, est.HasTools, est.HasImages = w.output, w.tools, w.images
	if w.answers > 1 {
		est.Answers = w.answers
	}
	return est, nil
}

func bound(n int64) int64 { return min(max(n, 0), 1<<40) }
