// Package anthropic is the driver of the provider anthropic.
package anthropic

import (
	"bytes"
	"context"
	"net/http"
	"slices"
	"strings"

	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/driver/openai"
)

// Driver speaks the protocol of the provider anthropic. It holds no state.
type Driver struct{ chat *openai.Driver }

// New makes the driver.
func New() *Driver { return &Driver{openai.New()} }

var _ driver.Driver = (*Driver)(nil)

// Name is "anthropic".
func (*Driver) Name() string { return "anthropic" }

// Doors are anthropic_messages and native as they are, and openai_chat translated.
func (*Driver) Doors() []driver.Door {
	return []driver.Door{driver.DoorAnthropicMessages, driver.DoorNative, driver.DoorOpenAIChat}
}

// Describe tells the panel what a provider of this driver takes.
func (d *Driver) Describe() driver.Description {
	return driver.Description{Name: d.Name(), Doors: d.Doors(), BaseURL: driver.BaseURL{Free: true},
		Options: []driver.Option{}, Models: known()}
}

// Build makes the outgoing request. Only the headers named here are sent.
func (d *Driver) Build(ctx context.Context, req driver.Request, t driver.Target) (*http.Request, error) {
	var body []byte
	var err error
	version, betas := apiVersion, []string(nil)
	switch req.Door {
	case driver.DoorNative, driver.DoorAnthropicMessages:
		// Other paths, batches among them, cost in ways that are not counted here.
		if req.Door == driver.DoorNative && req.Path != strings.TrimPrefix(pathMessages, "/") {
			return nil, driver.Invalid("path")
		}
		if body, err = driver.SetModel(req.Body, t.UpstreamModel); err == nil {
			err = countable(body)
		}
		// The caller's library reads the answer of its own version.
		if v := req.Header.Get(headerVersion); v != "" {
			version = v
		}
		betas = req.Header.Values(headerBeta)
	case driver.DoorOpenAIChat:
		body, err = fromChat(req.Body, t.UpstreamModel)
	default:
		return nil, driver.Invalid("door")
	}
	if err != nil {
		return nil, err
	}
	out, err := driver.NewRequest(ctx, t, pathMessages, body)
	if err != nil {
		return nil, err
	}
	out.Header.Set(headerKey, t.Secret)
	out.Header.Set(headerVersion, version)
	for _, b := range betas {
		out.Header.Add(headerBeta, b)
	}
	return out, nil
}

// clientTools are the types of tools that run at the caller and cost only their tokens.
var clientTools = []string{"bash_", "text_editor_", "memory_", "computer_", "browser_", "web_fetch_"}

// countable refuses what the provider charges in a way the units cannot count: another speed or region,
// another model that answers, tools with a price of their own, steps of a compaction and writes to the
// cache for an hour. Names are matched exactly, as the provider matches them.
func countable(body []byte) error {
	doc, err := driver.Parse(body)
	if err != nil {
		return driver.Invalid("body")
	}
	c := checked{doc: doc}
	for _, m := range c.members(doc.Root()) {
		switch value := doc.Raw(m.Value); {
		case value == "null":
		case m.Name == "speed" && value != `"standard"`:
			return driver.Unsupported("speed")
		case m.Name == "inference_geo" && value != `"global"`:
			return driver.Unsupported("inference_geo")
		case m.Name == "fallbacks":
			return driver.Unsupported("fallbacks")
		case m.Name == "context_management":
			c.types(c.member(m.Value, "edits"), "compaction", func(kind string) bool { return !strings.HasPrefix(kind, "compact") })
		case m.Name == "tools":
			c.types(m.Value, "server_tool", func(kind string) bool {
				return kind == "custom" || slices.ContainsFunc(clientTools, func(p string) bool { return strings.HasPrefix(kind, p) })
			})
		}
	}
	// An escape could write the name in another way.
	if bytes.Contains(body, []byte("cache_control")) || bytes.Contains(body, []byte(`\u`)) {
		c.shortCache(doc.Root())
	}
	return c.err
}

// checked walks a body and keeps the first refusal.
type checked struct {
	doc driver.Document
	err error
}

func (c *checked) fail(err error) {
	if c.err == nil {
		c.err = err
	}
}

func (c *checked) members(s driver.Span) []driver.Member {
	m, err := c.doc.Members(s, nil)
	if err != nil {
		c.fail(driver.Invalid("body"))
	}
	return m
}

func (c *checked) member(s driver.Span, name string) driver.Span {
	v, _ := driver.Find(c.members(s), name)
	return v
}

// types refuses a list with an item whose "type" is not allowed.
func (c *checked) types(list driver.Span, feature string, allowed func(string) bool) {
	c.doc.Items(list, func(_ int, item driver.Span) {
		if kind, ok := driver.Find(c.members(item), "type"); ok {
			if name, text := c.doc.String(kind); text && !allowed(name) {
				c.fail(driver.Unsupported(feature))
			}
		}
	})
}

// shortCache refuses a cache_control of any depth that keeps its entry longer than five minutes.
func (c *checked) shortCache(s driver.Span) {
	for _, m := range c.members(s) {
		if m.Name == "cache_control" {
			ttl, ok := driver.Find(c.members(m.Value), "ttl")
			if ok && c.doc.Raw(ttl) != `"5m"` && c.doc.Raw(ttl) != "null" {
				c.fail(driver.Unsupported("cache_ttl"))
			}
		}
		c.shortCache(m.Value)
	}
	c.doc.Items(s, func(_ int, item driver.Span) { c.shortCache(item) })
}

// Classify is the table that every driver shares.
func (*Driver) Classify(resp *http.Response, err error) driver.Outcome {
	return driver.Classify(resp, err)
}

// ErrorBody is an error in the shape of the door.
func (d *Driver) ErrorBody(door driver.Door, status int, code, message string) []byte {
	if door == driver.DoorOpenAIChat {
		return d.chat.ErrorBody(door, status, code, message)
	}
	return driver.MessagesErrorBody(status, code, message)
}

// Estimate counts the request as the caller wrote it. A chat is counted as for every driver: the
// gateway asks one driver of a door for all of them.
func (d *Driver) Estimate(req driver.Request) (driver.Estimate, error) {
	if req.Door == driver.DoorOpenAIChat || req.Door == driver.DoorEmbeddings {
		return d.chat.Estimate(req)
	}
	return driver.MessagesEstimate(req.Body)
}

// TextParts returns the caller's text.
func (d *Driver) TextParts(door driver.Door, body []byte) ([]driver.TextPart, error) {
	if door == driver.DoorOpenAIChat {
		return d.chat.TextParts(door, body)
	}
	// The one native path, v1/messages, has the format of the door.
	if door != driver.DoorAnthropicMessages && door != driver.DoorNative {
		return nil, driver.Invalid("door")
	}
	return driver.MessagesTextParts(body)
}

// ReplaceText writes new text at places that TextParts gave.
func (d *Driver) ReplaceText(door driver.Door, body []byte, parts []driver.TextPart) ([]byte, error) {
	if door == driver.DoorOpenAIChat {
		return d.chat.ReplaceText(door, body, parts)
	}
	if door != driver.DoorAnthropicMessages && door != driver.DoorNative {
		return nil, driver.Invalid("door")
	}
	return driver.MessagesReplaceText(body, parts)
}
