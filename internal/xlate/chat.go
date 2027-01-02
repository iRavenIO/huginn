package xlate

import (
	"encoding/json"
	"strings"

	"github.com/iRavenIO/huginn/internal/driver"
)

// Chat is a request of the door openai_chat, as far as a translation can carry it.
type Chat struct {
	Stream, IncludeUsage bool
	MaxTokens            int64 // 0 when the request sets none
	Temperature, TopP    *json.Number
	Effort               string // reasoning_effort, or "" when the request sets none
	Stop                 []string
	User                 string
	System               []string // the texts of the system and developer messages that come first
	Messages             []Message
	Tools                []Tool
	Choice               string // "", "auto", "none", "required" or "function"
	ChoiceName           string
	OneToolOnly          bool // parallel_tool_calls is false
}

// Message is one message of the conversation: of "user", "assistant" or "tool".
type Message struct {
	Role   string
	Parts  []Part
	Calls  []Call // of an assistant
	CallID string // of a tool's result
	Name   string // of a tool's result: the function that was called
}

// Part is a text or a picture.
type Part struct {
	Text  string
	Image *Image
}

// Image is a picture given as base64 (Type and Data) or by its address.
type Image struct{ Type, Data, URL string }

// Call is a tool call. Arguments is a JSON object.
type Call struct {
	ID, Name  string
	Arguments json.RawMessage
}

// Tool is a function the model may call.
type Tool struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters,omitempty"`
}

// ParseChat reads a request of the door openai_chat.
func ParseChat(body []byte) (Chat, error) {
	var c Chat
	if _, err := driver.Parse(body); err != nil {
		return c, driver.Invalid("body")
	}
	f, err := object(body, "body")
	if err != nil {
		return c, err
	}
	delete(f, "model")
	if err := c.settings(f); err != nil {
		return c, err
	}
	if err := c.tools(f); err != nil {
		return c, err
	}
	messages := f["messages"]
	delete(f, "messages")
	if err := each(messages, "messages", c.message); err != nil {
		return c, err
	}
	return c, f.left()
}

func (c *Chat) settings(f fields) error {
	var stop json.RawMessage
	var options json.RawMessage
	var older int64
	var effort *string
	var parallel = true
	n := 1
	for name, v := range map[string]any{"stream": &c.Stream, "max_completion_tokens": &c.MaxTokens, "max_tokens": &older,
		"temperature": &c.Temperature, "top_p": &c.TopP, "reasoning_effort": &effort, "stop": &stop, "user": &c.User, "stream_options": &options,
		"parallel_tool_calls": &parallel, "n": &n} {
		if err := f.take(name, v); err != nil {
			return err
		}
	}
	if n != 1 {
		return driver.Unsupported("n")
	}
	if c.MaxTokens == 0 {
		c.MaxTokens = older
	}
	if c.MaxTokens < 0 {
		return driver.Invalid("max_tokens")
	}
	c.OneToolOnly = !parallel
	if effort != nil {
		if *effort == "" {
			return driver.Invalid("reasoning_effort")
		}
		c.Effort = *effort
	}
	for name, values := range map[string][]string{"store": {"false"}, "logprobs": {"false"}, "presence_penalty": {"0"},
		"frequency_penalty": {"0"}, "response_format": {`{"type":"text"}`}, "modalities": {`["text"]`},
		"service_tier": {`"auto"`, `"default"`}} {
		if err := f.only(name, values...); err != nil {
			return err
		}
	}
	if stop != nil {
		if isString(stop) {
			stop = append(append(json.RawMessage("["), stop...), ']')
		}
		if json.Unmarshal(stop, &c.Stop) != nil {
			return driver.Invalid("stop")
		}
	}
	if options != nil {
		o, err := object(options, "stream_options")
		if err != nil {
			return err
		}
		if err := o.take("include_usage", &c.IncludeUsage); err != nil {
			return err
		}
		return o.left()
	}
	return nil
}

func (c *Chat) tools(f fields) error {
	if list, ok := f["tools"]; ok {
		delete(f, "tools")
		if err := each(list, "tools", c.tool); err != nil {
			return err
		}
	}
	choice, ok := f["tool_choice"]
	if !ok {
		return nil
	}
	delete(f, "tool_choice")
	if isString(choice) {
		_ = json.Unmarshal(choice, &c.Choice)
		if c.Choice != "auto" && c.Choice != "none" && c.Choice != "required" {
			return driver.Unsupported("tool_choice")
		}
		return nil
	}
	fn, err := function(choice, "tool_choice")
	if err != nil {
		return err
	}
	c.Choice = "function"
	if err := fn.take("name", &c.ChoiceName); err != nil {
		return err
	}
	return fn.left()
}

// function reads {"type":"function","function":{...}} and returns the inner object.
func function(raw json.RawMessage, what string) (fields, error) {
	f, err := object(raw, what)
	if err != nil {
		return nil, err
	}
	var kind string
	var inner json.RawMessage
	if err := f.take("type", &kind); err != nil || kind != "function" {
		return nil, driver.Unsupported(what)
	}
	if err := f.take("function", &inner); err != nil {
		return nil, err
	}
	if err := f.left(); err != nil {
		return nil, err
	}
	return object(inner, what)
}

func (c *Chat) tool(_ int, raw json.RawMessage) error {
	fn, err := function(raw, "tools")
	if err != nil {
		return err
	}
	var t Tool
	for name, v := range map[string]any{"name": &t.Name, "description": &t.Description, "parameters": &t.Parameters} {
		if err := fn.take(name, v); err != nil {
			return err
		}
	}
	if err := fn.only("strict", "false"); err != nil {
		return err
	}
	c.Tools = append(c.Tools, t)
	return fn.left()
}

func (c *Chat) message(_ int, raw json.RawMessage) error {
	f, err := object(raw, "messages")
	if err != nil {
		return err
	}
	var m Message
	var content, calls json.RawMessage
	for name, v := range map[string]any{"role": &m.Role, "content": &content, "tool_calls": &calls, "tool_call_id": &m.CallID} {
		if err := f.take(name, v); err != nil {
			return err
		}
	}
	if err := f.left(); err != nil {
		return err
	}
	if content != nil {
		if m.Parts, err = parts(content); err != nil {
			return err
		}
	}
	if calls != nil {
		if m.Role != "assistant" {
			return driver.Invalid("tool_calls")
		}
		if err := each(calls, "tool_calls", m.call); err != nil {
			return err
		}
	}
	return c.add(m)
}

func (c *Chat) add(m Message) error {
	images := false
	for _, p := range m.Parts {
		images = images || p.Image != nil
	}
	switch m.Role {
	case "system", "developer":
		// A later system message has no place in the providers' formats without moving it.
		if len(c.Messages) > 0 {
			return driver.Unsupported("system_after_messages")
		}
		if images {
			return driver.Unsupported("system_image")
		}
		for _, p := range m.Parts {
			c.System = append(c.System, p.Text)
		}
		return nil
	case "tool":
		if images {
			return driver.Unsupported("tool_result_image")
		}
		if m.Name = c.called(m.CallID); m.Name == "" {
			return driver.Invalid("tool_call_id")
		}
	case "user", "assistant":
	default:
		return driver.Unsupported("role")
	}
	c.Messages = append(c.Messages, m)
	return nil
}

// called is the function of an earlier tool call with this id.
func (c *Chat) called(id string) string {
	for _, m := range c.Messages {
		for _, call := range m.Calls {
			if call.ID == id {
				return call.Name
			}
		}
	}
	return ""
}

func (m *Message) call(_ int, raw json.RawMessage) error {
	f, err := object(raw, "tool_calls")
	if err != nil {
		return err
	}
	var call Call
	if err := f.take("id", &call.ID); err != nil {
		return err
	}
	delete(f, "index")
	rest, err := json.Marshal(f)
	if err != nil {
		return driver.Invalid("tool_calls")
	}
	fn, err := function(rest, "tool_calls")
	if err != nil {
		return err
	}
	var arguments string
	if err := fn.take("name", &call.Name); err != nil {
		return err
	}
	if err := fn.take("arguments", &arguments); err != nil {
		return err
	}
	if arguments == "" {
		arguments = "{}"
	}
	if _, err := driver.Parse([]byte(arguments)); err != nil {
		return driver.Invalid("arguments")
	}
	call.Arguments = json.RawMessage(arguments)
	m.Calls = append(m.Calls, call)
	return fn.left()
}

// parts reads a content: a string or a list of text and picture parts.
func parts(content json.RawMessage) ([]Part, error) {
	if isString(content) {
		var s string
		if json.Unmarshal(content, &s) != nil {
			return nil, driver.Invalid("content")
		}
		if s == "" {
			return nil, nil
		}
		return []Part{{Text: s}}, nil
	}
	var out []Part
	err := each(content, "content", func(_ int, raw json.RawMessage) error {
		f, err := object(raw, "content")
		if err != nil {
			return err
		}
		var kind string
		if err := f.take("type", &kind); err != nil {
			return err
		}
		var p Part
		switch kind {
		case "text":
			if err := f.take("text", &p.Text); err != nil {
				return err
			}
		case "image_url":
			var inner json.RawMessage
			if err := f.take("image_url", &inner); err != nil {
				return err
			}
			if p.Image, err = picture(inner); err != nil {
				return err
			}
		default:
			return driver.Unsupported(kind)
		}
		out = append(out, p)
		return f.left()
	})
	return out, err
}

func picture(raw json.RawMessage) (*Image, error) {
	f, err := object(raw, "image_url")
	if err != nil {
		return nil, err
	}
	var url string
	if err := f.take("url", &url); err != nil {
		return nil, err
	}
	if err := f.only("detail", `"auto"`); err != nil {
		return nil, err
	}
	if err := f.left(); err != nil {
		return nil, err
	}
	if rest, ok := strings.CutPrefix(url, "data:"); ok {
		kind, data, ok := strings.Cut(rest, ";base64,")
		if !ok || data == "" {
			return nil, driver.Unsupported("image_url")
		}
		return &Image{Type: kind, Data: data}, nil
	}
	if !strings.HasPrefix(url, "https://") && !strings.HasPrefix(url, "http://") {
		return nil, driver.Unsupported("image_url")
	}
	return &Image{URL: url}, nil
}
