package xlate

import (
	"encoding/json"

	"github.com/iRavenIO/huginn/internal/driver"
)

// cacheControl is a wish about price, not about the answer. A chat has no word for it, so it is left
// out wherever it may stand.
const cacheControl = "cache_control"

// messagesToChat turns a request of the door anthropic_messages into one of openai_chat.
func messagesToChat(body []byte) ([]byte, error) {
	if _, err := driver.Parse(body); err != nil {
		return nil, driver.Invalid("body")
	}
	f, err := object(body, "body")
	if err != nil {
		return nil, err
	}
	delete(f, cacheControl)
	out := map[string]any{}
	if err := settings(f, out); err != nil {
		return nil, err
	}
	if err := tools(f, out); err != nil {
		return nil, err
	}
	var messages []any
	if system, ok := f["system"]; ok {
		delete(f, "system")
		content, err := texts(system, "system")
		if err != nil {
			return nil, err
		}
		messages = append(messages, map[string]any{"role": "system", "content": content})
	}
	list := f["messages"]
	delete(f, "messages")
	if err := each(list, "messages", func(_ int, raw json.RawMessage) error {
		return message(raw, &messages)
	}); err != nil {
		return nil, err
	}
	out["messages"] = messages
	if err := f.left(); err != nil {
		return nil, err
	}
	return marshal(out), nil
}

func settings(f fields, out map[string]any) error {
	var model, maximum, temperature, topP, stop, metadata, thinking json.RawMessage
	var stream bool
	for name, v := range map[string]any{"model": &model, "max_tokens": &maximum, "temperature": &temperature, "top_p": &topP,
		"stop_sequences": &stop, "metadata": &metadata, "thinking": &thinking, "stream": &stream} {
		if err := f.take(name, v); err != nil {
			return err
		}
	}
	if err := f.only("service_tier", `"auto"`, `"standard_only"`); err != nil {
		return err
	}
	for name, v := range map[string]json.RawMessage{"model": model, "max_completion_tokens": maximum,
		"temperature": temperature, "top_p": topP, "stop": stop} {
		if v != nil {
			out[name] = v
		}
	}
	if stream {
		out["stream"] = true
		out["stream_options"] = map[string]any{"include_usage": true}
	}
	if thinking != nil {
		t, err := object(thinking, "thinking")
		if err != nil || t.only("type", `"disabled"`) != nil || t.left() != nil {
			return driver.Unsupported("thinking")
		}
	}
	if metadata != nil {
		m, err := object(metadata, "metadata")
		if err != nil {
			return err
		}
		var user string
		if err := m.take("user_id", &user); err != nil {
			return err
		}
		if user != "" {
			out["user"] = user
		}
		return m.left()
	}
	return nil
}

func tools(f fields, out map[string]any) error {
	if list, ok := f["tools"]; ok {
		delete(f, "tools")
		var all []any
		if err := each(list, "tools", func(_ int, raw json.RawMessage) error {
			t, err := object(raw, "tools")
			if err != nil {
				return err
			}
			delete(t, cacheControl)
			var fn Tool
			for name, v := range map[string]any{"name": &fn.Name, "description": &fn.Description, "input_schema": &fn.Parameters} {
				if err := t.take(name, v); err != nil {
					return err
				}
			}
			// A tool of the provider's own has another type and cannot be passed on.
			if err := t.only("type", `"custom"`); err != nil {
				return driver.Unsupported("server_tool")
			}
			all = append(all, map[string]any{"type": "function", "function": fn})
			return t.left()
		}); err != nil {
			return err
		}
		out["tools"] = all
	}
	choice, ok := f["tool_choice"]
	if !ok {
		return nil
	}
	delete(f, "tool_choice")
	c, err := object(choice, "tool_choice")
	if err != nil {
		return err
	}
	var kind, name string
	var one bool
	for field, v := range map[string]any{"type": &kind, "name": &name, "disable_parallel_tool_use": &one} {
		if err := c.take(field, v); err != nil {
			return err
		}
	}
	switch kind {
	case "auto", "none":
		out["tool_choice"] = kind
	case "any":
		out["tool_choice"] = "required"
	case "tool":
		out["tool_choice"] = map[string]any{"type": "function", "function": map[string]any{"name": name}}
	default:
		return driver.Unsupported("tool_choice")
	}
	if one {
		out["parallel_tool_calls"] = false
	}
	return c.left()
}

// texts reads a string, or a list of text blocks, into a chat's content.
func texts(raw json.RawMessage, what string) (any, error) {
	if isString(raw) {
		return raw, nil
	}
	out := []any{}
	err := each(raw, what, func(_ int, item json.RawMessage) error {
		b, kind, err := block(item)
		if err != nil {
			return err
		}
		if kind != "text" {
			return driver.Unsupported(what + "." + kind)
		}
		part, err := textPart(b)
		out = append(out, part)
		return err
	})
	return out, err
}

// block reads a content block and its type.
func block(raw json.RawMessage) (fields, string, error) {
	b, err := object(raw, "content")
	if err != nil {
		return nil, "", err
	}
	delete(b, cacheControl)
	var kind string
	return b, kind, b.take("type", &kind)
}

func textPart(b fields) (any, error) {
	var text string
	if err := b.take("text", &text); err != nil {
		return nil, err
	}
	return map[string]any{"type": "text", "text": text}, b.left()
}

// turn collects what one message of the caller becomes.
type turn struct {
	role           string
	results, calls []any
	parts          []any
}

func message(raw json.RawMessage, out *[]any) error {
	f, err := object(raw, "messages")
	if err != nil {
		return err
	}
	var t turn
	var content json.RawMessage
	if err := f.take("role", &t.role); err != nil {
		return err
	}
	if err := f.take("content", &content); err != nil {
		return err
	}
	delete(f, cacheControl)
	if t.role != "user" && t.role != "assistant" {
		return driver.Unsupported("role")
	}
	if err := f.left(); err != nil {
		return err
	}
	if isString(content) {
		*out = append(*out, map[string]any{"role": t.role, "content": content})
		return nil
	}
	if err := each(content, "content", func(_ int, item json.RawMessage) error { return t.add(item) }); err != nil {
		return err
	}
	*out = append(*out, t.results...)
	if len(t.parts) > 0 || len(t.calls) > 0 {
		m := map[string]any{"role": t.role}
		if len(t.parts) > 0 {
			m["content"] = t.parts
		}
		if len(t.calls) > 0 {
			m["tool_calls"] = t.calls
		}
		*out = append(*out, m)
	}
	return nil
}

func (t *turn) add(raw json.RawMessage) error {
	b, kind, err := block(raw)
	if err != nil {
		return err
	}
	var part any
	switch {
	case kind == "text":
		part, err = textPart(b)
	case kind == "image" && t.role == "user":
		part, err = imagePart(b)
	case kind == "tool_use" && t.role == "assistant":
		return t.use(b)
	case kind == "tool_result" && t.role == "user":
		// A chat's tool messages come first: a result after other content would change the order.
		if len(t.parts) > 0 {
			return driver.Unsupported("tool_result_after_content")
		}
		return t.result(b)
	default:
		return driver.Unsupported(kind)
	}
	t.parts = append(t.parts, part)
	return err
}

func imagePart(b fields) (any, error) {
	var source json.RawMessage
	if err := b.take("source", &source); err != nil {
		return nil, err
	}
	s, err := object(source, "source")
	if err != nil {
		return nil, err
	}
	var kind, media, data, url string
	for name, v := range map[string]any{"type": &kind, "media_type": &media, "data": &data, "url": &url} {
		if err := s.take(name, v); err != nil {
			return nil, err
		}
	}
	switch {
	case kind == "base64" && media != "" && data != "":
		url = "data:" + media + ";base64," + data
	case kind != "url" || url == "":
		return nil, driver.Unsupported("image_source")
	}
	if err := s.left(); err != nil {
		return nil, err
	}
	return map[string]any{"type": "image_url", "image_url": map[string]any{"url": url}}, b.left()
}

func (t *turn) use(b fields) error {
	var id, name string
	var input json.RawMessage
	for field, v := range map[string]any{"id": &id, "name": &name, "input": &input} {
		if err := b.take(field, v); err != nil {
			return err
		}
	}
	if input == nil {
		input = json.RawMessage("{}")
	}
	t.calls = append(t.calls, toolCall(Call{ID: id, Name: name, Arguments: input}))
	return b.left()
}

func (t *turn) result(b fields) error {
	var id string
	var content json.RawMessage
	if err := b.take("tool_use_id", &id); err != nil {
		return err
	}
	if err := b.take("content", &content); err != nil {
		return err
	}
	var failed bool
	if err := b.take("is_error", &failed); err != nil {
		return err
	}
	var text any = ""
	if content != nil {
		var err error
		if text, err = texts(content, "tool_result"); err != nil {
			return err
		}
	}
	// A chat has no word for a result that is an error, so its text says it.
	if failed {
		text = asError(text)
	}
	t.results = append(t.results, map[string]any{"role": "tool", "tool_call_id": id, "content": text})
	return b.left()
}

const errorMark = "Error: "

// asError begins the content of a result, a string or a list of text parts, with errorMark.
func asError(content any) any {
	switch c := content.(type) {
	case json.RawMessage:
		var s string
		_ = json.Unmarshal(c, &s) // isString was asked before
		return errorMark + s
	case []any:
		if len(c) > 0 {
			part := c[0].(map[string]any)
			part["text"] = errorMark + part["text"].(string)
			return c
		}
	}
	return errorMark
}
