package xlate

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"

	"github.com/iRavenIO/huginn/internal/driver"
)

// Messages lets the door anthropic_messages be served by a driver that speaks only openai_chat. The
// other doors are the driver's own.
type Messages struct{ driver.Driver }

var _ driver.Driver = Messages{}

// NewMessages adds the door anthropic_messages to a driver.
func NewMessages(d driver.Driver) Messages { return Messages{d} }

// Doors are the driver's and anthropic_messages.
func (m Messages) Doors() []driver.Door {
	return append(slices.Clone(m.Driver.Doors()), driver.DoorAnthropicMessages)
}

// Describe is the driver's, with the added door also on the models that serve a chat.
func (m Messages) Describe() driver.Description {
	out := m.Driver.Describe()
	out.Doors = m.Doors()
	for i, model := range out.Models {
		if slices.Contains(model.Doors, driver.DoorOpenAIChat) {
			out.Models[i].Doors = append(slices.Clone(model.Doors), driver.DoorAnthropicMessages)
		}
	}
	return out
}

func chatRequest(req driver.Request) (driver.Request, error) {
	body, err := messagesToChat(req.Body)
	if err != nil {
		return req, err
	}
	req.Door, req.Body = driver.DoorOpenAIChat, body
	// The caller's headers belong to another format; none is meant for this provider.
	req.Header = http.Header{}
	return req, nil
}

// Build translates the request and lets the driver build its chat.
func (m Messages) Build(ctx context.Context, req driver.Request, t driver.Target) (*http.Request, error) {
	if req.Door != driver.DoorAnthropicMessages {
		return m.Driver.Build(ctx, req, t)
	}
	chat, err := chatRequest(req)
	if err != nil {
		return nil, err
	}
	return m.Driver.Build(ctx, chat, t)
}

// Read translates the driver's chat answer.
func (m Messages) Read(req driver.Request, resp *http.Response) (driver.Answer, error) {
	if req.Door != driver.DoorAnthropicMessages {
		return m.Driver.Read(req, resp)
	}
	chat, err := chatRequest(req)
	if err != nil {
		return nil, err
	}
	inner, err := m.Driver.Read(chat, resp)
	if err != nil {
		return nil, err
	}
	return &answer{Answer: inner}, nil
}

// Estimate counts the request as the caller wrote it.
func (m Messages) Estimate(req driver.Request) (driver.Estimate, error) {
	if req.Door != driver.DoorAnthropicMessages {
		return m.Driver.Estimate(req)
	}
	return driver.MessagesEstimate(req.Body)
}

// ErrorBody is an error in the shape of the door.
func (m Messages) ErrorBody(door driver.Door, status int, code, message string) []byte {
	if door != driver.DoorAnthropicMessages {
		return m.Driver.ErrorBody(door, status, code, message)
	}
	return driver.MessagesErrorBody(status, code, message)
}

// TextParts returns the caller's text.
func (m Messages) TextParts(door driver.Door, body []byte) ([]driver.TextPart, error) {
	if door != driver.DoorAnthropicMessages {
		return m.Driver.TextParts(door, body)
	}
	return driver.MessagesTextParts(body)
}

// ReplaceText writes new text at places that TextParts gave.
func (m Messages) ReplaceText(door driver.Door, body []byte, parts []driver.TextPart) ([]byte, error) {
	if door != driver.DoorAnthropicMessages {
		return m.Driver.ReplaceText(door, body, parts)
	}
	return driver.MessagesReplaceText(body, parts)
}

// answer turns a chat's answer into a message, one event of the provider at a time.
type answer struct {
	driver.Answer
	queue     [][]byte
	text      string
	id, model string
	finish    string
	begun     bool
	stream    bool
	block     int  // the number of the open block, or of the next one
	open      bool // a block is open
	call      int  // the tool call of the open block, -1 for text
	calls     int  // tool calls seen
	end, done bool
}

type chatMessage struct {
	Content   string `json:"content"`
	Refusal   string `json:"refusal"`
	ToolCalls []struct {
		Index    int    `json:"index"`
		ID       string `json:"id"`
		Function struct {
			Name      string `json:"name"`
			Arguments string `json:"arguments"`
		} `json:"function"`
	} `json:"tool_calls"`
}

type chatAnswer struct {
	ID      string `json:"id"`
	Model   string `json:"model"`
	Choices []struct {
		Index        int         `json:"index"`
		Message      chatMessage `json:"message"`
		Delta        chatMessage `json:"delta"`
		FinishReason string      `json:"finish_reason"`
	} `json:"choices"`
	Error struct {
		Message string `json:"message"`
	} `json:"error"`
}

var stopReasons = map[string]string{"stop": "end_turn", "length": "max_tokens", "tool_calls": "tool_use", "content_filter": "refusal"}

func (a *answer) usage() map[string]any {
	u := a.Usage()
	return map[string]any{"input_tokens": u.InputToken, "cache_read_input_tokens": u.CachedInputToken,
		"cache_creation_input_tokens": u.CacheWriteToken, "output_tokens": u.OutputToken + u.ReasoningToken}
}

func (a *answer) message(content []any, stop any, usage map[string]any) map[string]any {
	return map[string]any{"id": a.id, "type": "message", "role": "assistant", "model": a.model, "content": content,
		"stop_reason": stop, "stop_sequence": nil, "usage": usage}
}

// Next returns one event of a stream, or the whole message once.
func (a *answer) Next() ([]byte, string, bool, error) {
	if a.done {
		return nil, "", true, io.EOF
	}
	for len(a.queue) == 0 && !a.end {
		chunk, text, done, err := a.Answer.Next()
		a.text += text
		if err == nil {
			err = a.take(chunk, done)
		}
		if err != nil {
			a.done = true
			return nil, "", true, err
		}
	}
	var out []byte
	if len(a.queue) > 0 {
		out, a.queue = a.queue[0], a.queue[1:]
	}
	text := a.text
	a.text = ""
	a.done = a.end && len(a.queue) == 0
	return out, text, a.done, nil
}

// take translates one chunk of the inner answer.
func (a *answer) take(chunk []byte, done bool) error {
	switch {
	case a.Status() < 200 || a.Status() >= 300:
		a.queue, a.end = [][]byte{a.refusal(chunk)}, true
		return nil
	case !strings.HasPrefix(strings.ToLower(a.Header().Get("Content-Type")), "text/event-stream") && !a.stream && bytes.HasPrefix(bytes.TrimSpace(chunk), []byte("{")):
		return a.whole(chunk)
	}
	a.stream = true
	if len(chunk) > 0 {
		ev, err := driver.NewEvents(bytes.NewReader(chunk), len(chunk)).Next()
		if err != nil {
			return driver.ErrBroken
		}
		if ev.Data != nil && string(ev.Data) != "[DONE]" {
			if err := a.delta(ev.Data); err != nil {
				return err
			}
		}
	}
	if done {
		return a.close()
	}
	return nil
}

// refusal rewrites the provider's refusal; the inner driver has already taken out what must not be seen.
func (a *answer) refusal(body []byte) []byte {
	var c chatAnswer
	_ = json.Unmarshal(body, &c)
	if c.Error.Message == "" {
		c.Error.Message = "The provider refused the call."
	}
	return driver.MessagesErrorBody(a.Status(), "upstream_error", c.Error.Message)
}

func (a *answer) whole(body []byte) error {
	var c chatAnswer
	if json.Unmarshal(body, &c) != nil || len(c.Choices) != 1 {
		return driver.ErrBroken
	}
	a.id, a.model = c.ID, c.Model
	choice := c.Choices[0]
	m := choice.Message
	stop, ok := stopReasons[choice.FinishReason]
	if !ok {
		return driver.ErrProvider
	}
	content := []any{}
	if m.Content+m.Refusal != "" {
		content = append(content, map[string]any{"type": "text", "text": m.Content + m.Refusal})
	}
	if m.Refusal != "" {
		stop = "refusal"
	}
	for _, t := range m.ToolCalls {
		input := json.RawMessage(t.Function.Arguments)
		if len(input) == 0 {
			input = json.RawMessage("{}")
		}
		if _, err := driver.Parse(input); err != nil {
			return driver.ErrBroken
		}
		content = append(content, map[string]any{"type": "tool_use", "id": t.ID, "name": t.Function.Name, "input": input})
	}
	a.queue, a.end = [][]byte{marshal(a.message(content, stop, a.usage()))}, true
	return nil
}

func (a *answer) emit(kind string, v map[string]any) {
	v["type"] = kind
	a.queue = append(a.queue, driver.FormatEvent(kind, marshal(v)))
}

func (a *answer) delta(data []byte) error {
	var c chatAnswer
	if json.Unmarshal(data, &c) != nil {
		return driver.ErrBroken
	}
	if !a.begun {
		a.begun, a.id, a.model = true, c.ID, c.Model
		a.emit("message_start", map[string]any{"message": a.message([]any{}, nil, map[string]any{"input_tokens": 0, "output_tokens": 0})})
	}
	for _, choice := range c.Choices {
		if choice.Index != 0 {
			return driver.ErrBroken
		}
		if text := choice.Delta.Content + choice.Delta.Refusal; text != "" {
			if !a.open || a.call >= 0 {
				a.start(-1, map[string]any{"type": "text", "text": ""})
			}
			a.emit("content_block_delta", map[string]any{"index": a.block, "delta": map[string]any{"type": "text_delta", "text": text}})
		}
		for _, t := range choice.Delta.ToolCalls {
			// Blocks follow one another: a call that was left cannot be taken up again.
			switch {
			case t.Index == a.calls && t.ID != "":
				a.calls++
				a.start(t.Index, map[string]any{"type": "tool_use", "id": t.ID, "name": t.Function.Name, "input": map[string]any{}})
			case !a.open || t.Index != a.call:
				return driver.ErrBroken
			}
			if t.Function.Arguments != "" {
				a.emit("content_block_delta", map[string]any{"index": a.block,
					"delta": map[string]any{"type": "input_json_delta", "partial_json": t.Function.Arguments}})
			}
		}
		if choice.FinishReason != "" {
			a.finish = choice.FinishReason
		}
	}
	return nil
}

func (a *answer) start(call int, content map[string]any) {
	a.stop()
	a.open, a.call = true, call
	a.emit("content_block_start", map[string]any{"index": a.block, "content_block": content})
}

func (a *answer) stop() {
	if a.open {
		a.emit("content_block_stop", map[string]any{"index": a.block})
		a.open = false
		a.block++
	}
}

func (a *answer) close() error {
	stop, ok := stopReasons[a.finish]
	if !ok {
		return driver.ErrBroken
	}
	a.stop()
	a.emit("message_delta", map[string]any{"delta": map[string]any{"stop_reason": stop, "stop_sequence": nil}, "usage": a.usage()})
	a.emit("message_stop", map[string]any{})
	a.end = true
	return nil
}

// Unwrap is the driver inside, for what this wrapper does not pass on.
func (m Messages) Unwrap() driver.Driver { return m.Driver }
