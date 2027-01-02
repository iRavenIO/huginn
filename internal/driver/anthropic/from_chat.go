package anthropic

import (
	"encoding/json"
	"net/http"
	"slices"

	"github.com/iRavenIO/odin/pkg/errs"

	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/xlate"
)

type request struct {
	Model     string         `json:"model"`
	MaxTokens int64          `json:"max_tokens"`
	System    []content      `json:"system,omitempty"`
	Messages  []message      `json:"messages"`
	Stream    bool           `json:"stream,omitempty"`
	Stop      []string       `json:"stop_sequences,omitempty"`
	Tools     []tool         `json:"tools,omitempty"`
	Choice    map[string]any `json:"tool_choice,omitempty"`
	Metadata  map[string]any `json:"metadata,omitempty"`
	Output    *output        `json:"output_config,omitempty"`
}

type output struct {
	Effort string `json:"effort"`
}

type message struct {
	Role    string    `json:"role"`
	Content []content `json:"content"`
}

type content struct {
	Type      string          `json:"type"`
	Text      string          `json:"text,omitempty"`
	Source    *source         `json:"source,omitempty"`
	ID        string          `json:"id,omitempty"`
	Name      string          `json:"name,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	ToolUseID string          `json:"tool_use_id,omitempty"`
	Content   string          `json:"content,omitempty"`
}

type source struct {
	Type      string `json:"type"`
	MediaType string `json:"media_type,omitempty"`
	Data      string `json:"data,omitempty"`
	URL       string `json:"url,omitempty"`
}

type tool struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"input_schema"`
}

var pictures = []string{"image/jpeg", "image/png", "image/gif", "image/webp"}

// fromChat writes a chat as a request of the Messages API, which requires a limit of the output: the
// request's own, else the known limit of the model. What the provider would answer with an error is refused here, before
// anything is held for the call.
func fromChat(body []byte, model string) ([]byte, error) {
	c, err := xlate.ParseChat(body)
	if err != nil {
		return nil, err
	}
	switch {
	case c.Temperature != nil:
		return nil, driver.Unsupported("temperature")
	case c.TopP != nil:
		return nil, driver.Unsupported("top_p")
	}
	models := known()
	i := slices.IndexFunc(models, func(m driver.Model) bool { return m.UpstreamModel == model })
	if c.Effort != "" && (i < 0 || !slices.Contains(models[i].Efforts, c.Effort)) {
		// Another level in its place would change what the caller pays without a word.
		return nil, errs.New("invalid_request", map[string]any{"feature": "reasoning_effort", "value": c.Effort[:min(len(c.Effort), 64)]})
	}
	out := request{Model: model, MaxTokens: c.MaxTokens, Stream: c.Stream, Stop: c.Stop}
	if out.MaxTokens == 0 {
		if i < 0 {
			return nil, driver.Unsupported("max_tokens")
		}
		out.MaxTokens = models[i].OutputTokens
	}
	if c.Effort != "" {
		out.Output = &output{c.Effort}
	}
	for _, s := range c.System {
		out.System = append(out.System, content{Type: "text", Text: s})
	}
	for _, m := range c.Messages {
		if err := out.add(m); err != nil {
			return nil, err
		}
	}
	for _, t := range c.Tools {
		schema := t.Parameters
		if schema == nil {
			schema = json.RawMessage(`{"type":"object"}`)
		}
		out.Tools = append(out.Tools, tool{t.Name, t.Description, schema})
	}
	out.Choice = choice(c)
	if c.User != "" {
		out.Metadata = map[string]any{"user_id": c.User}
	}
	return json.Marshal(out)
}

func choice(c xlate.Chat) map[string]any {
	kind := map[string]string{"auto": "auto", "none": "none", "required": "any", "function": "tool"}[c.Choice]
	if kind == "" {
		if !c.OneToolOnly || len(c.Tools) == 0 {
			return nil
		}
		kind = "auto"
	}
	out := map[string]any{"type": kind}
	if kind == "tool" {
		out["name"] = c.ChoiceName
	}
	if c.OneToolOnly && kind != "none" {
		out["disable_parallel_tool_use"] = true
	}
	return out
}

// add puts one message of the chat into the request. A tool's result is content of the user, and what
// follows one another of the same role is one message.
func (r *request) add(m xlate.Message) error {
	role := m.Role
	var list []content
	if role == "tool" {
		role = "user"
		text := ""
		for _, p := range m.Parts {
			text += p.Text
		}
		list = []content{{Type: "tool_result", ToolUseID: m.CallID, Content: text}}
	} else {
		for _, p := range m.Parts {
			c := content{Type: "text", Text: p.Text}
			if img := p.Image; img != nil {
				switch {
				case img.URL != "":
					c = content{Type: "image", Source: &source{Type: "url", URL: img.URL}}
				case slices.Contains(pictures, img.Type):
					c = content{Type: "image", Source: &source{Type: "base64", MediaType: img.Type, Data: img.Data}}
				default:
					return driver.Unsupported("image_type")
				}
			}
			list = append(list, c)
		}
		for _, call := range m.Calls {
			list = append(list, content{Type: "tool_use", ID: call.ID, Name: call.Name, Input: call.Arguments})
		}
	}
	if n := len(r.Messages); n > 0 && r.Messages[n-1].Role == role {
		r.Messages[n-1].Content = append(r.Messages[n-1].Content, list...)
		return nil
	}
	r.Messages = append(r.Messages, message{role, list})
	return nil
}

var finishReasons = map[string]string{"end_turn": "stop", "stop_sequence": "stop", "max_tokens": "length",
	"model_context_window_exceeded": "length", "tool_use": "tool_calls", "refusal": "content_filter"}

// toChat writes the provider's answer as a chat's.
type toChat struct {
	used
	out     xlate.ChatOut
	include bool
	calls   map[int]int // the number of a content block to the number of its tool call
	finish  string
}

func newToChat(req driver.Request, resp *http.Response) *toChat {
	c, _ := xlate.ParseChat(req.Body) // read once already, to build the request
	return &toChat{out: xlate.ChatOut{Created: driver.Created(resp)}, include: c.IncludeUsage, calls: map[int]int{}}
}

func (t *toChat) Plain(body []byte) ([]byte, string, error) {
	var e event
	if json.Unmarshal(body, &e) != nil {
		return nil, "", driver.ErrBroken
	}
	t.take(e.Usage)
	t.final = e.Usage != nil && e.Usage.Output != nil
	var text, hidden string
	var calls []xlate.Call
	for _, b := range e.Content {
		switch b.Type {
		case "text":
			text += b.Text
		case "tool_use":
			calls = append(calls, xlate.Call{ID: b.ID, Name: b.Name, Arguments: b.Input})
			hidden += string(b.Input)
		case "thinking", "redacted_thinking": // a chat's answer has no place for thinking
		default:
			return nil, "", driver.ErrBroken
		}
	}
	finish, ok := finishReasons[e.Stop]
	if !ok {
		return nil, "", driver.ErrProvider
	}
	t.out.ID, t.out.Model = e.ID, e.Model
	u, _ := t.Usage()
	return t.out.Completion(text, calls, finish, u), text + hidden, nil
}

func (t *toChat) Event(ev driver.Event) ([][]byte, string, bool, error) {
	if ev.Data == nil {
		return nil, "", false, nil
	}
	e, err := t.parse(ev.Data)
	if err != nil {
		return nil, "", true, err
	}
	switch e.Type {
	case "message_start":
		t.out.ID, t.out.Model = e.Message.ID, e.Message.Model
		return [][]byte{t.out.Start()}, "", false, nil
	case "content_block_start":
		return t.open(e)
	case "content_block_delta":
		return t.piece(e)
	case "message_delta":
		t.finish = e.Delta.Stop
	case "message_stop":
		finish, ok := finishReasons[t.finish]
		if !ok {
			return nil, "", true, driver.ErrProvider
		}
		u, _ := t.Usage()
		return append([][]byte{t.out.Delta(map[string]any{}, finish)}, t.out.Done(u, t.include)...), "", true, nil
	}
	return nil, "", false, nil
}

func (t *toChat) open(e event) ([][]byte, string, bool, error) {
	switch e.Block.Type {
	case "text", "thinking", "redacted_thinking":
		return nil, "", false, nil
	case "tool_use":
		i := len(t.calls)
		t.calls[e.Index] = i
		return [][]byte{t.out.CallStart(i, e.Block.ID, e.Block.Name, "")}, "", false, nil
	}
	return nil, "", true, driver.ErrBroken
}

func (t *toChat) piece(e event) ([][]byte, string, bool, error) {
	switch e.Delta.Type {
	case "text_delta":
		return [][]byte{t.out.Delta(map[string]any{"content": e.Delta.Text}, "")}, e.Delta.Text, false, nil
	case "input_json_delta":
		i, ok := t.calls[e.Index]
		if !ok {
			return nil, "", true, driver.ErrBroken
		}
		if e.Delta.Partial == "" {
			return nil, "", false, nil
		}
		return [][]byte{t.out.CallArguments(i, e.Delta.Partial)}, e.Delta.Partial, false, nil
	}
	return nil, "", false, nil
}

func (t *toChat) End() ([][]byte, error) { return nil, driver.ErrBroken }

// Refusal keeps the provider's words in the shape of a chat's error.
func (t *toChat) Refusal(status int, body []byte) []byte {
	var v struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	_ = json.Unmarshal(body, &v)
	if v.Error.Message == "" {
		v.Error.Message = "The provider refused the call."
	}
	return New().ErrorBody(driver.DoorOpenAIChat, status, "upstream_error", v.Error.Message)
}
