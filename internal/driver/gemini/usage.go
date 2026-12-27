package gemini

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/xlate"
)

// Read wraps the provider's answer: as it is on the native door, else translated.
func (d *Driver) Read(req driver.Request, resp *http.Response) (driver.Answer, error) {
	var codec driver.Codec
	switch req.Door {
	case driver.DoorNative:
		codec = &passed{}
	case driver.DoorEmbeddings:
		codec = &embeddings{model: upstreamModel(resp)}
	default:
		c, _ := xlate.ParseChat(req.Body) // read once already, to build the request
		codec = &toChat{out: xlate.ChatOut{Created: driver.Created(resp)}, include: c.IncludeUsage}
	}
	secret := ""
	if resp.Request != nil {
		secret = resp.Request.Header.Get(headerKey)
	}
	return driver.NewAnswer(req, resp, driver.Reading{Codec: codec, Secret: secret,
		Estimate: func() int64 {
			est, _ := d.Estimate(req) // a request that was sent has been read before
			return est.InputTokens
		},
		ErrorBody: func(status int) []byte {
			return d.ErrorBody(req.Door, status, "upstream_error", "The provider refused the call.")
		},
	}), nil
}

type counts struct {
	Prompt     int64 `json:"promptTokenCount"`
	Cached     int64 `json:"cachedContentTokenCount"`
	Tools      int64 `json:"toolUsePromptTokenCount"`
	Candidates int64 `json:"candidatesTokenCount"`
	Thoughts   int64 `json:"thoughtsTokenCount"`
}

type answered struct {
	Candidates []struct {
		Content struct {
			Parts []reply `json:"parts"`
		} `json:"content"`
		Finish string `json:"finishReason"`
		Index  int    `json:"index"`
	} `json:"candidates"`
	Feedback struct {
		Block string `json:"blockReason"`
	} `json:"promptFeedback"`
	Usage   *counts         `json:"usageMetadata"`
	Version string          `json:"modelVersion"`
	ID      string          `json:"responseId"`
	Error   json.RawMessage `json:"error"`
}

type reply struct {
	Text    *string `json:"text"`
	Thought bool    `json:"thought"`
	Call    *struct {
		ID   string          `json:"id"`
		Name string          `json:"name"`
		Args json.RawMessage `json:"args"`
	} `json:"functionCall"`
}

func (r reply) produced() string {
	out := ""
	if r.Text != nil {
		out = *r.Text
	}
	if r.Call != nil {
		out += string(r.Call.Args)
	}
	return out
}

type used struct {
	u      driver.Usage
	ended  bool // a finish reason or a block of the prompt has come
	listed bool // a count has come
}

// Usage is the last count: cached tokens are part of the prompt; thoughts are beside the candidates.
func (u *used) Usage() (driver.Usage, bool) { return u.u, u.ended && u.listed }

// parse reads a whole answer or one event of a stream, and keeps its usage.
func (u *used) parse(data []byte) (answered, error) {
	var a answered
	if json.Unmarshal(data, &a) != nil {
		return a, driver.ErrBroken
	}
	if c := a.Usage; c != nil {
		prompt := driver.Count(c.Prompt)
		cached := min(driver.Count(c.Cached), prompt)
		u.u = driver.Usage{InputToken: driver.Count(prompt - cached + driver.Count(c.Tools)), CachedInputToken: cached,
			OutputToken: driver.Count(c.Candidates), ReasoningToken: driver.Count(c.Thoughts)}
		u.listed = true
	}
	if len(a.Error) > 0 && string(a.Error) != "null" {
		return a, driver.ErrProvider
	}
	u.ended = u.ended || a.Feedback.Block != "" || len(a.Candidates) > 0 && a.Candidates[0].Finish != ""
	return a, nil
}

func (a answered) text() string {
	out := ""
	for _, c := range a.Candidates {
		for _, p := range c.Content.Parts {
			out += p.produced()
		}
	}
	return out
}

// passed hands the native answer on as it is.
type passed struct{ used }

func (p *passed) Plain(body []byte) ([]byte, string, error) {
	a, err := p.parse(body)
	if err != nil {
		return nil, "", err
	}
	return body, a.text(), nil
}

// The native door has no stream.
func (p *passed) Event(driver.Event) ([][]byte, string, bool, error) {
	return nil, "", true, driver.ErrBroken
}
func (p *passed) End() ([][]byte, error)            { return nil, driver.ErrBroken }
func (p *passed) Refusal(_ int, body []byte) []byte { return body }

var finishReasons = map[string]string{"STOP": "stop", "MAX_TOKENS": "length", "SAFETY": "content_filter",
	"RECITATION": "content_filter", "LANGUAGE": "content_filter", "BLOCKLIST": "content_filter",
	"PROHIBITED_CONTENT": "content_filter", "SPII": "content_filter", "IMAGE_SAFETY": "content_filter",
	"IMAGE_PROHIBITED_CONTENT": "content_filter", "IMAGE_RECITATION": "content_filter"}

// toChat writes the provider's answer as a chat's.
type toChat struct {
	used
	out     xlate.ChatOut
	include bool
	begun   bool
	calls   []xlate.Call
}

// take turns one answer or event into text and tool calls; thoughts have no place in a chat's answer.
func (t *toChat) take(a answered) (text string, calls []xlate.Call, finish string, err error) {
	if !t.begun {
		t.out.ID, t.out.Model = a.ID, a.Version
	}
	if a.Feedback.Block != "" {
		return "", nil, "content_filter", nil
	}
	if len(a.Candidates) == 0 {
		return "", nil, "", nil
	}
	if len(a.Candidates) > 1 || a.Candidates[0].Index != 0 {
		return "", nil, "", driver.ErrBroken
	}
	for _, p := range a.Candidates[0].Content.Parts {
		switch {
		case p.Thought:
		case p.Call != nil:
			c := xlate.Call{ID: p.Call.ID, Name: p.Call.Name, Arguments: p.Call.Args}
			if c.ID == "" {
				c.ID = "call_" + t.out.ID + "_" + strconv.Itoa(len(t.calls)+len(calls))
			}
			if c.Arguments == nil {
				c.Arguments = json.RawMessage("{}")
			}
			calls = append(calls, c)
		case p.Text != nil:
			text += *p.Text
		default:
			return "", nil, "", driver.ErrBroken
		}
	}
	t.calls = append(t.calls, calls...)
	if reason := a.Candidates[0].Finish; reason != "" {
		var ok bool
		if finish, ok = finishReasons[reason]; !ok {
			return "", nil, "", driver.ErrProvider
		}
		if finish == "stop" && len(t.calls) > 0 {
			finish = "tool_calls"
		}
	}
	return text, calls, finish, nil
}

func (t *toChat) Plain(body []byte) ([]byte, string, error) {
	a, err := t.parse(body)
	if err != nil {
		return nil, "", err
	}
	text, calls, finish, err := t.take(a)
	if err != nil {
		return nil, a.text(), err
	}
	if finish == "" {
		return nil, a.text(), driver.ErrBroken
	}
	u, _ := t.Usage()
	return t.out.Completion(text, calls, finish, u), a.text(), nil
}

func (t *toChat) Event(ev driver.Event) ([][]byte, string, bool, error) {
	if ev.Data == nil {
		return nil, "", false, nil
	}
	a, err := t.parse(ev.Data)
	if err != nil {
		return nil, "", true, err
	}
	first := len(t.calls)
	text, calls, finish, err := t.take(a)
	if err != nil {
		return nil, a.text(), true, err
	}
	var out [][]byte
	if !t.begun {
		t.begun = true
		out = append(out, t.out.Start())
	}
	if text != "" {
		out = append(out, t.out.Delta(map[string]any{"content": text}, ""))
	}
	for i, c := range calls {
		out = append(out, t.out.CallStart(first+i, c.ID, c.Name, string(c.Arguments)))
	}
	if finish == "" {
		return out, a.text(), false, nil
	}
	u, _ := t.Usage()
	out = append(out, t.out.Delta(map[string]any{}, finish))
	return append(out, t.out.Done(u, t.include)...), a.text(), true, nil
}

// End is reached only without a finish reason: the provider has no other end of a stream.
func (t *toChat) End() ([][]byte, error) { return nil, driver.ErrBroken }

// Refusal keeps the provider's words in the shape of a chat's error.
func (t *toChat) Refusal(status int, body []byte) []byte { return refusal(status, body) }

func refusal(status int, body []byte) []byte {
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

// embeddings writes the provider's batch as the door's list.
type embeddings struct {
	used
	model string
}

func (e *embeddings) Plain(body []byte) ([]byte, string, error) {
	var a struct {
		Embeddings []struct {
			Values json.RawMessage `json:"values"`
		} `json:"embeddings"`
		Usage *counts `json:"usageMetadata"`
	}
	if json.Unmarshal(body, &a) != nil {
		return nil, "", driver.ErrBroken
	}
	if a.Usage != nil {
		e.u, e.listed, e.ended = driver.Usage{InputToken: driver.Count(a.Usage.Prompt)}, true, true
	}
	data := make([]any, len(a.Embeddings))
	for i, one := range a.Embeddings {
		if one.Values == nil {
			return nil, "", driver.ErrBroken
		}
		data[i] = map[string]any{"object": "embedding", "index": i, "embedding": one.Values}
	}
	out, err := json.Marshal(map[string]any{"object": "list", "model": e.model, "data": data,
		"usage": map[string]any{"prompt_tokens": e.u.InputToken, "total_tokens": e.u.InputToken}})
	if err != nil {
		return nil, "", driver.ErrBroken
	}
	return out, "", nil
}

func (e *embeddings) Event(driver.Event) ([][]byte, string, bool, error) {
	return nil, "", true, driver.ErrBroken
}
func (e *embeddings) End() ([][]byte, error)                 { return nil, driver.ErrBroken }
func (e *embeddings) Refusal(status int, body []byte) []byte { return refusal(status, body) }

// upstreamModel is the model of the address the request went to; the gateway puts the caller's name
// over it.
func upstreamModel(resp *http.Response) string {
	if resp.Request == nil {
		return ""
	}
	path := resp.Request.URL.Path
	name, _, _ := strings.Cut(path[strings.LastIndex(path, "/")+1:], ":")
	return name
}
