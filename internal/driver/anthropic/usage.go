package anthropic

import (
	"encoding/json"
	"net/http"

	"github.com/iRavenIO/huginn/internal/driver"
)

// Read wraps the provider's answer: as it is on the doors that speak its protocol, translated for a chat.
func (d *Driver) Read(req driver.Request, resp *http.Response) (driver.Answer, error) {
	var codec driver.Codec = &passed{}
	if req.Door == driver.DoorOpenAIChat {
		codec = newToChat(req, resp)
	}
	secret := ""
	if resp.Request != nil {
		secret = resp.Request.Header.Get(headerKey)
	}
	return driver.NewAnswer(req, resp, driver.Reading{Codec: codec, RequestID: headerID, Secret: secret,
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
	Input    *int64 `json:"input_tokens"`
	Output   *int64 `json:"output_tokens"`
	Read     *int64 `json:"cache_read_input_tokens"`
	Written  *int64 `json:"cache_creation_input_tokens"`
	Creation *struct {
		Hour int64 `json:"ephemeral_1h_input_tokens"`
	} `json:"cache_creation"`
	Details *struct {
		Thinking int64 `json:"thinking_tokens"`
	} `json:"output_tokens_details"`
	Iterations []counts `json:"iterations"`
}

// event is one event of a stream, or a whole message.
type event struct {
	Type    string  `json:"type"`
	ID      string  `json:"id"`
	Model   string  `json:"model"`
	Usage   *counts `json:"usage"`
	Message *struct {
		ID    string  `json:"id"`
		Model string  `json:"model"`
		Usage *counts `json:"usage"`
	} `json:"message"`
	Index   int     `json:"index"`
	Block   block   `json:"content_block"`
	Delta   block   `json:"delta"`
	Content []block `json:"content"`
	Stop    string  `json:"stop_reason"`
}

// block is a content block or a piece of one; a message_delta's delta has the stop reason.
type block struct {
	Type     string          `json:"type"`
	Text     string          `json:"text"`
	Thinking string          `json:"thinking"`
	Partial  string          `json:"partial_json"`
	ID       string          `json:"id"`
	Name     string          `json:"name"`
	Input    json.RawMessage `json:"input"`
	Stop     string          `json:"stop_reason"`
}

// used keeps the provider's counts. Each count of a stream replaces the one before: they are totals.
type used struct {
	input, output, read, written, hour, thinking int64
	steps                                        driver.Usage // the sum over the steps, when there are several
	final                                        bool
}

func set(to *int64, v *int64) {
	if v != nil {
		*to = driver.Count(*v)
	}
}

func (u *used) take(c *counts) {
	if c == nil {
		return
	}
	set(&u.input, c.Input)
	set(&u.output, c.Output)
	set(&u.read, c.Read)
	set(&u.written, c.Written)
	if c.Creation != nil {
		u.hour = driver.Count(c.Creation.Hour)
	}
	if c.Details != nil {
		u.thinking = driver.Count(c.Details.Thinking)
	}
	if c.Iterations == nil {
		return
	}
	var all driver.Usage
	for _, step := range c.Iterations {
		var s used
		step.Iterations = nil
		s.take(&step)
		all.InputToken = driver.Count(all.InputToken + s.input)
		all.OutputToken = driver.Count(all.OutputToken + s.output)
		all.CachedInputToken = driver.Count(all.CachedInputToken + s.read)
		all.CacheWriteToken = driver.Count(all.CacheWriteToken + s.written)
	}
	u.steps = all
}

// Usage is the count in Huginn's units. A token written to the cache for an hour is priced at 8/5 of
// one written for five minutes, which is what the price is for.
func (u *used) Usage() (driver.Usage, bool) {
	hour := min(u.hour, u.written)
	written := max(u.written+(hour*3+4)/5, u.steps.CacheWriteToken)
	output := max(u.output, u.steps.OutputToken)
	thinking := min(u.thinking, output)
	return driver.Usage{InputToken: max(u.input, u.steps.InputToken), CachedInputToken: max(u.read, u.steps.CachedInputToken),
		CacheWriteToken: written, OutputToken: output - thinking, ReasoningToken: thinking}, u.final
}

// read parses one event and keeps its usage. An error of the provider ends the answer.
func (u *used) parse(data []byte) (event, error) {
	var e event
	if json.Unmarshal(data, &e) != nil {
		return e, driver.ErrBroken
	}
	switch e.Type {
	case "message_start":
		if e.Message == nil {
			return e, driver.ErrBroken
		}
		u.take(e.Message.Usage)
	case "message_delta":
		u.take(e.Usage)
		u.final = e.Usage != nil && e.Usage.Output != nil
	case "error":
		return e, driver.ErrProvider
	}
	return e, nil
}

// text is what an event or a whole block adds to the answer.
func (b block) text() string { return b.Text + b.Thinking + b.Partial }

// passed hands the answer on as it is.
type passed struct{ used }

func (p *passed) Plain(body []byte) ([]byte, string, error) {
	var e event
	if json.Unmarshal(body, &e) != nil {
		return nil, "", driver.ErrBroken
	}
	p.take(e.Usage)
	p.final = e.Usage != nil && e.Usage.Output != nil
	text := ""
	for _, b := range e.Content {
		text += b.text() + string(b.Input)
	}
	return body, text, nil
}

func (p *passed) Event(ev driver.Event) ([][]byte, string, bool, error) {
	if ev.Data == nil {
		return [][]byte{ev.Raw}, "", false, nil
	}
	e, err := p.parse(ev.Data)
	if err != nil {
		return nil, "", true, err
	}
	return [][]byte{ev.Raw}, e.Block.text() + e.Delta.text(), e.Type == "message_stop", nil
}

func (p *passed) End() ([][]byte, error)            { return nil, driver.ErrBroken }
func (p *passed) Refusal(_ int, body []byte) []byte { return body }
