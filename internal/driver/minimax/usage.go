package minimax

import (
	"encoding/json"

	"github.com/iRavenIO/huginn/internal/driver"
)

type said struct {
	Content   string `json:"content"`
	Reasoning string `json:"reasoning_content"`
	ToolCalls []struct {
		Function struct {
			Arguments string `json:"arguments"`
		} `json:"function"`
	} `json:"tool_calls"`
}

// text is all that was produced: thinking is billed as output.
func (s said) text() string {
	out := s.Reasoning + s.Content
	for _, c := range s.ToolCalls {
		out += c.Function.Arguments
	}
	return out
}

type message struct {
	Choices []struct {
		Message said   `json:"message"`
		Delta   said   `json:"delta"`
		Finish  string `json:"finish_reason"`
	} `json:"choices"`
	Usage *struct {
		Prompt     *int64 `json:"prompt_tokens"`
		Completion int64  `json:"completion_tokens"`
		Input      struct {
			Cached int64 `json:"cached_tokens"`
		} `json:"prompt_tokens_details"`
		Output struct {
			Reasoning int64 `json:"reasoning_tokens"`
		} `json:"completion_tokens_details"`
	} `json:"usage"`
	Error json.RawMessage `json:"error"`
	Base  struct {
		Status int `json:"status_code"`
	} `json:"base_resp"`
}

// chat hands on the answer as it is and counts it.
type chat struct {
	used     driver.Usage
	counted  bool
	finished bool
	drop     bool // the usage event was asked for by the driver, not by the caller
}

// read parses a whole answer or one event, and keeps its usage: cached tokens are part of the prompt
// and reasoning tokens part of the completion.
func (c *chat) read(data []byte) (message, error) {
	var m message
	if json.Unmarshal(data, &m) != nil {
		return m, driver.ErrBroken
	}
	if u := m.Usage; u != nil && u.Prompt != nil {
		in, out := driver.Count(*u.Prompt), driver.Count(u.Completion)
		cached := min(driver.Count(u.Input.Cached), in)
		reasoning := min(driver.Count(u.Output.Reasoning), out)
		c.used = driver.Usage{InputToken: in - cached, CachedInputToken: cached, OutputToken: out - reasoning, ReasoningToken: reasoning}
		c.counted = true
	}
	// A fault comes with status 200 here; its words are the provider's and are not passed on.
	if m.Base.Status != 0 || len(m.Error) > 0 && string(m.Error) != "null" {
		return m, driver.ErrProvider
	}
	return m, nil
}

func (c *chat) Usage() (driver.Usage, bool) {
	if c.counted {
		return c.used, true
	}
	return driver.Usage{}, false
}

func (c *chat) Plain(body []byte) ([]byte, string, error) {
	m, err := c.read(body)
	if err != nil {
		return nil, "", err
	}
	text := ""
	for _, choice := range m.Choices {
		text += choice.Message.text()
	}
	return body, text, nil
}

func (c *chat) Event(ev driver.Event) ([][]byte, string, bool, error) {
	switch {
	case ev.Data == nil:
		return [][]byte{ev.Raw}, "", false, nil
	case string(ev.Data) == "[DONE]":
		if !c.finished {
			return nil, "", true, driver.ErrBroken
		}
		return [][]byte{ev.Raw}, "", true, nil
	}
	m, err := c.read(ev.Data)
	if err != nil {
		return nil, "", true, err
	}
	text := ""
	for _, choice := range m.Choices {
		text += choice.Delta.text()
		c.finished = c.finished || choice.Finish != ""
	}
	if c.drop && m.Choices != nil && len(m.Choices) == 0 && m.Usage != nil {
		return nil, "", false, nil
	}
	return [][]byte{ev.Raw}, text, false, nil
}

func (c *chat) End() ([][]byte, error) {
	if !c.finished {
		return nil, driver.ErrBroken
	}
	return nil, nil
}

func (c *chat) Refusal(_ int, body []byte) []byte { return body }
