package xlate

import (
	"bytes"
	"encoding/json"

	"github.com/iRavenIO/huginn/internal/driver"
)

// ChatOut writes the answers of the door openai_chat.
type ChatOut struct {
	ID, Model string
	Created   int64
}

func marshal(v any) []byte {
	out, err := json.Marshal(v)
	if err != nil { // only a broken raw value of the provider could do this
		return []byte("{}")
	}
	return out
}

// ChatUsage is a usage in the door's words: cached tokens are part of the prompt, and reasoning
// tokens part of the completion.
func ChatUsage(u driver.Usage) map[string]any {
	prompt := u.InputToken + u.CachedInputToken + u.CacheWriteToken
	completion := u.OutputToken + u.ReasoningToken
	out := map[string]any{"prompt_tokens": prompt, "completion_tokens": completion, "total_tokens": prompt + completion}
	if u.CachedInputToken > 0 {
		out["prompt_tokens_details"] = map[string]any{"cached_tokens": u.CachedInputToken}
	}
	if u.ReasoningToken > 0 {
		out["completion_tokens_details"] = map[string]any{"reasoning_tokens": u.ReasoningToken}
	}
	return out
}

func toolCall(c Call) map[string]any {
	arguments := string(c.Arguments)
	var flat bytes.Buffer
	if json.Compact(&flat, c.Arguments) == nil {
		arguments = flat.String()
	}
	return map[string]any{"id": c.ID, "type": "function",
		"function": map[string]any{"name": c.Name, "arguments": arguments}}
}

// Completion is a whole answer.
func (o ChatOut) Completion(text string, calls []Call, finish string, u driver.Usage) []byte {
	message := map[string]any{"role": "assistant", "content": text}
	if len(calls) > 0 {
		list := make([]any, len(calls))
		for i, c := range calls {
			list[i] = toolCall(c)
		}
		message["tool_calls"] = list
		if text == "" {
			message["content"] = nil
		}
	}
	return marshal(map[string]any{"id": o.ID, "object": "chat.completion", "created": o.Created, "model": o.Model,
		"choices": []any{map[string]any{"index": 0, "message": message, "finish_reason": finish}}, "usage": ChatUsage(u)})
}

func (o ChatOut) event(choices []any, usage map[string]any) []byte {
	v := map[string]any{"id": o.ID, "object": "chat.completion.chunk", "created": o.Created, "model": o.Model, "choices": choices}
	if usage != nil {
		v["usage"] = usage
	}
	return driver.FormatEvent("", marshal(v))
}

// Delta is one event of a stream. finish is empty until the last.
func (o ChatOut) Delta(delta map[string]any, finish string) []byte {
	var f any
	if finish != "" {
		f = finish
	}
	return o.event([]any{map[string]any{"index": 0, "delta": delta, "finish_reason": f}}, nil)
}

// Start is the first event: the role.
func (o ChatOut) Start() []byte {
	return o.Delta(map[string]any{"role": "assistant", "content": ""}, "")
}

// CallStart opens the i-th tool call.
func (o ChatOut) CallStart(i int, id, name, arguments string) []byte {
	return o.Delta(map[string]any{"tool_calls": []any{map[string]any{"index": i, "id": id, "type": "function",
		"function": map[string]any{"name": name, "arguments": arguments}}}}, "")
}

// CallArguments adds to the arguments of the i-th tool call.
func (o ChatOut) CallArguments(i int, arguments string) []byte {
	return o.Delta(map[string]any{"tool_calls": []any{map[string]any{"index": i,
		"function": map[string]any{"arguments": arguments}}}}, "")
}

// Done ends a stream: the usage, when the caller asked for it, and the closing marker.
func (o ChatOut) Done(u driver.Usage, includeUsage bool) [][]byte {
	var out [][]byte
	if includeUsage {
		out = append(out, o.event([]any{}, ChatUsage(u)))
	}
	return append(out, driver.FormatEvent("", []byte("[DONE]")))
}
