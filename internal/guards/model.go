package guards

// What a model guard asks its model, and how the answer is read. The gateway
// and the try of a guard both use it.

import (
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"
)

const (
	// MaxJudged is how many characters one request to a guard's model judges.
	MaxJudged = 20_000
	// maxPieces is how many such requests a long input gets.
	maxPieces    = 10
	maxReason    = 32
	answerTokens = 100
)

// Failed is the reason of a call that a model guard refused because its model could not be asked or understood.
const Failed = "guard_failed"

var errVerdict = errors.New("guards: not a verdict")

// Request is the body of the call to the guard's model. The text to judge is in the user message only.
func (m ModelConfig) Request(text string) []byte {
	type message struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	}
	b, _ := json.Marshal(map[string]any{"model": m.Name, "temperature": 0, "max_tokens": answerTokens, "messages": []message{
		{"system", m.Instruction + "\nAnswer with one JSON object and nothing else: " +
			`{"allow": true or false, "reason": "<one short word>"}`},
		{"user", text},
	}})
	return b
}

// Verdict reads the answer of a guard's model, strictly: the first object of its content must hold one allow
// that is true or false, and a reason, where there is one, that is a string.
func Verdict(completion []byte) (allow bool, reason string, err error) {
	var c struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if json.Unmarshal(completion, &c) != nil || len(c.Choices) == 0 {
		return false, "", errVerdict
	}
	content := c.Choices[0].Message.Content
	at := strings.IndexByte(content, '{')
	if at < 0 {
		return false, "", errVerdict
	}
	d := json.NewDecoder(strings.NewReader(content[at:]))
	if _, err := d.Token(); err != nil {
		return false, "", errVerdict
	}
	members := map[string]any{}
	for d.More() {
		key, err := d.Token()
		var value any
		if err != nil || d.Decode(&value) != nil {
			return false, "", errVerdict
		}
		name, _ := key.(string)
		if _, twice := members[name]; twice {
			return false, "", errVerdict
		}
		members[name] = value
	}
	if _, err := d.Token(); err != nil {
		return false, "", errVerdict
	}
	allow, ok := members["allow"].(bool)
	if !ok {
		return false, "", errVerdict
	}
	if v, there := members["reason"]; there {
		s, ok := v.(string)
		if !ok {
			return false, "", errVerdict
		}
		reason = code(s)
	}
	return allow, reason, nil
}

// code keeps of a reason the characters a-z, 0-9 and _, and at most 32 of them.
func code(s string) string {
	s = strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '_' {
			return r
		}
		return -1
	}, strings.ToLower(s))
	return s[:min(len(s), maxReason)]
}

// Pieces cuts a text into the parts that are judged one after the other. It gives false for a text that is too
// long to be judged whole.
func Pieces(text string) ([]string, bool) {
	var out []string
	for len(text) > 0 {
		if len(out) == maxPieces {
			return nil, false
		}
		at := 0
		for n := 0; n < MaxJudged && at < len(text); n++ {
			_, size := utf8.DecodeRuneInString(text[at:])
			at += size
		}
		out, text = append(out, text[:at]), text[at:]
	}
	return out, true
}

// Context is how much before the unjudged part of an answer a model guard gets to see.
const Context = lookBack
