package driver

import (
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// This file reads and writes what the door anthropic_messages needs from a caller's body, for the
// driver that serves it and for the translation alike.

// MessagesErrorBody is an error in the shape of the door anthropic_messages.
func MessagesErrorBody(status int, code, message string) []byte {
	kind, ok := map[int]string{400: "invalid_request_error", 401: "authentication_error", 402: "billing_error",
		403: "permission_error", 404: "not_found_error", 413: "request_too_large", 429: "rate_limit_error",
		504: "timeout_error", 529: "overloaded_error"}[status]
	switch {
	case !ok && status < 500:
		kind = "invalid_request_error"
	case !ok:
		kind = "api_error"
	}
	out, _ := json.Marshal(map[string]any{"type": "error",
		"error": map[string]string{"type": kind, "code": code, "message": message}}) // strings only
	return out
}

// maxTexts bounds the pieces of text one request may give to guards, since each takes memory.
const maxTexts = 100_000

type found struct {
	doc     Document
	parts   []TextPart
	spans   []Span
	data    int64 // characters of pictures and documents given in the body
	images  bool
	invalid bool
}

func (f *found) members(s Span) []Member {
	m, err := f.doc.Members(s, nil)
	f.invalid = f.invalid || err != nil
	return m
}

func (f *found) say(pointer string, s Span) {
	if text, ok := f.doc.String(s); ok {
		f.add(pointer, text, s)
	}
}

func (f *found) add(pointer, text string, s Span) { f.put(TextPart{Pointer: pointer, Text: text}, s) }

func (f *found) put(p TextPart, s Span) {
	if f.invalid = f.invalid || len(f.parts) == maxTexts; !f.invalid {
		f.parts, f.spans = append(f.parts, p), append(f.spans, s)
	}
}

// content is a string or a list of blocks.
func (f *found) content(pointer string, s Span) {
	f.say(pointer, s)
	f.doc.Items(s, func(i int, item Span) {
		at := pointer + "/" + strconv.Itoa(i)
		block, from := f.members(item), len(f.parts)
		for _, m := range block {
			switch m.Name {
			case "text", "thinking", "title", "context", "cited_text":
				f.say(at+"/"+m.Name, m.Value)
			case "citations":
				f.content(at+"/citations", m.Value)
			case "content":
				f.content(at+"/content", m.Value)
			case "input":
				f.values(at+"/input", m.Value)
			case "source":
				inner := f.members(m.Value)
				// A document given as text is read; base64 data is not.
				kind, _ := Find(inner, "type")
				if text, ok := Find(inner, "data"); ok && kind.End > kind.Start && f.doc.Raw(kind) == `"text"` {
					f.say(at+"/source/data", text)
				}
				if list, ok := Find(inner, "content"); ok {
					f.content(at+"/source/content", list)
				}
				if data, ok := Find(inner, "data"); ok {
					if kind, _ := Find(inner, "type"); kind.End > kind.Start && f.doc.Raw(kind) == `"base64"` {
						f.data += int64(data.End - data.Start - 2)
					}
				}
				if kind, ok := Find(block, "type"); ok && f.doc.Raw(kind) == `"image"` {
					f.images = true
				}
			}
		}
		if Signed(f.doc, block) {
			for i := from; i < len(f.parts); i++ {
				f.parts[i].Fixed = true
			}
		}
	})
}

// Signed tells whether the provider checks what an object holds, by a signature or an encrypted copy of it, so
// that nothing of it may be changed.
func Signed(doc Document, members []Member) bool {
	return slices.ContainsFunc(members, func(m Member) bool {
		switch m.Name {
		case "signature", "thoughtSignature", "thought_signature", "encrypted_content", "encrypted_index":
			raw := doc.Raw(m.Value)
			return raw != "null" && raw != `""`
		}
		return false
	})
}

// values are all the strings and numbers inside the input of a tool call.
func (f *found) values(pointer string, s Span) {
	f.say(pointer, s)
	if raw := f.doc.Raw(s); raw != "" && (raw[0] == '-' || raw[0] >= '0' && raw[0] <= '9') {
		f.add(pointer, raw, s)
	}
	for _, m := range f.members(s) {
		f.values(pointer+"/"+strings.ReplaceAll(strings.ReplaceAll(m.Name, "~", "~0"), "/", "~1"), m.Value)
	}
	f.doc.Items(s, func(i int, item Span) { f.values(pointer+"/"+strconv.Itoa(i), item) })
}

func readMessages(body []byte) (*found, []Member, error) {
	doc, err := Parse(body)
	if err != nil {
		return nil, nil, Invalid("body")
	}
	f := &found{doc: doc}
	top := f.members(doc.Root())
	for _, m := range top {
		switch m.Name {
		case "tools":
			f.invalid = !ToolTexts(doc, "/tools", m.Value, f.put) || f.invalid
		case "system":
			f.content("/system", m.Value)
		case "messages":
			doc.Items(m.Value, func(i int, item Span) {
				if c, ok := Find(f.members(item), "content"); ok {
					f.content("/messages/"+strconv.Itoa(i)+"/content", c)
				}
			})
		}
	}
	if f.invalid {
		return nil, nil, Invalid("body")
	}
	return f, top, nil
}

// MessagesTextParts returns the caller's text of a request of the door anthropic_messages.
func MessagesTextParts(body []byte) ([]TextPart, error) {
	f, _, err := readMessages(body)
	if err != nil {
		return nil, err
	}
	return f.parts, nil
}

// MessagesReplaceText writes new text at places that MessagesTextParts gave. Every other byte is kept.
func MessagesReplaceText(body []byte, parts []TextPart) ([]byte, error) {
	f, _, err := readMessages(body)
	if err != nil {
		return nil, err
	}
	return Replace(body, f.parts, f.spans, parts), nil
}

// Replace writes the new text of parts at the places a reader found: have[i] stands at spans[i]. Every
// other byte is kept.
func Replace(body []byte, have []TextPart, spans []Span, parts []TextPart) []byte {
	change := make(map[string]string, len(parts))
	for _, p := range parts {
		change[p.Pointer] = p.Text
	}
	var changes []Change
	for i, one := range have {
		if text, ok := change[one.Pointer]; ok && text != one.Text {
			changes = append(changes, Change{spans[i], Quote(text)})
		}
	}
	if len(changes) == 0 {
		return body
	}
	return SpliceAll(body, changes)
}

// MessagesEstimate counts generously: a third of a token for each character of
// the request, base64 data left out.
func MessagesEstimate(body []byte) (Estimate, error) {
	var est Estimate
	f, top, err := readMessages(body)
	if err != nil {
		return est, err
	}
	est.InputTokens = CharTokens(max(int64(utf8.RuneCount(body))-f.data, 0))
	est.HasImages = f.images
	if s, ok := Find(top, "tools"); ok && f.doc.Raw(s) != "null" && f.doc.Raw(s) != "[]" {
		est.HasTools = true
	}
	if s, ok := Find(top, "max_tokens"); ok && f.doc.Raw(s) != "null" {
		n, err := strconv.ParseInt(f.doc.Raw(s), 10, 64)
		if err != nil || n <= 0 {
			return est, Invalid("max_tokens")
		}
		est.MaxOutputTokens = Count(n)
	}
	return est, nil
}
