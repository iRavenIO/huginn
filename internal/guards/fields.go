package guards

import (
	"strconv"
	"strings"

	"github.com/iRavenIO/huginn/internal/driver"
)

// How the value of a field is read and written.
type form int

const (
	plainText form = iota // a string
	argsText              // a string that holds the arguments of a tool call
	argsValue             // the arguments of a tool call as a JSON value
	probs                 // the likelihood of tokens, which tells the text again
)

// field is one piece of an answer's text in one JSON object: a body, or the data of one event.
type field struct {
	span driver.Span
	form form
	text string
	// lane is empty for a whole text, else what this piece continues, with the places it has in it.
	lane     string
	from, to int
	// place is the lane without the id of the item, where the event says at which place of the answer it is.
	place string
}

type reader struct {
	doc    driver.Document
	stream bool
	// everything says that every string but the fixed ones is text.
	everything bool
	fields     []field
	// ended are the beginnings of the lanes that this object ends; the empty one ends all.
	ended []string
	// place is where the pieces of this event stand, without the id of the item. endedPlace is the same of a text
	// that ends: it counts when no open lane has the id, since some providers give each event another one.
	place, endedPlace string
	bad               bool
}

// The members that hold no text of the answer, or hold what the caller sent, echoed.
var passed = map[string]bool{"usage": true, "error": true, "instructions": true, "tools": true, "metadata": true}

// The members whose string is text of the answer.
var textual = map[string]bool{"content": true, "text": true, "refusal": true, "thinking": true, "reasoning": true,
	"reasoning_content": true, "transcript": true, "output": true, "cited_text": true, "code": true, "summary": true}

// What a client needs as it is, in an answer of a door that Huginn translates: ids, kinds, roles, the names
// of models and tools, the words that are one of a few, signatures and data that is coded. Every other string
// there is text.
var fixed = map[string]bool{"id": true, "object": true, "type": true, "role": true, "model": true, "name": true,
	"status": true, "reason": true, "finish_reason": true, "native_finish_reason": true, "stop_reason": true,
	"system_fingerprint": true, "service_tier": true, "effort": true, "verbosity": true, "truncation": true,
	"signature": true, "thought_signature": true, "thoughtSignature": true, "encrypted_content": true,
	"encrypted_index": true, "data": true, "b64_json": true, "partial_image_b64": true, "file_data": true,
	"media_type": true, "mime_type": true, "format": true, "obfuscation": true, "safety_identifier": true,
	"prompt_cache_key": true, "container": true, "cache_control": true, "response_format": true,
	"tool_choice": true, "modalities": true, "stop_sequence": true, "stop": true, "prompt": true, "language": true, "detail": true,
	"encoding": true, "voice": true, "quality": true, "size": true, "background": true, "output_format": true}

// kept tells whether a member is left as it is where everything else is text.
func kept(name string) bool {
	return fixed[name] || strings.HasSuffix(name, "_id") || strings.HasSuffix(name, "_type")
}

// readFields finds the text of a body or of one event. It is not for a list at the top, which no door has.
func readFields(data []byte, stream, everything bool) (*reader, error) {
	doc, err := driver.Parse(data)
	if err != nil {
		return nil, err
	}
	r := &reader{doc: doc, stream: stream, everything: everything}
	top := r.members(doc.Root())
	lane := ""
	if stream {
		lane = r.event(top)
	}
	for _, m := range top {
		r.member(m, lane)
	}
	if r.bad {
		return nil, driver.ErrNotObject
	}
	if r.place != "" {
		for i := range r.fields {
			if rest, ok := strings.CutPrefix(r.fields[i].lane, lane); ok {
				r.fields[i].place = r.place + rest
			}
		}
	}
	return r, nil
}

// event says what the pieces of this event continue, and which lanes it ends (messages and responses).
func (r *reader) event(top []driver.Member) string {
	kind := r.str(top, "type")
	ids, place := "", ""
	for _, name := range []string{"item_id", "output_index", "content_index", "summary_index"} {
		if s, ok := driver.Find(top, name); ok {
			ids += "/" + r.doc.Raw(s)
			if name == "output_index" || place != "" {
				place += "/" + r.doc.Raw(s)
			}
		}
	}
	at := func(kind string) string {
		if place == "" {
			return ""
		}
		return "r/" + kind + place + "/"
	}
	index := ""
	if s, ok := driver.Find(top, "index"); ok {
		index = r.doc.Raw(s)
	}
	switch {
	case kind == "content_block_delta" || kind == "content_block_start":
		return "b" + index + "/"
	case kind == "content_block_stop":
		r.ended = append(r.ended, "b"+index+"/")
	case kind == "message_stop" || kind == "response.completed" || kind == "response.incomplete":
		r.ended = append(r.ended, "")
	case strings.HasPrefix(kind, "response.") && strings.HasSuffix(kind, ".delta") && !strings.Contains(kind, "audio"):
		r.place = at(strings.TrimSuffix(kind, ".delta"))
		return "r/" + strings.TrimSuffix(kind, ".delta") + ids + "/"
	case strings.HasPrefix(kind, "response.") && strings.HasSuffix(kind, ".done"):
		r.ended = append(r.ended, "r/"+strings.TrimSuffix(kind, ".done")+ids+"/")
		r.endedPlace = at(strings.TrimSuffix(kind, ".done"))
	}
	return ""
}

func (r *reader) members(s driver.Span) []driver.Member {
	m, err := r.doc.Members(s, nil)
	r.bad = r.bad || err != nil
	return m
}

func (r *reader) str(m []driver.Member, name string) string {
	s, ok := driver.Find(m, name)
	if !ok {
		return ""
	}
	v, _ := r.doc.String(s)
	return v
}

func (r *reader) add(s driver.Span, f form, text, lane string) {
	r.fields = append(r.fields, field{span: s, form: f, text: text, lane: lane})
}

func (r *reader) member(m driver.Member, lane string) {
	raw := r.doc.Raw(m.Value)
	switch {
	// An echo of what the caller asked for is no text of the answer.
	case passed[m.Name], r.everything && (m.Name == "format" || m.Name == "response_format" || m.Name == "prompt"):
	case m.Name == "logprobs":
		if raw != "null" && raw != "[]" {
			r.add(m.Value, probs, raw, "")
		}
	case m.Name == "choices" && raw[0] == '[':
		r.doc.Items(m.Value, func(i int, item driver.Span) { r.choice(i, item) })
	case raw[0] == '"':
		text, _ := r.doc.String(m.Value)
		at := ""
		if lane != "" {
			at = lane + m.Name
		}
		switch {
		case m.Name == "arguments" || m.Name == "partial_json" || m.Name == "input":
			r.add(m.Value, argsText, text, at)
		case m.Name == "delta" && strings.HasPrefix(lane, "r/"):
			f := plainText
			if strings.Contains(lane, "arguments") || strings.Contains(lane, "input") {
				f = argsText
			}
			r.add(m.Value, f, text, at)
		case textual[m.Name] || r.everything && !kept(m.Name) && !strings.HasPrefix(text, "data:"):
			r.add(m.Value, plainText, text, at)
		}
	case r.everything && kept(m.Name) && raw[0] == '[':
		// A list under such a name is left alone, but the objects in it are read.
		r.doc.Items(m.Value, func(_ int, item driver.Span) {
			if r.doc.Raw(item)[0] == '{' {
				r.value(item, "")
			}
		})
	case (m.Name == "input" || m.Name == "args" || m.Name == "arguments") && raw[0] == '{':
		if raw != "{}" {
			r.add(m.Value, argsValue, raw, "")
		}
	default:
		r.value(m.Value, lane)
		// The strings of a list are text of its name.
		if r.everything && raw[0] == '[' && !kept(m.Name) {
			r.doc.Items(m.Value, func(i int, item driver.Span) {
				if r.doc.Raw(item)[0] == '"' {
					text, _ := r.doc.String(item)
					at := ""
					if lane != "" {
						at = lane + m.Name + strconv.Itoa(i)
					}
					r.add(item, plainText, text, at)
				}
			})
		}
	}
}

func (r *reader) value(s driver.Span, lane string) {
	switch r.doc.Raw(s)[0] {
	case '{':
		for _, m := range r.members(s) {
			r.member(m, lane)
		}
	case '[':
		r.doc.Items(s, func(i int, item driver.Span) {
			at := lane
			if at != "" {
				at += strconv.Itoa(i) + "/"
			}
			r.value(item, at)
		})
	}
}

// choice reads one choice of a chat or of a completion, whose pieces continue by its index and, for the calls
// of tools, by theirs.
func (r *reader) choice(i int, s driver.Span) {
	m := r.members(s)
	index := strconv.Itoa(i)
	if v, ok := driver.Find(m, "index"); ok {
		index = r.doc.Raw(v)
	}
	lane := ""
	if r.stream {
		lane = "c" + index + "/"
		if v, ok := driver.Find(m, "finish_reason"); ok && r.doc.Raw(v) != "null" {
			r.ended = append(r.ended, lane)
		}
	}
	for _, x := range m {
		if x.Name != "delta" || r.doc.Raw(x.Value)[0] != '{' {
			r.member(x, lane)
			continue
		}
		for _, d := range r.members(x.Value) {
			if d.Name != "tool_calls" {
				r.member(d, lane)
				continue
			}
			r.doc.Items(d.Value, func(j int, call driver.Span) {
				c := r.members(call)
				n := strconv.Itoa(j)
				if v, ok := driver.Find(c, "index"); ok {
					n = r.doc.Raw(v)
				}
				at := ""
				if lane != "" {
					at = lane + "t" + n + "/"
				}
				for _, y := range c {
					r.member(y, at)
				}
			})
		}
	}
}
