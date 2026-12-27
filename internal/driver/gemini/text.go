package gemini

import (
	"strconv"
	"strings"

	"github.com/iRavenIO/huginn/internal/driver"
)

// maxTexts bounds the pieces of text one request may give to guards, since each takes memory.
const maxTexts = 100_000

// texts collects what a caller wrote in a native body, with the places it stands.
type texts struct {
	doc   driver.Document
	parts []driver.TextPart
	spans []driver.Span
	bad   bool
}

// members gives the members of an object by their folded names. One under two names cannot be read.
func (t *texts) members(s driver.Span) map[string]driver.Span {
	list, err := t.doc.Members(s, nil)
	t.bad = t.bad || err != nil
	out := map[string]driver.Span{}
	for _, m := range list {
		_, twice := out[fold(m.Name)]
		t.bad = t.bad || twice
		out[fold(m.Name)] = m.Value
	}
	return out
}

// each visits the items of a list, or the one value that stands where a list may.
func (t *texts) each(pointer string, s driver.Span, f func(string, driver.Span)) {
	if strings.HasPrefix(t.doc.Raw(s), "[") {
		t.doc.Items(s, func(i int, item driver.Span) { f(pointer+"/"+strconv.Itoa(i), item) })
	} else {
		f(pointer, s)
	}
}

func (t *texts) put(p driver.TextPart, s driver.Span) {
	if t.bad = t.bad || len(t.parts) == maxTexts; !t.bad {
		t.parts, t.spans = append(t.parts, p), append(t.spans, s)
	}
}

// values are a string or a number and every one inside an object or a list.
func (t *texts) values(pointer string, s driver.Span) {
	text, ok := t.doc.String(s)
	if raw := t.doc.Raw(s); !ok && raw != "" && (raw[0] == '-' || raw[0] >= '0' && raw[0] <= '9') {
		text, ok = raw, true
	}
	if ok {
		t.put(driver.TextPart{Pointer: pointer, Text: text}, s)
		return
	}
	list, err := t.doc.Members(s, nil)
	t.bad = t.bad || err != nil
	for _, m := range list {
		t.values(pointer+"/"+strings.ReplaceAll(strings.ReplaceAll(m.Name, "~", "~0"), "/", "~1"), m.Value)
	}
	t.doc.Items(s, func(i int, item driver.Span) { t.values(pointer+"/"+strconv.Itoa(i), item) })
}

// content reads the parts of one content; its pointer uses the names as they were written.
func (t *texts) content(pointer string, s driver.Span) {
	list, _ := t.doc.Members(s, nil)
	t.members(s) // refuses one field under two names
	for _, m := range list {
		if fold(m.Name) != "parts" {
			continue
		}
		t.each(pointer+"/"+m.Name, m.Value, func(at string, part driver.Span) {
			_, signed := t.members(part)["thoughtsignature"]
			inner, _ := t.doc.Members(part, nil)
			from := len(t.parts)
			for _, p := range inner {
				switch fold(p.Name) {
				case "text":
					t.values(at+"/"+p.Name, p.Value)
				case "functioncall", "functionresponse":
					t.call(at+"/"+p.Name, p.Value)
				}
			}
			for i := from; signed && i < len(t.parts); i++ {
				t.parts[i].Fixed = true
			}
		})
	}
}

func (t *texts) call(pointer string, s driver.Span) {
	t.members(s)
	list, _ := t.doc.Members(s, nil)
	for _, m := range list {
		if name := fold(m.Name); name == "args" || name == "response" {
			t.values(pointer+"/"+m.Name, m.Value)
		}
	}
}

func readTexts(body []byte) (*texts, error) {
	doc, err := driver.Parse(body)
	if err != nil {
		return nil, driver.Invalid("body")
	}
	t := &texts{doc: doc}
	t.members(doc.Root())
	top, _ := doc.Members(doc.Root(), nil)
	for _, m := range top {
		switch fold(m.Name) {
		case "tools":
			t.bad = !driver.ToolTexts(doc, "/"+m.Name, m.Value, t.put) || t.bad
		case "systeminstruction":
			t.content("/"+m.Name, m.Value)
		case "contents":
			t.each("/"+m.Name, m.Value, t.content)
		}
	}
	if t.bad {
		return nil, driver.Invalid("body")
	}
	return t, nil
}
