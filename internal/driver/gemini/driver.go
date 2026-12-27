// Package gemini is the driver of the provider gemini.
package gemini

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/driver/openai"
)

// Driver speaks the protocol of the provider gemini. It holds no state.
type Driver struct{ chat *openai.Driver }

// New makes the driver.
func New() *Driver { return &Driver{openai.New()} }

var _ driver.Driver = (*Driver)(nil)

// Name is "gemini".
func (*Driver) Name() string { return "gemini" }

// Doors are native as it is, and openai_chat and embeddings translated.
func (*Driver) Doors() []driver.Door {
	return []driver.Door{driver.DoorNative, driver.DoorOpenAIChat, driver.DoorEmbeddings}
}

// Describe tells the panel what a provider of this driver takes.
func (d *Driver) Describe() driver.Description {
	return driver.Description{Name: d.Name(), Doors: d.Doors(), BaseURL: driver.BaseURL{Free: true},
		Options: []driver.Option{}, Models: known()}
}

// safeModel accepts a name that can stand in the path without changing what the path asks for.
func safeModel(s string) bool {
	return s != "" && s != "." && s != ".." && !strings.ContainsFunc(s, func(c rune) bool {
		return !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("._-", c))
	})
}

// Build makes the outgoing request. The model stands in the path and no header of the caller is sent.
func (d *Driver) Build(ctx context.Context, req driver.Request, t driver.Target) (*http.Request, error) {
	if !safeModel(t.UpstreamModel) {
		return nil, driver.ErrTarget
	}
	var body []byte
	var err error
	method := methodGenerate
	switch req.Door {
	case driver.DoorNative:
		// The other methods are not counted here.
		if req.Path != methodGenerate {
			return nil, driver.Invalid("path")
		}
		body, err = native(req.Body)
	case driver.DoorOpenAIChat:
		body, err = fromChat(req.Body)
		if req.Stream {
			method = methodStream
		}
	case driver.DoorEmbeddings:
		body, err = fromEmbeddings(req.Body, t.UpstreamModel)
		method = methodEmbed
	default:
		return nil, driver.Invalid("door")
	}
	if err != nil {
		return nil, err
	}
	out, err := driver.NewRequest(ctx, t, pathModels+t.UpstreamModel+":"+method, body)
	if err != nil {
		return nil, err
	}
	if method == methodStream {
		out.URL.RawQuery = "alt=sse"
	}
	out.Header.Set(headerKey, t.Secret)
	return out, nil
}

// fold is a name as the provider reads it: it takes camelCase and snake_case alike.
func fold(name string) string { return strings.ToLower(strings.ReplaceAll(name, "_", "")) }

// folded reads the members of an object under their folded names. One field under two names is refused,
// since the provider may take another than was read. A value that is not an object has no members.
func folded(raw json.RawMessage) (map[string]json.RawMessage, error) {
	out := map[string]json.RawMessage{}
	if t := bytes.TrimSpace(raw); len(t) == 0 || t[0] != '{' {
		return out, nil
	}
	doc, err := driver.Parse(raw)
	if err != nil {
		return nil, driver.Invalid("body")
	}
	members, err := doc.Members(doc.Root(), nil)
	if err != nil {
		return nil, driver.Invalid("body")
	}
	for _, m := range members {
		name := fold(m.Name)
		if _, twice := out[name]; twice {
			return nil, driver.Invalid("body")
		}
		out[name] = json.RawMessage(doc.Raw(m.Value))
	}
	return out, nil
}

type settings struct{ top, generation map[string]json.RawMessage }

func read(body []byte) (settings, error) {
	var s settings
	var err error
	if _, err = driver.Parse(body); err != nil {
		return s, driver.Invalid("body")
	}
	if s.top, err = folded(body); err != nil {
		return s, err
	}
	s.generation, err = folded(s.top["generationconfig"])
	return s, err
}

// native checks a body that goes on as it is, and takes the model out of it.
func native(body []byte) ([]byte, error) {
	s, err := read(body)
	if err != nil {
		return nil, err
	}
	if tier := string(s.top["servicetier"]); tier != "" && tier != "null" && tier != `"standard"` && tier != `"unspecified"` {
		return nil, driver.Unsupported("service_tier")
	}
	var tools []json.RawMessage
	if raw := s.top["tools"]; raw != nil && json.Unmarshal(raw, &tools) != nil {
		// A single object where a list stands is taken by the provider too.
		tools = []json.RawMessage{raw}
	}
	for _, t := range tools {
		members, err := folded(t)
		if err != nil {
			return nil, err
		}
		for name := range members {
			// Search and maps have a price for each query.
			if name != "functiondeclarations" && name != "codeexecution" && name != "urlcontext" {
				return nil, driver.Unsupported("server_tool")
			}
		}
	}
	// Pictures and sound have other prices than text.
	for field, feature := range map[string]string{"speechconfig": "speech_config", "imageconfig": "image_config", "responseformat": "response_format"} {
		if s.generation[field] != nil {
			return nil, driver.Unsupported(feature)
		}
	}
	var modalities []string
	if raw := s.generation["responsemodalities"]; raw != nil && (json.Unmarshal(raw, &modalities) != nil ||
		slices.ContainsFunc(modalities, func(m string) bool { return m != "TEXT" })) {
		return nil, driver.Unsupported("response_modalities")
	}
	return remove(body, "model")
}

// remove cuts one member out of an object; every other byte is kept.
func remove(body []byte, name string) ([]byte, error) {
	doc, err := driver.Parse(body)
	if err != nil {
		return nil, driver.Invalid("body")
	}
	members, err := doc.Members(doc.Root(), nil)
	if err != nil {
		return nil, driver.Invalid("body")
	}
	i := slices.IndexFunc(members, func(m driver.Member) bool { return m.Name == name })
	if i < 0 {
		return body, nil
	}
	// The member begins at its name: the quote before the one that closes it.
	start := bytes.LastIndexByte(body[:members[i].Value.Start], '"')
	start = bytes.LastIndexByte(body[:start], '"')
	end := members[i].Value.End
	if rest := bytes.TrimLeft(body[end:], " \t\r\n"); rest[0] == ',' {
		end = len(body) - len(bytes.TrimLeft(rest[1:], " \t\r\n"))
	} else if before := bytes.TrimRight(body[:start], " \t\r\n"); before[len(before)-1] == ',' {
		start = len(before) - 1
	}
	return driver.Splice(body, driver.Span{Start: start, End: end}, nil), nil
}

// Classify is the shared table, but for a wrong key, which this provider answers with 400: that is for
// the next provider, not for the caller.
func (*Driver) Classify(resp *http.Response, err error) driver.Outcome {
	if err == nil && resp != nil && resp.StatusCode == http.StatusBadRequest {
		head, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		resp.Body = struct {
			io.Reader
			io.Closer
		}{io.MultiReader(bytes.NewReader(head), resp.Body), resp.Body}
		if bytes.Contains(head, []byte(`"API_KEY_INVALID"`)) {
			return driver.NextCandidate
		}
	}
	return driver.Classify(resp, err)
}

// statuses are the provider's names for a status.
var statuses = map[int]string{400: "INVALID_ARGUMENT", 401: "UNAUTHENTICATED", 403: "PERMISSION_DENIED", 404: "NOT_FOUND",
	409: "ABORTED", 413: "INVALID_ARGUMENT", 429: "RESOURCE_EXHAUSTED", 502: "UNAVAILABLE", 503: "UNAVAILABLE", 504: "DEADLINE_EXCEEDED"}

// ErrorBody is an error in the shape of the door: the provider's own on the native one, else a chat's.
func (d *Driver) ErrorBody(door driver.Door, status int, code, message string) []byte {
	if door != driver.DoorNative {
		return d.chat.ErrorBody(door, status, code, message)
	}
	name, ok := statuses[status]
	switch {
	case !ok && status < 500:
		name = "FAILED_PRECONDITION"
	case !ok:
		name = "INTERNAL"
	}
	out, _ := json.Marshal(map[string]any{"error": map[string]any{"code": status, "status": name, "message": message,
		"reason": code}}) // strings and a number only
	return out
}

// Estimate counts the translated doors as every driver does: the gateway asks one driver of a door for
// all of them. Of a native body the limits are read; its input is counted by the gateway.
func (d *Driver) Estimate(req driver.Request) (driver.Estimate, error) {
	if req.Door != driver.DoorNative {
		return d.chat.Estimate(req)
	}
	var est driver.Estimate
	s, err := read(req.Body)
	if err != nil {
		return est, err
	}
	est.InputTokens = driver.CharTokens(int64(utf8.RuneCount(req.Body)))
	for field, to := range map[string]*int64{"maxoutputtokens": &est.MaxOutputTokens, "candidatecount": &est.Answers} {
		if raw := s.generation[field]; raw != nil && string(raw) != "null" {
			if json.Unmarshal(raw, to) != nil || *to <= 0 {
				return est, driver.Invalid(field)
			}
			*to = driver.Count(*to)
		}
	}
	if est.Answers > 128 {
		return est, driver.Invalid("candidateCount")
	}
	return est, nil
}

// TextParts returns the caller's text.
func (d *Driver) TextParts(door driver.Door, body []byte) ([]driver.TextPart, error) {
	if door != driver.DoorNative {
		return d.chat.TextParts(door, body)
	}
	t, err := readTexts(body)
	if err != nil {
		return nil, err
	}
	return t.parts, nil
}

// ReplaceText writes new text at places that TextParts gave.
func (d *Driver) ReplaceText(door driver.Door, body []byte, parts []driver.TextPart) ([]byte, error) {
	if door != driver.DoorNative {
		return d.chat.ReplaceText(door, body, parts)
	}
	t, err := readTexts(body)
	if err != nil {
		return nil, err
	}
	return driver.Replace(body, t.parts, t.spans, parts), nil
}
