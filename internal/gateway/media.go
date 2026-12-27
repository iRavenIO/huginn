package gateway

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"path/filepath"
	"slices"
	"strings"

	"github.com/iRavenIO/odin/pkg/blob"
)

// Pictures, sound and video are lifted out of the content before it is sent: the file goes to the object store
// under <tenant>/saga/media/ and the content holds odin-media://<sha256>/<type> in its place. Everything here reads what a caller or a provider sent and trusts none of it.
const (
	notKept    = "[media not kept]"
	maxFiles   = 16
	maxParts   = 100
	maxHeading = 128 // of a data address, up to its data
)

var errTooLargeRecord = errors.New("gateway: the record does not fit")

// mediaTypes are the types that are kept, the same as Saga's.
var mediaTypes = []string{"image/png", "image/jpeg", "image/gif", "image/webp", "audio/mpeg", "audio/wav", "audio/ogg",
	"audio/mp4", "video/mp4", "video/webm", "application/pdf"}

// The formats a document names that are of a kept type: of sound, of made pictures, and of a file by the end of
// its name. A bare AAC stream is not audio/mp4, so it is not in the list.
var (
	soundTypes = map[string]string{"mp3": "audio/mpeg", "wav": "audio/wav", "opus": "audio/ogg", "ogg": "audio/ogg",
		"mp4": "audio/mp4", "m4a": "audio/mp4"}
	imageTypes = map[string]string{"png": "image/png", "jpeg": "image/jpeg", "jpg": "image/jpeg", "webp": "image/webp"}
	fileTypes  = map[string]string{".pdf": "application/pdf", ".png": "image/png", ".jpg": "image/jpeg",
		".jpeg": "image/jpeg", ".gif": "image/gif", ".webp": "image/webp", ".mp3": "audio/mpeg", ".wav": "audio/wav",
		".ogg": "audio/ogg", ".mp4": "video/mp4", ".webm": "video/webm"}
)

// joinable are the types whose pieces can be joined byte after byte.
var joinable = []string{"audio/mpeg", "audio/ogg"}

// MediaStore keeps a file under its hash. A file that is there is not written again.
type MediaStore interface {
	Keep(ctx context.Context, sha string, data []byte) error
}

// BlobMedia keeps files in the object store. Open gives the part of the store that belongs to Saga; only keys
// under media/ are written.
type BlobMedia struct {
	Open func(context.Context) (*blob.Store, error)
}

// Keep writes the file if it is not there.
func (m BlobMedia) Keep(ctx context.Context, sha string, data []byte) error {
	s, err := m.Open(ctx)
	if err != nil {
		return err
	}
	key := "media/" + sha
	list, err := s.List(ctx, key, "")
	if err != nil {
		return err
	}
	if slices.ContainsFunc(list, func(o blob.Object) bool { return o.Key == key }) {
		return nil
	}
	return s.Put(ctx, key, bytes.NewReader(data), int64(len(data)))
}

// lifter lifts the files of one call.
type lifter struct {
	ctx   context.Context
	store MediaStore
	max   int64 // of one file
	down  bool  // the store did not answer, and is not asked again
	refs  []string
	seen  map[string]string // the reference of each file, by its hash
	notes []string
	// What the request asked for, where an answer does not say it.
	sound   string // audio.format
	picture string // output_format
}

func (l *lifter) note(reason string) string {
	if n := "media:" + reason; !slices.Contains(l.notes, n) {
		l.notes = append(l.notes, n)
	}
	return notKept
}

// file stores one file and answers what the content holds in its place.
func (l *lifter) file(typ string, data []byte) string {
	if !slices.Contains(mediaTypes, typ) {
		return l.note("type")
	}
	if int64(len(data)) > l.max {
		return l.note("size")
	}
	sum := sha256.Sum256(data)
	sha := hex.EncodeToString(sum[:])
	if ref, ok := l.seen[sha]; ok {
		return ref
	}
	if len(l.seen) == maxFiles {
		return l.note("count")
	}
	if l.store == nil || l.down || l.store.Keep(l.ctx, sha, data) != nil {
		l.down = true
		return l.note("store")
	}
	ref := "odin-media://" + sha + "/" + typ
	if l.seen == nil {
		l.seen = map[string]string{}
	}
	l.seen[sha], l.refs = ref, append(l.refs, ref)
	return ref
}

// encoded stores a file that is written in base64.
func (l *lifter) encoded(typ, data string) string {
	if !slices.Contains(mediaTypes, typ) {
		return l.note("type")
	}
	// Checked before anything is decoded.
	if int64(len(data))/4*3 > l.max+3 {
		return l.note("size")
	}
	b, err := base64.StdEncoding.DecodeString(data)
	if err != nil {
		b, err = base64.RawStdEncoding.DecodeString(data)
	}
	if err != nil {
		return l.note("base64")
	}
	return l.file(typ, b)
}

// body is the content of one side: the text with its files lifted out, or the reference of a body that is one
// file. sound is the format of a sound that was asked for.
func (l *lifter) body(contentType string, b []byte, sound string) string {
	l.sound = sound
	if len(b) == 0 {
		return ""
	}
	kind, params, err := mime.ParseMediaType(contentType)
	if err != nil {
		kind = ""
	}
	switch {
	case kind == "multipart/form-data":
		return l.form(params["boundary"], b)
	case kind == "text/event-stream":
		return l.text(l.sounds(b, soundTypes[sound]))
	case kind == "", strings.HasPrefix(kind, "text/"), kind == "application/json", strings.HasSuffix(kind, "+json"):
		return l.text(b)
	}
	return l.file(kind, b)
}

// text lifts the files out of a JSON text, or out of the events of a stream. A file is a string that is a data
// address, wherever it stands, or bare base64 in one of the places a documented format puts a file (resolve). A
// string is never taken for a file by how it looks. The bytes are read once and no tree is built, so that no
// depth of nesting matters, and a text that was cut off is read as far as it goes.
func (l *lifter) text(b []byte) string {
	w := &walk{l: l, b: b}
	for i := 0; i < len(b); i++ {
		switch b[i] {
		case '{', '[':
			w.open(b[i] == '{')
		case '}', ']':
			w.close()
		case '"':
			i = w.str(i)
		}
	}
	for len(w.stack) > 0 {
		w.deeper = 0
		w.close()
	}
	w.finish()
	if len(w.put) == 0 {
		return string(b)
	}
	slices.SortFunc(w.put, func(x, y edit) int { return x.from - y.from })
	var out strings.Builder
	done := 0
	for _, e := range w.put {
		out.Write(b[done:e.from])
		quoted, _ := json.Marshal(e.value)
		out.Write(quoted)
		done = e.end
	}
	out.Write(b[done:])
	return out.String()
}

// maxDepth is how deep the places of files are followed. A data address is found at any depth.
const maxDepth = 64

// frame is an object or a list that is open. name is the member it is the value of; a list passes its own name
// to the objects in it.
type frame struct {
	name   string
	object bool
	key    string // of the member whose value comes next
	words  map[string]string
	files  []candidate
}

// candidate is a string that may hold a file, by the name of its member.
type candidate struct {
	key       string
	from, end int
	cut       bool // the text ended inside it
}

type edit struct {
	from, end int
	value     string
}

type walk struct {
	l      *lifter
	b      []byte
	stack  []*frame
	deeper int // open objects and lists past maxDepth
	put    []edit
	// later are the made pictures of the present document: their format may be named at its end.
	later  []picture
	format string // output_format of the document
}

type picture struct {
	candidate
	format string
}

func (w *walk) top() *frame {
	if w.deeper > 0 || len(w.stack) == 0 {
		return nil
	}
	return w.stack[len(w.stack)-1]
}

func (w *walk) open(object bool) {
	if w.deeper > 0 || len(w.stack) == maxDepth {
		w.deeper++
		return
	}
	f := &frame{object: object}
	if p := w.top(); p != nil {
		f.name = p.name
		if p.object {
			f.name, p.key = p.key, ""
		}
	}
	w.stack = append(w.stack, f)
}

func (w *walk) close() {
	if w.deeper > 0 {
		w.deeper--
		return
	}
	if len(w.stack) == 0 {
		return
	}
	f := w.stack[len(w.stack)-1]
	w.stack = w.stack[:len(w.stack)-1]
	if len(w.stack) == 0 {
		w.format = f.words["output_format"]
	}
	w.resolve(f)
	if len(w.stack) == 0 {
		w.finish()
	}
}

// str reads the string that begins at from and answers where it ends.
func (w *walk) str(from int) int {
	b := w.b
	end := from + 1
	for end < len(b) && b[end] != '"' {
		if b[end] == '\\' {
			end++
		}
		end++
	}
	f := w.top()
	if end >= len(b) {
		// A string that was cut off: nothing of a file in it is kept.
		switch {
		case bytes.HasPrefix(b[from+1:], []byte("data:")) && bytes.Contains(b[from+1:min(len(b), from+1+maxHeading)], []byte("base64,")):
			w.put = append(w.put, edit{from, len(b), w.l.note("size")})
		case f != nil && f.object && fileKeys[f.key]:
			f.files = append(f.files, candidate{f.key, from, len(b), true})
		}
		return len(b)
	}
	token := b[from : end+1]
	next := end + 1
	for next < len(b) && strings.IndexByte(" \t\r\n", b[next]) >= 0 {
		next++
	}
	if next < len(b) && b[next] == ':' { // a name, not a value
		if f != nil && f.object {
			f.key = ""
			if len(token) <= maxHeading {
				_ = json.Unmarshal(token, &f.key)
			}
		}
		return end
	}
	key := ""
	if f != nil && f.object {
		key, f.key = f.key, ""
	}
	// The prefix of a data address may be written with escapes.
	if bytes.HasPrefix(token[1:], []byte("data:")) || bytes.Contains(token[:min(len(token), 32)], []byte(`\`)) {
		var s string
		if json.Unmarshal(token, &s) == nil && strings.HasPrefix(s, "data:") {
			if head, data, ok := strings.Cut(s, ";base64,"); ok {
				w.put = append(w.put, edit{from, end + 1, w.l.encoded(strings.TrimPrefix(head, "data:"), data)})
				return end
			}
		}
	}
	switch {
	case wordKeys[key] && len(token) <= maxHeading*2:
		var s string
		if json.Unmarshal(token, &s) == nil {
			if f.words == nil {
				f.words = map[string]string{}
			}
			f.words[key] = s
		}
	case fileKeys[key] && len(token) > 2:
		f.files = append(f.files, candidate{key: key, from: from, end: end + 1})
	}
	return end
}

var (
	wordKeys = map[string]bool{"type": true, "media_type": true, "format": true, "filename": true, "output_format": true}
	fileKeys = map[string]bool{"data": true, "b64_json": true, "file_data": true, "result": true, "partial_image_b64": true}
)

// resolve says which strings of a closed object are files, by where the object stands:
//
//	source {type: base64, media_type, data}       Messages, pictures and documents, also in tool results
//	input_audio {data, format}                    chat and responses, sound sent in
//	file {file_data, filename}, type input_file   chat and responses, a file sent in
//	message.audio {data}, type output_audio       chat and responses, sound that was made
//	data[] {b64_json}, or a whole event           made pictures
//	type image_generation_call {result}           responses, a made picture
//	type response.image_generation_call... {partial_image_b64}
func (w *walk) resolve(f *frame) {
	parent := ""
	if len(w.stack) > 0 {
		parent = w.stack[len(w.stack)-1].name
	}
	kind := f.words["type"]
	for _, c := range f.files {
		var typ string
		switch {
		case c.key == "data" && f.name == "source" && (kind == "base64" || c.cut):
			typ = f.words["media_type"]
		case c.key == "data" && f.name == "input_audio":
			typ = soundTypes[f.words["format"]]
		case c.key == "data" && f.name == "audio" && parent == "message":
			typ = soundTypes[w.l.sound]
		case c.key == "data" && kind == "output_audio":
			typ = soundTypes[cmp.Or(f.words["format"], w.l.sound)]
		case c.key == "file_data" && (f.name == "file" || kind == "input_file" || c.cut):
			typ = fileTypes[strings.ToLower(filepath.Ext(f.words["filename"]))]
		case c.key == "b64_json" && (f.name == "data" || f.name == "" || c.cut),
			c.key == "result" && kind == "image_generation_call",
			c.key == "partial_image_b64" && (strings.HasPrefix(kind, "response.image_generation_call") || c.cut):
			w.later = append(w.later, picture{c, f.words["output_format"]})
			continue
		default:
			continue
		}
		w.lift(c, typ)
	}
}

// finish lifts the made pictures of a document, whose format may be named at its end, in the request, or
// nowhere: then it is PNG, as the provider's documentation says.
func (w *walk) finish() {
	for _, p := range w.later {
		w.lift(p.candidate, imageTypes[cmp.Or(p.format, w.format, w.l.picture, "png")])
	}
	w.later, w.format = nil, ""
}

// lift puts the reference, or the note, in the place of a string that holds a file.
func (w *walk) lift(c candidate, typ string) {
	value := ""
	var data string
	switch {
	case c.cut:
		value = w.l.note("size")
	case json.Unmarshal(w.b[c.from:c.end], &data) != nil:
		value = w.l.note("base64")
	default:
		value = w.l.encoded(typ, data)
	}
	w.put = append(w.put, edit{c.from, c.end, value})
}

// piece finds the sound in one event of a stream, and puts another value in its place.
func piece(event map[string]any) (string, func(string)) {
	in := func(m map[string]any, name string) (string, func(string)) {
		s, ok := m[name].(string)
		if !ok || s == "" {
			return "", nil
		}
		return s, func(v string) { m[name] = v }
	}
	switch event["type"] {
	case "response.audio.delta", "response.output_audio.delta":
		return in(event, "delta")
	case "speech.audio.delta":
		return in(event, "audio")
	}
	choices, _ := event["choices"].([]any)
	for _, c := range choices {
		choice, _ := c.(map[string]any)
		delta, _ := choice["delta"].(map[string]any)
		if audio, ok := delta["audio"].(map[string]any); ok {
			return in(audio, "data")
		}
	}
	return "", nil
}

// sounds takes the pieces of a streamed sound out of the events. Where the type allows they become one file and
// one reference, else a file each.
func (l *lifter) sounds(b []byte, typ string) []byte {
	type found struct {
		line  int
		event map[string]any
		data  []byte
		set   func(string)
	}
	lines := bytes.Split(b, []byte("\n"))
	var all []found
	var total int64
	bad := ""
	for i, line := range lines {
		rest, ok := bytes.CutPrefix(line, []byte("data:"))
		if !ok || !bytes.Contains(rest, []byte("audio")) {
			continue
		}
		var event map[string]any
		d := json.NewDecoder(bytes.NewReader(rest))
		d.UseNumber()
		if d.Decode(&event) != nil {
			continue
		}
		s, set := piece(event)
		if set == nil {
			continue
		}
		data, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			bad = "base64"
		}
		if total += int64(len(data)); total > l.max {
			bad = "size"
		}
		all = append(all, found{i, event, data, set})
	}
	if len(all) == 0 {
		return b
	}
	values := make([]string, len(all))
	switch {
	case bad != "":
		values[0] = l.note(bad)
	case slices.Contains(joinable, typ):
		var whole []byte
		for _, f := range all {
			whole = append(whole, f.data...)
		}
		values[0] = l.file(typ, whole)
	default:
		for i, f := range all {
			if i == maxFiles {
				values[i] = l.note("count")
				break
			}
			values[i] = l.file(typ, f.data)
		}
	}
	for i, f := range all {
		f.set(values[i])
		if out, err := json.Marshal(f.event); err == nil {
			lines[f.line] = append([]byte("data: "), out...)
		} else {
			lines[f.line] = []byte("data: {}")
		}
	}
	return bytes.Join(lines, []byte("\n"))
}

// form makes a JSON object of a multipart upload, with the reference of each file in its place. The bytes of
// the upload itself are never content.
func (l *lifter) form(boundary string, b []byte) string {
	fields := map[string][]string{}
	r := multipart.NewReader(bytes.NewReader(b), boundary)
	for n := 0; boundary != ""; n++ {
		part, err := r.NextRawPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil || n == maxParts {
			l.note("multipart")
			break
		}
		data, err := io.ReadAll(part)
		if err != nil {
			l.note("multipart")
			break
		}
		value := string(data)
		if part.FileName() != "" {
			kind, _, err := mime.ParseMediaType(part.Header.Get("Content-Type"))
			if err != nil {
				kind = ""
			}
			value = l.file(kind, data)
		}
		fields[part.FormName()] = append(fields[part.FormName()], value)
	}
	object := map[string]any{}
	for name, v := range fields {
		if len(v) == 1 {
			object[name] = v[0]
		} else {
			object[name] = v
		}
	}
	out, err := json.Marshal(object)
	if err != nil {
		return ""
	}
	return l.text(out)
}
