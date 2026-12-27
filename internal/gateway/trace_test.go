package gateway

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/testkit"
)

func TestLevel_Table(t *testing.T) {
	all := []string{"off", "facts", "content"}
	rank := map[string]int{"off": 0, "facts": 1, "content": 2}
	low := func(a, b string) string {
		if rank[a] < rank[b] {
			return a
		}
		return b
	}
	// Every base, every entry for the name and every header, "none" being no entry.
	values := []string{"", "off", "facts", "content", "Content", "all"}
	for _, base := range values {
		for _, entry := range append([]string{"none"}, values...) {
			for _, header := range values {
				per := map[string]string{"other": "content"}
				if entry != "none" {
					per["n"] = entry
				}
				_, known := rank[base]
				want := "facts"
				if known {
					want = base
				}
				if entry != "none" {
					v := entry
					if _, ok := rank[v]; !ok {
						v = "facts"
					}
					if !known {
						v = low(v, "facts")
					}
					want = v
				}
				if header != "" {
					h := header
					if _, ok := rank[h]; !ok {
						h = "facts"
					}
					want = low(want, h)
				}
				got := level(base, per, "n", header)
				require.Equal(t, want, got, "base %q entry %q header %q", base, entry, header)
				require.Contains(t, all, got)
			}
		}
	}
	require.Equal(t, "content", level("facts", map[string]string{"n": "content"}, "n", ""))
	require.Equal(t, "facts", level("content", nil, "n", "facts"), "a header lowers")
	require.Equal(t, "facts", level("facts", nil, "n", "content"), "a header never raises")
	require.Equal(t, "off", level("off", nil, "n", "content"))
	require.Equal(t, "facts", level("", map[string]string{"n": "content"}, "n", ""))
}

type brokenEntry struct{}

func (brokenEntry) Get(context.Context, string) (string, bool, error) {
	return "", false, errors.New("away")
}

func entry(t *testing.T, raw string) SettingsEntry {
	c := testkit.Cache(testkit.Clock(time.Now()))
	require.NoError(t, c.Set(t.Context(), cache.Key("odin", "settings", "saga"), raw, 0))
	return c
}

func TestSettings_UnreadableMeansFacts(t *testing.T) {
	good := `{"v":1,"values":{"saga.capture":{"value":"content"},"saga.content.max_kb":{"value":32}}}`
	k := readKept(t.Context(), entry(t, good))
	require.Equal(t, "content", level(k.base, k.names, "n", ""))
	require.Equal(t, 32, k.maxKB)
	bad := map[string]SettingsEntry{"none": nil, "away": brokenEntry{}, "missing": testkit.Cache(testkit.Clock(time.Now()))}
	for name, raw := range map[string]string{
		"damaged": `{`,
		"form":    strings.Replace(good, `"v":1`, `"v":2`, 1),
		"type":    `{"v":1,"values":{"saga.capture":{"value":7}}}`,
		"unset":   `{"v":1,"values":{"saga.capture":{"value":""}}}`,
		"word":    `{"v":1,"values":{"saga.capture":{"value":"everything"}}}`,
		"limit":   strings.Replace(good, `32`, `"x"`, 1),
		"names":   `{"v":1,"values":{"saga.capture":{"value":"content"},"saga.capture.names":{"value":["n"]}}}`,
		"twice":   `{"v":1,"values":{"saga.capture":{"value":"content"},"saga.capture.names":{"value":["n=off","n=content"]}}}`,
	} {
		bad[name] = entry(t, raw)
	}
	for name, e := range bad {
		k := readKept(t.Context(), e)
		assert.Equal(t, "facts", level(k.base, k.names, "n", ""), name)
	}
}

// Without Saga nothing is kept of a call, whatever Saga's settings still say, and until the cache said that there is one.
func TestSagaOff_NothingIsKept(t *testing.T) {
	on, away := true, errors.New("away")
	g := &Gateway{Config: Config{SagaEntry: entry(t, `{"v":1,"values":{"saga.capture":{"value":"content"}}}`),
		SagaOn: func(context.Context) (bool, error) { return on && away == nil, away }}}
	is := func(want, why string) {
		t.Helper()
		assert.Equal(t, want, g.kept().level("n", ""), why)
	}
	is("off", "not known yet")
	g.refresh(t.Context())
	is("off", "still not known")
	away = nil
	g.refresh(t.Context())
	is("content", "Saga is on")
	away = errors.New("away")
	g.refresh(t.Context())
	is("content", "the last answer stays")
	on, away = false, nil
	g.refresh(t.Context())
	is("off", "switched off")
	away = errors.New("away")
	g.refresh(t.Context())
	is("off", "the last answer stays")
}

type files struct {
	mu    sync.Mutex
	kept  map[string][]byte
	puts  int
	err   error
	panic bool
}

func (f *files) Keep(_ context.Context, sha string, data []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.panic {
		panic("made-up content")
	}
	if f.err != nil {
		return f.err
	}
	if f.kept == nil {
		f.kept = map[string][]byte{}
	}
	if _, ok := f.kept[sha]; !ok {
		f.kept[sha], f.puts = slices.Clone(data), f.puts+1
	}
	return nil
}

func lift(f *files) *lifter { return &lifter{ctx: context.Background(), store: f, max: 1 << 20} }

func b64(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

const pngRef = "odin-media://" // followed by the hash and the type

func TestLift_DataAddressInJSON(t *testing.T) {
	f := &files{}
	l := lift(f)
	in := `{"a":[{"u":"data:image/png;base64,` + b64("picture") + `"}],"b":"data: is a word","data:image/png;base64,AAAA":1,` +
		`"c":"data:image\/gif;base64,` + b64("gif") + `"}`
	out := l.body("application/json; charset=utf-8", []byte(in), "")
	require.True(t, json.Valid([]byte(out)), out)
	assert.NotContains(t, out, b64("picture"))
	assert.NotContains(t, out, b64("gif"))
	assert.Contains(t, out, `"b":"data: is a word"`)
	assert.Contains(t, out, `"data:image/png;base64,AAAA":1`, "a name stays")
	require.Len(t, l.refs, 2)
	assert.True(t, strings.HasPrefix(l.refs[0], pngRef) && strings.HasSuffix(l.refs[0], "/image/png"), l.refs[0])
	assert.Len(t, f.kept, 2)

	// Nesting of any depth is read without a tree.
	deep := strings.Repeat("[", 200000) + `"data:image/png;base64,` + b64("deep") + `"` + strings.Repeat("]", 200000)
	assert.NotContains(t, lift(f).text([]byte(deep)), b64("deep"))
	// A string that was cut off keeps nothing of its file.
	l = lift(f)
	cut := l.text([]byte(`{"u":"data:image/png;base64,` + b64("half a picture")))
	assert.NotContains(t, cut, b64("half a picture")[:8])
	assert.Equal(t, []string{"media:size"}, l.notes)
	// The events of a stream are read the same way.
	sse := "data: {\"u\":\"data:image/png;base64," + b64("event") + "\"}\n\ndata: [DONE]\n\n"
	assert.NotContains(t, lift(f).body("text/event-stream", []byte(sse), ""), b64("event"))
}

func TestLift_BinaryAnswer(t *testing.T) {
	f := &files{}
	l := lift(f)
	out := l.body("audio/mpeg", []byte("\x00\x01speech"), "")
	require.Len(t, l.refs, 1)
	assert.Equal(t, l.refs[0], out)
	assert.True(t, strings.HasSuffix(out, "/audio/mpeg"))
	l = lift(f)
	assert.Equal(t, notKept, l.body("application/octet-stream", []byte("x"), ""))
	assert.Equal(t, []string{"media:type"}, l.notes)
}

func TestLift_JobResult(t *testing.T) {
	// The lifting of a job's result file. No job calls it yet: a job has no trace of its content.
	f := &files{}
	l := lift(f)
	ref := l.file("video/mp4", []byte("a film"))
	assert.Equal(t, []string{ref}, l.refs)
	assert.True(t, strings.HasSuffix(ref, "/video/mp4"))
}

func TestLift_Multipart(t *testing.T) {
	var b bytes.Buffer
	w := multipart.NewWriter(&b)
	require.NoError(t, w.WriteField("model", "house"))
	require.NoError(t, w.WriteField("note", "data:image/png;base64,"+b64("field picture")))
	part, err := w.CreatePart(textproto.MIMEHeader{"Content-Disposition": {`form-data; name="file"; filename="a.wav"`},
		"Content-Type": {"audio/wav"}})
	require.NoError(t, err)
	_, _ = part.Write([]byte("RIFF made up"))
	part, err = w.CreateFormFile("other", "b.bin") // application/octet-stream
	require.NoError(t, err)
	_, _ = part.Write([]byte("unknown bytes"))
	require.NoError(t, w.Close())

	f := &files{}
	l := lift(f)
	out := l.body(w.FormDataContentType(), b.Bytes(), "")
	var got map[string]string
	require.NoError(t, json.Unmarshal([]byte(out), &got), out)
	assert.Equal(t, "house", got["model"])
	assert.True(t, strings.HasSuffix(got["file"], "/audio/wav"), out)
	assert.Equal(t, notKept, got["other"])
	assert.NotContains(t, out, "RIFF")
	assert.NotContains(t, out, "unknown bytes")
	assert.NotContains(t, out, b64("field picture"))
	// A body that cannot be read is never content.
	assert.NotContains(t, lift(f).body("multipart/form-data; boundary=x", []byte("--x\r\nsecret bytes"), ""), "secret")
	assert.NotContains(t, lift(f).body("multipart/form-data", []byte("secret bytes"), ""), "secret")
}

func TestLift_StreamedSound(t *testing.T) {
	stream := func(pieces ...string) []byte {
		var s strings.Builder
		for _, p := range pieces {
			s.WriteString(`data: {"choices":[{"delta":{"audio":{"data":"` + b64(p) + `"}}}]}` + "\n\n")
		}
		s.WriteString("data: [DONE]\n\n")
		return []byte(s.String())
	}
	f := &files{}
	l := lift(f)
	out := l.body("text/event-stream", stream("one ", "two"), "mp3")
	require.Len(t, l.refs, 1)
	assert.Equal(t, 1, strings.Count(out, l.refs[0]))
	assert.NotContains(t, out, b64("one "))
	assert.Contains(t, out, "data: [DONE]")
	for _, data := range f.kept {
		assert.Equal(t, "one two", string(data))
	}
	// A type that cannot be joined stays in pieces, at most sixteen.
	l = lift(&files{})
	var many []string
	for i := range 18 {
		many = append(many, "piece "+string(rune('a'+i)))
	}
	out = l.body("text/event-stream", stream(many...), "wav")
	assert.Len(t, l.refs, 16)
	assert.Equal(t, []string{"media:count"}, l.notes)
	assert.NotContains(t, out, b64("piece r"))
	// A type outside the list.
	l = lift(&files{})
	out = l.body("text/event-stream", stream("x y z"), "pcm16")
	assert.NotContains(t, out, b64("x y z"))
	assert.Equal(t, []string{"media:type"}, l.notes)
	// The door of responses.
	l = lift(&files{})
	l.body("text/event-stream", []byte(`data: {"type":"response.output_audio.delta","delta":"`+b64("said")+"\"}\n\n"), "opus")
	assert.Len(t, l.refs, 1)
}

func TestLift_TooLarge_OrRefusedType_NoteInCut(t *testing.T) {
	address := func(typ, data string) []byte { return []byte(`{"u":"data:` + typ + `;base64,` + data + `"}`) }
	for name, c := range map[string]struct {
		in    []byte
		note  string
		store *files
		max   int64
	}{
		"size":    {address("image/png", b64(strings.Repeat("x", 100))), "media:size", &files{}, 10},
		"encoded": {address("image/png", strings.Repeat("!", 400)), "media:size", &files{}, 10},
		"type":    {address("text/html", b64("<script>")), "media:type", &files{}, 1 << 20},
		"base64":  {address("image/png", "@@@@"), "media:base64", &files{}, 1 << 20},
		"store":   {address("image/png", b64("x")), "media:store", &files{err: errors.New("away")}, 1 << 20},
	} {
		l := lift(c.store)
		l.max = c.max
		assert.Equal(t, `{"u":"`+notKept+`"}`, l.text(c.in), name)
		assert.Equal(t, []string{c.note}, l.notes, name)
		assert.Empty(t, l.refs, name)
		assert.Empty(t, c.store.kept, name)
	}
	// The seventeenth file.
	var s []string
	for i := range 17 {
		s = append(s, `"data:image/png;base64,`+b64(strings.Repeat("p", i+1))+`"`)
	}
	f := &files{}
	l := lift(f)
	out := l.text([]byte("[" + strings.Join(s, ",") + "]"))
	assert.Len(t, f.kept, 16)
	assert.Len(t, l.refs, 16)
	assert.Equal(t, []string{"media:count"}, l.notes)
	assert.Contains(t, out, notKept)
}

func TestTrace_LeavesAnAbortedAnswerAborted(t *testing.T) {
	c := &call{g: New(Config{})}
	assert.PanicsWithValue(t, http.ErrAbortHandler, func() {
		defer c.trace()
		panic(http.ErrAbortHandler)
	})
}

func TestTrace_AnswerPastTheRoomIsNotHeld(t *testing.T) {
	g := New(Config{})
	g.maxHeld = 10
	c := &call{g: g, tr: tracing{level: levelContent}}
	c.sent([]byte("eight by"))
	c.sent([]byte("three more"))
	assert.True(t, c.tr.lost)
	assert.Empty(t, c.tr.out)
	assert.Zero(t, g.held)
}

func TestClip_WholeCharacters(t *testing.T) {
	s := strings.Repeat("é", 10)
	got := clip(s, 5)
	assert.True(t, utf8.ValidString(got))
	assert.Equal(t, "éé", got)
}

func TestRecord_CutAndFit(t *testing.T) {
	g := New(Config{})
	// A side longer than the limit and its margin is cut there and named.
	b, err := g.fit(&traceRecord{}, strings.Repeat("a", 30_000), "short", 16<<10+cutMargin, false)
	require.NoError(t, err)
	var rec traceRecord
	require.NoError(t, json.Unmarshal(b, &rec))
	assert.Len(t, rec.Input, 20<<10)
	assert.Equal(t, []string{"input"}, rec.Cut)
	// Text that grows sixfold when it is encoded still makes a record the queue takes.
	escaped := strings.Repeat("\x01", 2<<20)
	b, err = g.fit(&traceRecord{Cut: []string{"media:size"}}, escaped, escaped, 4096<<10+cutMargin, false)
	require.NoError(t, err)
	assert.LessOrEqual(t, len(b), maxRecord)
	require.NoError(t, json.Unmarshal(b, &rec))
	assert.Equal(t, []string{"media:size", "input", "output"}, rec.Cut)
	assert.NotEmpty(t, rec.Input)
	assert.NotEmpty(t, rec.Output)
}
