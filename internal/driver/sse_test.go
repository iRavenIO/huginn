package driver

import (
	"bytes"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"
)

func all(r io.Reader, max int) (events []Event, err error) {
	s := NewEvents(r, max)
	for {
		ev, err := s.Next()
		if err != nil {
			return events, err
		}
		events = append(events, ev)
	}
}

const mixed = "\xef\xbb\xbf: ping\r\n\r\nevent: a\r\ndata: 1\r\ndata:2\r\n\r\ndata: x\r\rdata: y\n\n"

func TestEvents_CutAtAnyByte(t *testing.T) {
	for _, r := range []io.Reader{strings.NewReader(mixed), iotest.OneByteReader(strings.NewReader(mixed)), iotest.HalfReader(strings.NewReader(mixed))} {
		events, err := all(r, 100)
		require.Equal(t, io.EOF, err)
		require.Len(t, events, 4)
		require.Nil(t, events[0].Data)
		require.Equal(t, "a", events[1].Name)
		require.Equal(t, "1\n2", string(events[1].Data))
		require.Equal(t, "x", string(events[2].Data))
		require.Equal(t, "y", string(events[3].Data))
		var raw []byte
		for _, e := range events {
			raw = append(raw, e.Raw...)
		}
		require.Equal(t, mixed, string(raw))
	}
}

func TestEvents_Limit(t *testing.T) {
	long := "data: " + strings.Repeat("a", 100_000) + "\n\n"
	events, err := all(strings.NewReader(long), MaxEvent)
	require.Equal(t, io.EOF, err)
	require.Len(t, events, 1)
	_, err = all(strings.NewReader(long), 1000)
	require.Equal(t, ErrTooLarge, err)
	// Many short lines make one long event too.
	_, err = all(strings.NewReader(strings.Repeat("data: a\n", 1000)), 1000)
	require.Equal(t, ErrTooLarge, err)
}

func TestEvents_EndsInsideAnEvent(t *testing.T) {
	for _, in := range []string{"data: 1\n\ndata: 2\n", "data: 1\n\ndata: 2"} {
		events, err := all(strings.NewReader(in), 100)
		require.Equal(t, io.ErrUnexpectedEOF, err)
		require.Len(t, events, 1)
	}
}

func TestModelNameReplaced_OtherBytesKept(t *testing.T) {
	in := `{ "id":"x", "model" : "up" , "a":"<&>", "n":{"model":"inner"}, "f":1.50}`
	want := `{ "id":"x", "model" : "asked" , "a":"<&>", "n":{"model":"inner"}, "f":1.50}`
	require.Equal(t, want, string(ReplaceModel([]byte(in), "asked")))
	require.Equal(t, "event: e\ndata: "+want+"\n\n", string(ReplaceModel([]byte("event: e\r\ndata: "+in+"\r\n\r\n"), "asked")))
	for _, same := range []string{"data: [DONE]\r\n\r\n", ": ping\n\n", `{"a":1}`, "not json"} {
		require.Equal(t, same, string(ReplaceModel([]byte(same), "asked")))
	}
}

func TestParse_MemberNamedTwice_Refused(t *testing.T) {
	many := `{` + strings.Repeat(`"k":0,`, 1) + `"a":0,"b":0,"c":0,"d":0,"e":0,"f":0,"g":0,"h":0,"i":0,"j":0,"l":0,"m":0,"n":0,"o":0,"p":0,"q":0,"r":0,"a":1}`
	for _, in := range []string{`{"a":1,"a":2}`, `{"model":"a","mod\u0065l":"b"}`, many} {
		d, err := Parse([]byte(in))
		require.NoError(t, err)
		_, err = d.Members(d.Root(), nil)
		require.Error(t, err, in)
	}
	for _, in := range []string{`[1]`, `{`, `1`, ``} {
		_, err := Parse([]byte(in))
		require.Error(t, err, in)
	}
}

// walkAll reads every level of what Parse accepts.
func walkAll(in []byte) {
	d, err := Parse(in)
	if err != nil {
		return
	}
	var visit func(Span)
	visit = func(s Span) {
		members, _ := d.Members(s, nil)
		for _, m := range members {
			visit(m.Value)
		}
		d.Items(s, func(_ int, item Span) { visit(item) })
	}
	visit(d.Root())
}

func FuzzEvents(f *testing.F) {
	f.Add([]byte(mixed))
	f.Add([]byte(` { "a" : [1,{"b":"\\"}"},true ,null] , "c":-1.5e3 } `))
	f.Add([]byte("data: {\"model\":\"m\"}\n\ndata: [DONE]\n\n"))
	f.Add([]byte("data\r\n\r\r\n:\n"))
	f.Fuzz(func(t *testing.T, in []byte) {
		walkAll(in)
		whole, errWhole := all(bytes.NewReader(in), 64)
		bytewise, errByte := all(iotest.OneByteReader(bytes.NewReader(in)), 64)
		// A CRLF cut between its bytes puts the LF with the next event, which may then pass the limit by one.
		if errWhole == ErrTooLarge || errByte == ErrTooLarge {
			return
		}
		require.Equal(t, errWhole, errByte)
		require.Len(t, bytewise, len(whole))
		var raw []byte
		for i, e := range whole {
			require.Equal(t, e.Name, bytewise[i].Name)
			require.Equal(t, e.Data, bytewise[i].Data)
			require.LessOrEqual(t, len(e.Raw), 65)
			raw = append(raw, bytewise[i].Raw...)
			_ = ReplaceModel(e.Raw, "n")
			if d, err := Parse(e.Data); err == nil {
				_, _ = d.Members(d.Root(), nil)
			}
		}
		require.True(t, bytes.HasPrefix(in, raw))
	})
}
