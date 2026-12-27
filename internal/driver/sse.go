package driver

import (
	"bufio"
	"bytes"
	"io"
)

// MaxEvent is the most bytes one event of a stream may have, its longest line included.
const MaxEvent = 16 << 20

// Event is one event of an event stream. Raw holds its bytes as they came, so that they can be passed on.
type Event struct {
	Name string
	Data []byte // the data lines, joined with "\n"; nil when there is none
	Raw  []byte
}

// Events reads an event stream, however its bytes are cut. Lines end with LF, CRLF or CR.
type Events struct {
	r     *bufio.Reader
	max   int
	skip  bool // the last line ended with CR and the LF of a CRLF may follow
	first bool
}

// NewEvents reads events of at most max bytes each from r.
func NewEvents(r io.Reader, max int) *Events {
	return &Events{r: bufio.NewReader(r), max: max, first: true}
}

// Next returns the next event. It returns io.EOF after the last whole event, io.ErrUnexpectedEOF when
// the stream stops inside one (which is then dropped), ErrTooLarge, or the reader's own error.
func (e *Events) Next() (Event, error) {
	var ev Event
	lines := 0
	for {
		line, err := e.line(&ev.Raw)
		if err != nil {
			if err == io.EOF && (lines > 0 || len(line) > 0) {
				err = io.ErrUnexpectedEOF
			}
			return Event{}, err
		}
		if e.first {
			line = bytes.TrimPrefix(line, []byte("\xef\xbb\xbf"))
			e.first = false
		}
		if len(line) == 0 {
			if lines == 0 {
				continue
			}
			return ev, nil
		}
		lines++
		field, value := splitField(line)
		switch field {
		case "event":
			ev.Name = string(value)
		case "data":
			if ev.Data != nil {
				ev.Data = append(ev.Data, '\n')
			} else {
				ev.Data = []byte{}
			}
			ev.Data = append(ev.Data, value...)
		}
	}
}

// line reads one line without its end, and adds what it read to raw.
func (e *Events) line(raw *[]byte) ([]byte, error) {
	start := len(*raw)
	for {
		if _, err := e.r.Peek(1); err != nil {
			return (*raw)[start:], err
		}
		buf, _ := e.r.Peek(e.r.Buffered())
		if e.skip {
			e.skip = false
			if buf[0] == '\n' {
				*raw = append(*raw, '\n')
				start++
				_, _ = e.r.Discard(1)
				continue
			}
		}
		i := bytes.IndexAny(buf, "\r\n")
		n := i + 1
		if i < 0 {
			n = len(buf)
		}
		if len(*raw)+n > e.max {
			return nil, ErrTooLarge
		}
		*raw = append(*raw, buf[:n]...)
		_, _ = e.r.Discard(n)
		if i < 0 {
			continue
		}
		end := len(*raw) - 1
		if (*raw)[end] == '\r' {
			// Looking further must not wait for bytes that have not arrived.
			if e.r.Buffered() == 0 {
				e.skip = true
			} else if next, _ := e.r.Peek(1); next[0] == '\n' {
				*raw = append(*raw, '\n')
				_, _ = e.r.Discard(1)
			}
		}
		return (*raw)[start:end], nil
	}
}

func splitField(line []byte) (string, []byte) {
	field, value, _ := bytes.Cut(line, []byte(":"))
	return string(field), bytes.TrimPrefix(value, []byte(" "))
}

// FormatEvent writes one event. name may be empty.
func FormatEvent(name string, data []byte) []byte {
	var b bytes.Buffer
	if name != "" {
		b.WriteString("event: " + name + "\n")
	}
	writeData(&b, data)
	b.WriteByte('\n')
	return b.Bytes()
}

func writeData(b *bytes.Buffer, data []byte) {
	for _, line := range bytes.Split(data, []byte("\n")) {
		b.WriteString("data: ")
		b.Write(line)
		b.WriteByte('\n')
	}
}

func eventData(raw []byte) ([]byte, bool) {
	ev, err := NewEvents(bytes.NewReader(raw), len(raw)).Next()
	return ev.Data, err == nil && ev.Data != nil
}

// replaceData writes an event again with other data; its other lines stay.
func replaceData(raw, data []byte) []byte {
	var b bytes.Buffer
	done := false
	r := NewEvents(bytes.NewReader(raw), len(raw))
	var seen []byte
	for {
		line, err := r.line(&seen)
		if err != nil || (len(line) == 0 && b.Len() > 0) {
			break
		}
		if len(line) == 0 {
			continue
		}
		if field, _ := splitField(bytes.TrimPrefix(line, []byte("\xef\xbb\xbf"))); field != "data" {
			b.Write(line)
			b.WriteByte('\n')
		} else if !done {
			writeData(&b, data)
			done = true
		}
	}
	b.WriteByte('\n')
	return b.Bytes()
}

// EventData is the data of one whole event, and false for one without any.
func EventData(raw []byte) ([]byte, bool) { return eventData(raw) }

// ReplaceData writes an event again with other data; its other lines stay.
func ReplaceData(raw, data []byte) []byte { return replaceData(raw, data) }
