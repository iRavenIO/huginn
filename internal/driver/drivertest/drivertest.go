// Package drivertest runs the pairs of testdata/ through a driver: the caller's request, what must go
// to the provider, what the provider answers, and what the caller must get.
package drivertest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/iRavenIO/odin/pkg/errs"

	"github.com/iRavenIO/huginn/internal/driver"
)

// Secret is the key of the target every case uses.
const Secret = "test-key-123"

// Case is one file of testdata/. Events are the data of the provider's events, and WantEvents of the
// caller's; a string stands for itself, as "[DONE]" does.
type Case struct {
	Door       driver.Door       `json:"door"`
	Path       string            `json:"path"`
	Model      string            `json:"model"`
	Request    json.RawMessage   `json:"request"`
	URL        string            `json:"url"`
	Upstream   json.RawMessage   `json:"upstream"`
	Status     int               `json:"status"`
	Reply      json.RawMessage   `json:"reply"`
	Events     []json.RawMessage `json:"events"`
	Want       json.RawMessage   `json:"want"`
	WantEvents []json.RawMessage `json:"want_events"`
	Usage      driver.Usage      `json:"usage"`
}

// Run runs every testdata/*.json of the package under test.
func Run(t *testing.T, d driver.Driver) {
	t.Helper()
	files, err := filepath.Glob("testdata/*.json")
	if err != nil || len(files) == 0 {
		t.Fatal("no cases")
	}
	for _, f := range files {
		t.Run(strings.TrimSuffix(filepath.Base(f), ".json"), func(t *testing.T) {
			var c Case
			raw, err := os.ReadFile(f)
			if err == nil {
				err = json.Unmarshal(raw, &c)
			}
			if err != nil {
				t.Fatal(err)
			}
			c.run(t, d)
		})
	}
}

// Build makes the outgoing request of a body.
func Build(t *testing.T, d driver.Driver, req driver.Request, model string) (*http.Request, error) {
	t.Helper()
	return d.Build(context.Background(), req, driver.Target{BaseURL: "https://provider.test/base", Secret: Secret, UpstreamModel: model})
}

// Request is a call of a door with this body.
func Request(door driver.Door, body string) driver.Request {
	d, err := driver.Parse([]byte(body))
	stream := false
	if err == nil {
		top, _ := d.Members(d.Root(), nil)
		s, ok := driver.Find(top, "stream")
		stream = ok && d.Raw(s) == "true"
	}
	return driver.Request{Door: door, Body: []byte(body), Header: http.Header{}, Stream: stream}
}

// Response is a provider's answer to out.
func Response(out *http.Request, status int, contentType, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {contentType}},
		Body: io.NopCloser(strings.NewReader(body)), Request: out}
}

// Stream writes events as a provider would: each named after its "type" or "event".
func Stream(events []json.RawMessage) string {
	var b bytes.Buffer
	for _, e := range events {
		var s string
		if json.Unmarshal(e, &s) == nil {
			b.Write(driver.FormatEvent("", []byte(s)))
			continue
		}
		var named struct {
			Type string `json:"type"`
		}
		_ = json.Unmarshal(e, &named)
		var flat bytes.Buffer
		_ = json.Compact(&flat, e)
		b.Write(driver.FormatEvent(named.Type, flat.Bytes()))
	}
	return b.String()
}

// Drain reads an answer to its end.
func Drain(a driver.Answer) (out []byte, text string, err error) {
	for {
		chunk, piece, done, err := a.Next()
		out, text = append(out, chunk...), text+piece
		if err != nil || done {
			return out, text, err
		}
	}
}

// JSON fails the test unless the two are the same value.
func JSON(t *testing.T, what string, got, want []byte) {
	t.Helper()
	var g, w any
	if err := json.Unmarshal(want, &w); err != nil {
		t.Fatalf("%s: the wanted value: %v", what, err)
	}
	if err := json.Unmarshal(got, &g); err != nil || !reflect.DeepEqual(g, w) {
		t.Errorf("%s:\n got %s\nwant %s", what, got, want)
	}
}

// Refused fails the test unless err is invalid_request naming this feature.
func Refused(t *testing.T, err error, feature string) {
	t.Helper()
	var e *errs.Error
	if !errors.As(err, &e) || e.Code != "invalid_request" || e.Details["feature"] != feature {
		t.Errorf("want a refusal of %q, got %v %v", feature, err, details(e))
	}
}

func details(e *errs.Error) any {
	if e == nil {
		return nil
	}
	return e.Details
}

func (c Case) run(t *testing.T, d driver.Driver) {
	req := Request(c.Door, string(c.Request))
	req.Path = c.Path
	out, err := Build(t, d, req, c.Model)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if c.URL != "" && out.URL.String() != "https://provider.test/base"+c.URL {
		t.Errorf("url %s", out.URL)
	}
	sent, _ := io.ReadAll(out.Body)
	JSON(t, "upstream", sent, c.Upstream)

	status, contentType, body := c.Status, "application/json", string(c.Reply)
	if status == 0 {
		status = 200
	}
	if c.Events != nil {
		contentType, body = "text/event-stream", Stream(c.Events)
	}
	a, err := d.Read(req, Response(out, status, contentType, body))
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	defer func() { _ = a.Close() }()
	got, _, err := Drain(a)
	if err != nil {
		t.Fatalf("answer: %v", err)
	}
	if c.Events == nil {
		JSON(t, "answer", got, c.Want)
	} else {
		c.events(t, got)
	}
	if u := a.Usage(); u != c.Usage {
		t.Errorf("usage %+v, want %+v", u, c.Usage)
	}
}

func (c Case) events(t *testing.T, got []byte) {
	t.Helper()
	r := driver.NewEvents(bytes.NewReader(got), driver.MaxEvent)
	var data []string
	for {
		ev, err := r.Next()
		if err != nil {
			break
		}
		data = append(data, string(ev.Data))
	}
	if len(data) != len(c.WantEvents) {
		t.Fatalf("%d events, want %d:\n%s", len(data), len(c.WantEvents), got)
	}
	for i, w := range c.WantEvents {
		var s string
		if json.Unmarshal(w, &s) == nil {
			if data[i] != s {
				t.Errorf("event %d: %s, want %s", i, data[i], s)
			}
			continue
		}
		JSON(t, "event", []byte(data[i]), w)
	}
}
