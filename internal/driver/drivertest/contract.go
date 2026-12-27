package drivertest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"testing"

	"github.com/iRavenIO/huginn/internal/driver"
)

// Classify checks every row of the table that driver.Classify holds.
func Classify(t *testing.T, d driver.Driver) {
	t.Helper()
	for status, want := range map[int]driver.Outcome{200: driver.OK, 500: driver.RetrySameRoute, 529: driver.RetrySameRoute,
		429: driver.RetrySameRoute, 408: driver.RetrySameRoute, 401: driver.NextCandidate, 402: driver.NextCandidate,
		403: driver.NextCandidate, 302: driver.NextCandidate, 400: driver.ReturnToCaller, 404: driver.ReturnToCaller, 422: driver.ReturnToCaller} {
		if got := d.Classify(Response(nil, status, "application/json", `{}`), nil); got != want {
			t.Errorf("classify %d: %d", status, got)
		}
	}
	if d.Classify(nil, errors.New("no connection")) != driver.RetrySameRoute || d.Classify(nil, context.Canceled) != driver.ReturnToCaller {
		t.Error("classify without an answer")
	}
}

// ErrorShapes checks the shape of an error on every door of the driver.
func ErrorShapes(t *testing.T, d driver.Driver) {
	t.Helper()
	for _, door := range d.Doors() {
		var v struct {
			Type  string `json:"type"`
			Error struct {
				Type, Code, Message string
			} `json:"error"`
		}
		body := d.ErrorBody(door, http.StatusTooManyRequests, "rate_limited", "Slow down.")
		if json.Unmarshal(body, &v) != nil || v.Error.Code != "rate_limited" || v.Error.Message != "Slow down." ||
			v.Error.Type != "rate_limit_error" || door != driver.DoorNative && (v.Type == "error") != (door == driver.DoorAnthropicMessages) {
			t.Errorf("error of %s: %s", door, body)
		}
	}
}

// TextParts checks that the texts are found and that each can be replaced, keeping the rest.
func TextParts(t *testing.T, d driver.Driver, door driver.Door, body string, want ...string) {
	t.Helper()
	parts, err := d.TextParts(door, []byte(body))
	if err != nil {
		t.Fatalf("text parts of %s: %v", door, err)
	}
	var got []string
	for _, p := range parts {
		got = append(got, p.Text)
	}
	if !slices.Equal(got, want) {
		t.Errorf("text parts of %s: %q", door, got)
	}
	same, err := d.ReplaceText(door, []byte(body), parts)
	if err != nil || string(same) != body {
		t.Errorf("round trip of %s: %s %v", door, same, err)
	}
	for i := range parts {
		parts[i].Text = "X"
	}
	changed, err := d.ReplaceText(door, []byte(body), parts)
	if again, _ := d.TextParts(door, changed); err != nil || len(again) != len(want) || again[0].Text != "X" {
		t.Errorf("replace in %s: %s %v", door, changed, err)
	}
}

// Fuzz gives the reader of a stream anything, on each door.
func Fuzz(f *testing.F, d driver.Driver, model string, doors ...driver.Door) {
	f.Fuzz(func(t *testing.T, stream string) {
		for _, door := range doors {
			req := Request(door, `{"model":"n","max_tokens":5,"stream":true,"messages":[{"role":"user","content":"a"}]}`)
			out, err := Build(t, d, req, model)
			if err != nil {
				t.Fatal(err)
			}
			a, err := d.Read(req, Response(out, 200, "text/event-stream", stream))
			if err != nil {
				t.Fatal(err)
			}
			for n := 0; ; n++ {
				_, _, done, err := a.Next()
				if done || err != nil {
					break
				}
				if n > 2*len(stream)+10 {
					t.Fatal("no end")
				}
			}
			if u := a.Usage(); u.InputToken < 0 || u.OutputToken < 0 || u.CachedInputToken < 0 || u.ReasoningToken < 0 || u.CacheWriteToken < 0 {
				t.Fatalf("usage %+v", u)
			}
		}
	})
}
