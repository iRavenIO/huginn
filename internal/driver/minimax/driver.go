// Package minimax is the driver of the provider minimax, whose protocol is that of a chat with its own
// ways of reporting a fault and of ending a stream.
package minimax

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/driver/openai"
)

// Driver serves openai_chat and native. anthropic_messages is added by xlate. What a chat of this
// provider shares with openai, this takes from that driver.
type Driver struct{ *openai.Driver }

// New makes the driver.
func New() *Driver { return &Driver{openai.New()} }

var _ driver.Driver = (*Driver)(nil)

// Name is "minimax".
func (*Driver) Name() string { return "minimax" }

// Doors are the provider's own.
func (*Driver) Doors() []driver.Door { return []driver.Door{driver.DoorOpenAIChat, driver.DoorNative} }

// Describe tells the panel what a provider of this driver takes.
func (d *Driver) Describe() driver.Description {
	return driver.Description{Name: d.Name(), Doors: d.Doors(), BaseURL: driver.BaseURL{Free: true},
		Options: []driver.Option{}, Models: known()}
}

// Build makes the outgoing request. Other paths than the chat's cost in ways that are not counted here.
func (d *Driver) Build(ctx context.Context, req driver.Request, t driver.Target) (*http.Request, error) {
	switch {
	case req.Door == driver.DoorNative && req.Path != strings.TrimPrefix(pathChat, "/"):
		return nil, driver.Invalid("path")
	case req.Door != driver.DoorNative && req.Door != driver.DoorOpenAIChat:
		return nil, driver.Invalid("door")
	}
	// The provider has no options; those of openai are not sent.
	t.Options = nil
	return d.Driver.Build(ctx, req, t)
}

// Read wraps the provider's answer.
func (d *Driver) Read(req driver.Request, resp *http.Response) (driver.Answer, error) {
	secret := ""
	if resp.Request != nil {
		secret = strings.TrimPrefix(resp.Request.Header.Get("Authorization"), "Bearer ")
	}
	return driver.NewAnswer(req, resp, driver.Reading{Codec: &chat{drop: !asksUsage(req.Body)}, Secret: secret,
		Estimate: func() int64 {
			est, _ := d.Estimate(req) // a request that was sent has been read before
			return est.InputTokens
		},
		ErrorBody: func(status int) []byte {
			return d.ErrorBody(req.Door, status, "upstream_error", "The provider refused the call.")
		},
	}), nil
}

func asksUsage(body []byte) bool {
	var v struct {
		Options struct {
			Include bool `json:"include_usage"`
		} `json:"stream_options"`
	}
	_ = json.Unmarshal(body, &v)
	return v.Options.Include
}
