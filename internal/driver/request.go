package driver

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"github.com/iRavenIO/odin/pkg/errs"
)

// ErrTarget says that a provider's address, key or model name cannot be used. It names none of them.
var ErrTarget = errors.New("driver: the provider's address, key or options cannot be used")

// Invalid refuses a request for one of its fields.
func Invalid(field string) error {
	return errs.New("invalid_request", map[string]any{"field": field})
}

// Unsupported refuses a request for a feature that would otherwise be dropped or could not be counted. The name may come from the caller, so it is cut.
func Unsupported(feature string) error {
	return errs.New("invalid_request", map[string]any{"feature": feature[:min(len(feature), 64)]})
}

// NewRequest makes the POST of a driver to a path under the target's address. No header of the caller
// is on it.
func NewRequest(ctx context.Context, t Target, path string, body []byte) (*http.Request, error) {
	u, err := url.Parse(t.BaseURL)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || u.User != nil ||
		u.RawQuery != "" || u.Fragment != "" || t.Secret == "" || !Printable(t.Secret) {
		return nil, ErrTarget
	}
	out, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(t.BaseURL, "/")+path, strings.NewReader(string(body)))
	if err != nil {
		return nil, ErrTarget
	}
	out.Header.Set("Content-Type", "application/json")
	// The answer is read for its usage, so a plain one is asked for.
	out.Header.Set("Accept-Encoding", "identity")
	return out, nil
}

// Printable tells whether a value may stand in a header.
func Printable(s string) bool {
	for _, c := range []byte(s) {
		if c < 0x20 || c > 0x7e {
			return false
		}
	}
	return true
}

// Classify says what a status or an error of a provider means. A break after the first byte is told by the
// Answer's Next, not here.
func Classify(resp *http.Response, err error) Outcome {
	switch {
	case errors.Is(err, context.Canceled):
		// The caller has gone: nothing is tried again.
		return ReturnToCaller
	case err != nil || resp == nil:
		return RetrySameRoute
	}
	switch s := resp.StatusCode; {
	case s >= 200 && s < 300:
		return OK
	case s >= 500 || s == http.StatusTooManyRequests || s == http.StatusRequestTimeout:
		return RetrySameRoute
	case s >= 400 && s != 401 && s != 402 && s != 403:
		return ReturnToCaller
	default:
		return NextCandidate
	}
}

// SetModel puts the provider's name of the model into the top-level field "model". Every other byte is kept.
func SetModel(body []byte, model string) ([]byte, error) {
	d, err := Parse(body)
	if err != nil {
		return nil, Invalid("body")
	}
	top, err := d.Members(d.Root(), nil)
	if err != nil {
		return nil, Invalid("body")
	}
	s, ok := Find(top, "model")
	if !ok {
		return nil, Invalid("model")
	}
	return Splice(body, s, Quote(model)), nil
}
