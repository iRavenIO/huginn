package anthropic

// The job of kind batch is a Message Batch (README.md names the pages).

import (
	"context"
	"encoding/json"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"github.com/iRavenIO/huginn/internal/driver"
)

const (
	pathBatches = pathMessages + "/batches"
	mostLines   = 100_000
)

var (
	_        driver.JobDriver = (*Driver)(nil)
	customID                  = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)
)

// JobKinds is the batch.
func (*Driver) JobKinds() []string { return []string{"batch"} }

// JobDoor is the door of the Messages format: a batch is made of such requests.
func (*Driver) JobDoor(string) driver.Door { return driver.DoorAnthropicMessages }

type batch struct {
	Requests []struct {
		ID     string          `json:"custom_id"`
		Params json.RawMessage `json:"params"`
	} `json:"requests"`
}

func readBatch(body []byte) (batch, error) {
	var b batch
	strict := json.NewDecoder(strings.NewReader(string(body)))
	strict.DisallowUnknownFields()
	if strict.Decode(&b) != nil || len(b.Requests) == 0 || len(b.Requests) > mostLines {
		return b, driver.Invalid("requests")
	}
	return b, nil
}

// JobRead reads every request of the batch as a call of its own: it must be one that a call could be.
func (*Driver) JobRead(_ string, body []byte) (driver.JobBody, error) {
	var out driver.JobBody
	b, err := readBatch(body)
	if err != nil {
		return out, err
	}
	seen := map[string]bool{}
	for i, r := range b.Requests {
		var p struct {
			MaxTokens int64 `json:"max_tokens"`
			Stream    bool  `json:"stream"`
		}
		switch {
		case !customID.MatchString(r.ID) || seen[r.ID]:
			return out, driver.Invalid("custom_id")
		case json.Unmarshal(r.Params, &p) != nil:
			return out, driver.Invalid("params")
		case p.MaxTokens < 1:
			return out, driver.Invalid("max_tokens")
		case p.Stream:
			return out, driver.Invalid("stream")
		}
		seen[r.ID] = true
		if err := countable(r.Params); err != nil {
			return out, err
		}
		est, err := driver.MessagesEstimate(r.Params)
		if err != nil {
			return out, err
		}
		texts, err := driver.MessagesTextParts(r.Params)
		if err != nil {
			return out, err
		}
		for _, t := range texts {
			t.Pointer = paramsPointer(i) + t.Pointer
			out.Texts = append(out.Texts, t)
		}
		out.Requests = append(out.Requests, driver.Usage{InputToken: est.InputTokens, OutputToken: p.MaxTokens})
		out.HasTools, out.HasImages = out.HasTools || est.HasTools, out.HasImages || est.HasImages
	}
	return out, nil
}

func paramsPointer(i int) string { return "/requests/" + strconv.Itoa(i) + "/params" }

// JobReplace writes new text into the requests that hold it.
func (*Driver) JobReplace(_ string, body []byte, texts []driver.TextPart) ([]byte, error) {
	b, err := readBatch(body)
	if err != nil {
		return nil, err
	}
	// The texts of each request, sorted out in one pass: a batch may hold a hundred thousand of both.
	mine := make(map[int][]driver.TextPart)
	for _, t := range texts {
		number, inner, _ := strings.Cut(strings.TrimPrefix(t.Pointer, "/requests/"), "/params/")
		i, err := strconv.Atoi(number)
		if err != nil || !strings.HasPrefix(t.Pointer, paramsPointer(i)+"/") {
			continue
		}
		t.Pointer = "/" + inner
		mine[i] = append(mine[i], t)
	}
	for i := range b.Requests {
		if len(mine[i]) == 0 {
			continue
		}
		if b.Requests[i].Params, err = driver.MessagesReplaceText(b.Requests[i].Params, mine[i]); err != nil {
			return nil, err
		}
	}
	return json.Marshal(b)
}

func ask(ctx context.Context, method, url, secret string) (*http.Request, error) {
	r, err := http.NewRequestWithContext(ctx, method, url, nil)
	if err != nil || !driver.Printable(secret) {
		return nil, driver.ErrTarget
	}
	r.Header.Set(headerVersion, apiVersion)
	if secret != "" {
		r.Header.Set(headerKey, secret)
	}
	return r, nil
}

func batchURL(t driver.Target, id string) string {
	return strings.TrimRight(t.BaseURL, "/") + pathBatches + "/" + id
}

// JobStart puts the model of the route into every request.
func (*Driver) JobStart(ctx context.Context, _ string, body []byte, t driver.Target) (*http.Request, error) {
	b, err := readBatch(body)
	if err != nil {
		return nil, err
	}
	for i := range b.Requests {
		var params map[string]json.RawMessage
		if json.Unmarshal(b.Requests[i].Params, &params) != nil {
			return nil, driver.Invalid("params")
		}
		params["model"] = json.RawMessage(driver.Quote(t.UpstreamModel))
		if b.Requests[i].Params, err = json.Marshal(params); err != nil {
			return nil, driver.Invalid("params")
		}
	}
	out, err := json.Marshal(b)
	if err != nil {
		return nil, driver.Invalid("requests")
	}
	r, err := driver.NewRequest(ctx, t, pathBatches, out)
	if err != nil {
		return nil, err
	}
	r.Header.Set(headerKey, t.Secret)
	r.Header.Set(headerVersion, apiVersion)
	return r, nil
}

// JobStarted reads the id of the batch.
func (*Driver) JobStarted(answer []byte) (string, error) {
	var v struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(answer, &v) != nil || v.ID == "" {
		return "", driver.ErrBroken
	}
	return v.ID, nil
}

// JobPoll asks for the batch.
func (*Driver) JobPoll(ctx context.Context, _, id string, t driver.Target) (*http.Request, error) {
	return ask(ctx, http.MethodGet, batchURL(t, id), t.Secret)
}

// JobPolled reads the state. An ended batch has succeeded when any request of it has.
func (*Driver) JobPolled(_ string, answer []byte) (driver.JobStatus, error) {
	var v struct {
		Status  string `json:"processing_status"`
		Results string `json:"results_url"`
		Counts  struct {
			Succeeded, Errored, Canceled, Expired int64
		} `json:"request_counts"`
	}
	if json.Unmarshal(answer, &v) != nil {
		return driver.JobStatus{}, driver.ErrBroken
	}
	out := driver.JobStatus{State: driver.JobRunning, UsageInResult: true}
	switch v.Status {
	case "in_progress", "canceling":
		return out, nil
	case "ended":
		out.ResultURL = v.Results
	default:
		return driver.JobStatus{}, driver.ErrBroken
	}
	switch c := v.Counts; {
	case c.Succeeded > 0:
		out.State = driver.JobSucceeded
	case c.Errored > 0:
		out.State = driver.JobFailed
	case c.Canceled > 0:
		out.State = driver.JobCancelled
	default:
		out.State = driver.JobExpired
	}
	return out, nil
}

// JobCancellable is a batch that has not ended.
func (*Driver) JobCancellable(_, state string) bool {
	return state == driver.JobQueued || state == driver.JobRunning
}

// JobCancel cancels the batch; what it has done stays and is charged.
func (*Driver) JobCancel(ctx context.Context, _, id string, t driver.Target) (*http.Request, error) {
	return ask(ctx, http.MethodPost, batchURL(t, id)+"/cancel", t.Secret)
}

// JobFetch asks for the results.
func (*Driver) JobFetch(ctx context.Context, url string, t driver.Target) (*http.Request, error) {
	return ask(ctx, http.MethodGet, url, t.Secret)
}

// JobLine reads the usage of one result. Only a request that succeeded is charged.
func (*Driver) JobLine(_ string, line []byte) (driver.Usage, bool) {
	var v struct {
		Result struct {
			Type    string `json:"type"`
			Message struct {
				Usage *counts `json:"usage"`
			} `json:"message"`
		} `json:"result"`
	}
	if json.Unmarshal(line, &v) != nil {
		return driver.Usage{}, false
	}
	switch v.Result.Type {
	case "errored", "canceled", "expired":
		return driver.Usage{}, true
	case "succeeded":
	default:
		return driver.Usage{}, false
	}
	c := v.Result.Message.Usage
	if c == nil || c.Input == nil || c.Output == nil {
		return driver.Usage{}, false
	}
	var u used
	u.take(c)
	out, _ := u.Usage()
	return out, true
}
