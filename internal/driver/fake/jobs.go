package fake

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"github.com/iRavenIO/huginn/internal/driver"
)

// The jobs of the fake: a video of so many seconds, {"prompt", "seconds"}, and a batch,
// {"requests":[{"text", "max_tokens"}]}. Its server is scripted: {"id"} to a start,
// {"state", "url", "seconds", "unbilled"} to a poll.

var _ driver.JobDriver = Driver{}

// JobKinds are a video and a batch.
func (Driver) JobKinds() []string { return []string{"batch", "video"} }

// JobDoor is chat for a batch and native for a video.
func (Driver) JobDoor(kind string) driver.Door {
	if kind == "batch" {
		return driver.DoorOpenAIChat
	}
	return driver.DoorNative
}

type job struct {
	Prompt   string `json:"prompt,omitempty"`
	Seconds  int64  `json:"seconds,omitempty"`
	Requests []struct {
		Text      string `json:"text"`
		MaxTokens int64  `json:"max_tokens"`
	} `json:"requests,omitempty"`
}

// JobRead counts the seconds of a video, or the characters and the limit of every line.
func (Driver) JobRead(kind string, body []byte) (driver.JobBody, error) {
	var j job
	var out driver.JobBody
	if json.Unmarshal(body, &j) != nil {
		return out, driver.Invalid("body")
	}
	if kind == "video" {
		if j.Seconds <= 0 || j.Prompt == "" {
			return out, driver.Invalid("seconds")
		}
		out.Requests = []driver.Usage{{VideoSecond: float64(j.Seconds)}}
		out.Texts = []driver.TextPart{{Pointer: "/prompt", Text: j.Prompt}}
		return out, nil
	}
	for i, r := range j.Requests {
		out.Requests = append(out.Requests, driver.Usage{InputToken: driver.CharTokens(int64(len(r.Text))), OutputToken: r.MaxTokens})
		out.Texts = append(out.Texts, driver.TextPart{Pointer: "/requests/" + strconv.Itoa(i) + "/text", Text: r.Text})
	}
	if len(out.Requests) == 0 {
		return out, driver.Invalid("requests")
	}
	return out, nil
}

// JobReplace puts the new texts in.
func (Driver) JobReplace(kind string, body []byte, texts []driver.TextPart) ([]byte, error) {
	var j job
	if json.Unmarshal(body, &j) != nil {
		return nil, driver.Invalid("body")
	}
	for _, t := range texts {
		if kind == "video" {
			j.Prompt = t.Text
			continue
		}
		i, err := strconv.Atoi(strings.Split(t.Pointer, "/")[2])
		if err != nil || i >= len(j.Requests) {
			return nil, driver.Invalid("body")
		}
		j.Requests[i].Text = t.Text
	}
	return json.Marshal(j)
}

// JobStart posts the body to /jobs.
func (Driver) JobStart(ctx context.Context, _ string, body []byte, t driver.Target) (*http.Request, error) {
	r, err := driver.NewRequest(ctx, t, "/jobs", body)
	if err == nil {
		r.Header.Set("Authorization", "Bearer "+t.Secret)
	}
	return r, err
}

// JobStarted reads {"id"}.
func (Driver) JobStarted(answer []byte) (string, error) {
	var v struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(answer, &v) != nil || v.ID == "" {
		return "", driver.ErrBroken
	}
	return v.ID, nil
}

func ask(ctx context.Context, method, url, secret string) (*http.Request, error) {
	r, err := http.NewRequestWithContext(ctx, method, url, nil)
	if err != nil {
		return nil, driver.ErrTarget
	}
	if secret != "" {
		r.Header.Set("Authorization", "Bearer "+secret)
	}
	return r, nil
}

// JobPoll gets /jobs/{id}.
func (Driver) JobPoll(ctx context.Context, _, id string, t driver.Target) (*http.Request, error) {
	return ask(ctx, http.MethodGet, t.BaseURL+"/jobs/"+id, t.Secret)
}

// JobPolled reads the scripted state.
func (Driver) JobPolled(kind string, answer []byte) (driver.JobStatus, error) {
	var v struct {
		State    string `json:"state"`
		URL      string `json:"url"`
		Seconds  *int64 `json:"seconds"`
		Unbilled bool   `json:"unbilled"`
	}
	if json.Unmarshal(answer, &v) != nil || v.State == "" {
		return driver.JobStatus{}, driver.ErrBroken
	}
	out := driver.JobStatus{State: v.State, ResultURL: v.URL, Unbilled: v.Unbilled, UsageInResult: kind == "batch"}
	if kind == "video" && v.Seconds != nil {
		out.Usage = &driver.Usage{VideoSecond: float64(*v.Seconds)}
	}
	return out, nil
}

// JobCancellable is a queued job, and a batch that runs.
func (Driver) JobCancellable(kind, state string) bool {
	return state == driver.JobQueued || kind == "batch" && state == driver.JobRunning
}

// JobCancel deletes /jobs/{id}.
func (Driver) JobCancel(ctx context.Context, _, id string, t driver.Target) (*http.Request, error) {
	return ask(ctx, http.MethodDelete, t.BaseURL+"/jobs/"+id, t.Secret)
}

// JobFetch gets the result.
func (Driver) JobFetch(ctx context.Context, url string, t driver.Target) (*http.Request, error) {
	return ask(ctx, http.MethodGet, url, t.Secret)
}

// JobLine reads the tokens of a line of a batch.
func (Driver) JobLine(kind string, line []byte) (driver.Usage, bool) {
	if kind != "batch" {
		return driver.Usage{}, true
	}
	var v struct {
		Input  int64 `json:"input_tokens"`
		Output int64 `json:"output_tokens"`
	}
	if json.Unmarshal(line, &v) != nil {
		return driver.Usage{}, false
	}
	return driver.Usage{InputToken: v.Input, OutputToken: v.Output}, true
}
