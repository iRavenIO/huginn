package minimax

// The job of kind video is a task of the video generation API, version 2 (README.md names the pages).

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	"github.com/iRavenIO/huginn/internal/driver"
)

var _ driver.JobDriver = (*Driver)(nil)

// JobKinds is the video.
func (*Driver) JobKinds() []string { return []string{"video"} }

// JobDoor is the provider's own.
func (*Driver) JobDoor(string) driver.Door { return driver.DoorNative }

type picture struct {
	URL string `json:"url"`
}

type item struct {
	Type  string   `json:"type"`
	Text  string   `json:"text,omitempty"`
	Image *picture `json:"image_url,omitempty"`
	Role  string   `json:"role,omitempty"`
}

// video is what a caller may ask. Other members, a callback among them, are refused: a video or a sound put
// in is charged by its length, which the estimate does not know.
type video struct {
	Model         string `json:"model,omitempty"`
	Content       []item `json:"content"`
	Resolution    string `json:"resolution"`
	Duration      int64  `json:"duration"`
	Ratio         string `json:"ratio,omitempty"`
	GenerateAudio *bool  `json:"generate_audio,omitempty"`
}

func readVideo(body []byte) (video, error) {
	var v video
	strict := json.NewDecoder(strings.NewReader(string(body)))
	strict.DisallowUnknownFields()
	switch {
	case strict.Decode(&v) != nil || v.Model != "":
		return v, driver.Invalid("body")
	case v.Duration < 4 || v.Duration > 15:
		return v, driver.Invalid("duration")
	case v.Resolution != "480P" && v.Resolution != "768P" && v.Resolution != "1080P" && v.Resolution != "2K":
		return v, driver.Invalid("resolution")
	}
	text := false
	for _, c := range v.Content {
		switch {
		case c.Type == "text" && c.Image == nil && c.Text != "":
			text = true
		case c.Type == "image_url" && c.Image != nil && c.Text == "":
		default:
			return v, driver.Unsupported(c.Type)
		}
	}
	if !text {
		return v, driver.Invalid("content")
	}
	return v, nil
}

// JobRead counts the seconds asked for.
func (*Driver) JobRead(_ string, body []byte) (driver.JobBody, error) {
	v, err := readVideo(body)
	if err != nil {
		return driver.JobBody{}, err
	}
	out := driver.JobBody{Requests: []driver.Usage{{VideoSecond: float64(v.Duration)}}}
	for i, c := range v.Content {
		if c.Type == "text" {
			out.Texts = append(out.Texts, driver.TextPart{Pointer: "/content/" + strconv.Itoa(i) + "/text", Text: c.Text})
		}
		out.HasImages = out.HasImages || c.Image != nil
	}
	return out, nil
}

// JobReplace writes new text.
func (*Driver) JobReplace(_ string, body []byte, texts []driver.TextPart) ([]byte, error) {
	v, err := readVideo(body)
	if err != nil {
		return nil, err
	}
	change := make(map[string]string, len(texts))
	for _, t := range texts {
		change[t.Pointer] = t.Text
	}
	for i := range v.Content {
		if text, ok := change["/content/"+strconv.Itoa(i)+"/text"]; ok {
			v.Content[i].Text = text
		}
	}
	return json.Marshal(v)
}

// taskURL is under /v2, beside the /v1 of the chat's base address.
func taskURL(t driver.Target, path string) string {
	return strings.TrimSuffix(strings.TrimRight(t.BaseURL, "/"), "/v1") + "/v2" + path
}

func ask(ctx context.Context, method, url, secret string) (*http.Request, error) {
	r, err := http.NewRequestWithContext(ctx, method, url, nil)
	if err != nil || !driver.Printable(secret) {
		return nil, driver.ErrTarget
	}
	if secret != "" {
		r.Header.Set("Authorization", "Bearer "+secret)
	}
	return r, nil
}

// JobStart sends the body with the model of the route.
func (*Driver) JobStart(ctx context.Context, _ string, body []byte, t driver.Target) (*http.Request, error) {
	v, err := readVideo(body)
	if err != nil {
		return nil, err
	}
	v.Model = t.UpstreamModel
	out, err := json.Marshal(v)
	if err != nil {
		return nil, driver.Invalid("body")
	}
	t.BaseURL = taskURL(t, "")
	r, err := driver.NewRequest(ctx, t, "/video_generation", out)
	if err != nil {
		return nil, err
	}
	r.Header.Set("Authorization", "Bearer "+t.Secret)
	return r, nil
}

// JobStarted reads the id of the task.
func (*Driver) JobStarted(answer []byte) (string, error) {
	var v struct {
		ID string `json:"task_id"`
	}
	if json.Unmarshal(answer, &v) != nil || v.ID == "" {
		return "", driver.ErrBroken
	}
	return v.ID, nil
}

// JobPoll asks for the task.
func (*Driver) JobPoll(ctx context.Context, _, id string, t driver.Target) (*http.Request, error) {
	return ask(ctx, http.MethodGet, taskURL(t, "/query/video_generation/"+id), t.Secret)
}

// JobPolled reads the task. The provider documents no charge only for a task cancelled while it waited, which
// is the only one it cancels.
func (*Driver) JobPolled(_ string, answer []byte) (driver.JobStatus, error) {
	var v struct {
		Task struct {
			Status  string `json:"status"`
			Content struct {
				URL string `json:"url"`
			} `json:"content"`
			Usage *struct {
				Output float64 `json:"output_seconds"`
			} `json:"usage"`
		} `json:"task"`
	}
	if json.Unmarshal(answer, &v) != nil {
		return driver.JobStatus{}, driver.ErrBroken
	}
	out := driver.JobStatus{State: v.Task.Status, ResultURL: v.Task.Content.URL}
	switch v.Task.Status {
	case driver.JobQueued, driver.JobRunning, driver.JobFailed:
	case driver.JobSucceeded:
		if u := v.Task.Usage; u != nil && u.Output > 0 {
			out.Usage = &driver.Usage{VideoSecond: u.Output}
		}
	case driver.JobCancelled:
		out.Unbilled = true
	default:
		return driver.JobStatus{}, driver.ErrBroken
	}
	return out, nil
}

// JobCancellable is a task that waits.
func (*Driver) JobCancellable(_, state string) bool { return state == driver.JobQueued }

// JobCancel deletes a waiting task, which cancels it.
func (*Driver) JobCancel(ctx context.Context, _, id string, t driver.Target) (*http.Request, error) {
	return ask(ctx, http.MethodDelete, taskURL(t, "/video_generation/"+id), t.Secret)
}

// JobFetch asks for the video at its own address.
func (*Driver) JobFetch(ctx context.Context, url string, t driver.Target) (*http.Request, error) {
	return ask(ctx, http.MethodGet, url, t.Secret)
}

// JobLine reads nothing: a video tells its usage with its state.
func (*Driver) JobLine(string, []byte) (driver.Usage, bool) { return driver.Usage{}, true }
