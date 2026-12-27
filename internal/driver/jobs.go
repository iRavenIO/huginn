package driver

import (
	"context"
	"net/http"
	"regexp"
)

// The states of a job as a provider tells them.
const (
	JobQueued    = "queued"
	JobRunning   = "running"
	JobSucceeded = "succeeded"
	JobFailed    = "failed"
	JobCancelled = "cancelled"
	JobExpired   = "expired"
)

// JobBody is what a driver reads from the body of a job.
type JobBody struct {
	// Requests is what each request of the job may use: one for a video, one for every line of a batch.
	Requests            []Usage
	Texts               []TextPart
	HasTools, HasImages bool
}

// JobStatus is what a provider says of a job.
type JobStatus struct {
	State string
	// ResultURL is where the result of an ended job can be fetched. Empty: there is none.
	ResultURL string
	// Usage is set when the provider tells it with the state.
	Usage *Usage
	// UsageInResult says that the lines of the result tell the usage.
	UsageInResult bool
	// Unbilled says that the provider documents no charge for this end.
	Unbilled bool
}

// JobDriver is a driver whose provider runs jobs: calls whose result comes later. Every method but the
// readers builds a request; the caller sends it through the checked dialer.
type JobDriver interface {
	JobKinds() []string
	// JobDoor is the door a model must have to serve this kind.
	JobDoor(kind string) Door
	// JobRead refuses a body that asks for what cannot be counted.
	JobRead(kind string, body []byte) (JobBody, error)
	// JobReplace writes new text at places that JobRead gave.
	JobReplace(kind string, body []byte, texts []TextPart) ([]byte, error)
	JobStart(ctx context.Context, kind string, body []byte, t Target) (*http.Request, error)
	// JobStarted reads the id from an answer of success.
	JobStarted(answer []byte) (string, error)
	JobPoll(ctx context.Context, kind, id string, t Target) (*http.Request, error)
	JobPolled(kind string, answer []byte) (JobStatus, error)
	// JobCancellable tells whether the provider takes a cancel in this state.
	JobCancellable(kind, state string) bool
	JobCancel(ctx context.Context, kind, id string, t Target) (*http.Request, error)
	// JobFetch asks for a result. A target without a secret gets a request without one.
	JobFetch(ctx context.Context, url string, t Target) (*http.Request, error)
	// JobLine is the usage that one line of a result tells. ok is false when the line cannot be read; a result
	// of a kind that tells no usage in its lines answers true and nothing.
	JobLine(kind string, line []byte) (u Usage, ok bool)
}

// Jobs is the driver that runs jobs, behind what may wrap it.
func Jobs(d Driver) (JobDriver, bool) {
	for d != nil {
		if j, ok := d.(JobDriver); ok {
			return j, true
		}
		w, ok := d.(interface{ Unwrap() Driver })
		if !ok {
			break
		}
		d = w.Unwrap()
	}
	return nil, false
}

var jobID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,200}$`)

// JobID tells whether an id of a provider may stand in a path.
func JobID(s string) bool { return jobID.MatchString(s) }
