// Package alerts tells the alerts of Huginn. What is up is marked in the cache, so
// that copies agree on what to tell; a change the queue does not take waits in memory.
package alerts

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
)

// The kinds of alerts.
const (
	Route    = "route"
	Model    = "model"
	Provider = "provider"
	Price    = "price" // of a model
	// A ceiling alert is about a subject: its id here is "<subject kind>:<subject id>", "-" for the installation.
	CeilingWarn    = "ceiling.warn"
	CeilingReached = "ceiling.reached"
)

var kinds = map[string]struct{ name, severity string }{
	Route:          {"huginn.route.unhealthy", "warning"},
	Model:          {"huginn.model.unavailable", "critical"},
	Provider:       {"huginn.provider.auth", "warning"},
	Price:          {"huginn.price.missing", "warning"},
	CeilingWarn:    {"huginn.ceiling.warn", "warning"},
	CeilingReached: {"huginn.ceiling.reached", "critical"},
}

// limit bounds one command on the cache or the queue.
const limit = 5 * time.Second

// Subject is the id of a ceiling alert.
func Subject(kind, id string) string { return kind + ":" + id }

// SubjectData names the subject of a ceiling alert: ids only. The installation has no id.
func SubjectData(kind, id string) map[string]any {
	data := map[string]any{"subject_kind": kind}
	if id != "-" {
		data["subject_id"] = id
	}
	return data
}

// Key is the key of an alert: its name, and the id of the thing when there is one.
func Key(kind, id string) string {
	if kind == CeilingWarn || kind == CeilingReached {
		if _, id, _ = strings.Cut(id, ":"); id == "-" {
			return kinds[kind].name
		}
	}
	return kinds[kind].name + "." + id
}

// Marks keeps what is up.
type Marks interface {
	// Raise marks an alert as up and answers true if it was not.
	Raise(ctx context.Context, kind, id string, version int64) bool
	// Clear takes the mark away and answers true to the one who did.
	Clear(ctx context.Context, kind, id string) bool
	Marked(ctx context.Context, kind, id string) (bool, error)
}

// Publisher publishes on the queue. *queue.Conn is one.
type Publisher interface {
	Publish(ctx context.Context, subject string, actor queue.Actor, data any) error
}

// Teller publishes the changes of the alerts whose marks are in one place.
type Teller struct {
	Marks Marks
	Queue Publisher
	// Base bounds every publication; nil is no bound but the limit of one command.
	Base func() context.Context

	mu     sync.Mutex
	unsaid []notice
}

// notice is one change of an alert that waits to be published. data holds ids and numbers only.
type notice struct {
	kind, id string
	up       bool
	data     map[string]any
}

// Raise tells that an alert is up, once for all copies.
func (t *Teller) Raise(ctx context.Context, kind, id string, version int64, data map[string]any) {
	if t.Marks.Raise(ctx, kind, id, version) {
		t.tell(notice{kind, id, true, data})
	}
}

// Announce tells a raise whether or not the alert was up already: for one who knows that it is news.
func (t *Teller) Announce(ctx context.Context, kind, id string, data map[string]any) {
	t.Marks.Raise(ctx, kind, id, 0)
	t.tell(notice{kind, id, true, data})
}

// Clear tells that an alert is over, if it was up and this copy took the mark away.
func (t *Teller) Clear(ctx context.Context, kind, id string, data map[string]any) {
	if t.Marks.Clear(ctx, kind, id) {
		t.Cleared(kind, id, data)
	}
}

// Cleared tells that an alert is over, for one who took the mark away by other means.
func (t *Teller) Cleared(kind, id string, data map[string]any) { t.tell(notice{kind, id, false, data}) }

// tell puts a change at the end of what waits, in place of an older one of the same alert, and publishes.
func (t *Teller) tell(n notice) {
	t.mu.Lock()
	t.unsaid = slices.DeleteFunc(t.unsaid, func(x notice) bool { return x.kind == n.kind && x.id == n.id })
	t.unsaid = append(t.unsaid, n)
	t.mu.Unlock()
	t.Say()
}

// Say publishes what waits, in order, and stops at the first the queue does not take. A change that has been
// undone meanwhile is dropped: its mark says so.
func (t *Teller) Say() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for len(t.unsaid) > 0 {
		n := t.unsaid[0]
		base := context.Background()
		if t.Base != nil {
			base = t.Base()
		}
		ctx, cancel := context.WithTimeout(base, limit)
		up, err := t.Marks.Marked(ctx, n.kind, n.id)
		if err == nil && up == n.up {
			what := "cleared"
			if n.up {
				what = "raised"
			}
			err = t.Queue.Publish(ctx, "odin.huginn.alert."+what, queue.Actor{},
				map[string]any{"key": Key(n.kind, n.id), "severity": kinds[n.kind].severity, "data": n.data})
		}
		cancel()
		if err != nil {
			logx.Event(context.Background(), "alert.waits", logx.ErrorKind("queue"))
			return
		}
		t.unsaid = t.unsaid[1:]
	}
}
