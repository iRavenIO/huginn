// Package ledger tells Vör, the ledger of the installation, of what Huginn did. It sends ids, names and numbers, and never what a
// call said and never a key.
package ledger

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/vor/send"
	"github.com/iRavenIO/vor/tell"
)

// The acts that Huginn tells of.
const (
	FrameFixed         = "frame.fixed"
	FrameReached       = "frame.reached"
	ProviderKeyChanged = "provider_key.changed"
	RunUsed            = "run.used"
)

// mostModels bounds the list in one record. The sums are of all models.
const mostModels = 64

// Teller is what the package needs of tell.Teller.
type Teller interface {
	Around(ctx context.Context, e send.Event, do func(end *send.Event) error) error
	After(ctx context.Context, events ...send.Event)
}

// Ledger builds the events. Without a Teller it tells nobody.
type Ledger struct {
	Teller Teller
	// Installation is the id of the tenant: it vouches for whoever an event names.
	Installation string
}

// around does an act between its two records. Only an error that refuses the act is its end: after another one, and after
// store_unavailable, nobody knows whether the store has written.
func (l Ledger) around(ctx context.Context, e send.Event, act func() error) error {
	if l.Teller == nil {
		return act()
	}
	return l.Teller.Around(ctx, e, func(*send.Event) error {
		err := act()
		if err == nil || errors.As(err, new(*errs.Error)) && !errs.Is(err, "store_unavailable") {
			return err
		}
		return tell.Unsure(err)
	})
}

func (l Ledger) after(ctx context.Context, e send.Event) {
	if l.Teller != nil {
		l.Teller.After(ctx, e)
	}
}

// by names who acts in this request. Work in the background acts as the system.
func (l Ledger) by(ctx context.Context) *record.Actor {
	a := &record.Actor{Kind: "system", VouchedBy: "odin", VoucherID: l.Installation}
	switch c := credential.From(ctx); {
	case c.User != "":
		a.Kind, a.ID = "person", c.User
	case c.Kind == credential.Key && c.Key != "":
		a.Kind, a.ID = "key", c.Key
	}
	return a
}

// Run is a run with a frame. ID is that of its counter, and Service the key client that began it.
type Run struct {
	ID, Service, Name string
	Credits           int64 // the ceiling, 0 for none
	Only              []string
}

func (r Run) target() []record.Target { return []record.Target{{Type: "run", ID: r.Name}} }

// Fixed fixes the frame of a run between two records.
func (l Ledger) Fixed(ctx context.Context, r Run, fix func() error) error {
	only := []record.Value{}
	for _, pattern := range r.Only {
		only = append(only, record.TextValue(pattern))
	}
	return l.around(ctx, send.Event{Action: FrameFixed, Actor: l.by(ctx), Targets: r.target(), Attrs: record.ObjectValue(
		text("service", r.Service), whole("credits", r.Credits), record.Field("only", record.ArrayValue(only...)))}, fix)
}

// Reached tells of a run that was refused a call because its ceiling was reached.
func (l Ledger) Reached(ctx context.Context, r Run) {
	l.after(ctx, send.Event{Action: FrameReached, SourceID: "reached." + r.ID, Actor: l.by(ctx), Targets: r.target(),
		Attrs: record.ObjectValue(text("service", r.Service), whole("credits", r.Credits))})
}

// Used is what the calls of a run to one model cost.
type Used struct {
	Model                  string
	Calls, Tokens, Credits int64
}

// Spent tells what a run has used up to its last call.
func (l Ledger) Spent(ctx context.Context, r Run, last time.Time, by []Used) {
	var sum Used
	models := []record.Value{}
	for i, u := range by {
		sum.Calls, sum.Tokens, sum.Credits = sum.Calls+u.Calls, sum.Tokens+u.Tokens, sum.Credits+u.Credits
		if i < mostModels {
			models = append(models, record.ObjectValue(text("model", u.Model), whole("calls", u.Calls), whole("tokens", u.Tokens), whole("credits", u.Credits)))
		}
	}
	at := last.UnixMilli()
	l.after(ctx, send.Event{Action: RunUsed, SourceID: "used." + r.ID + "." + strconv.FormatInt(at, 10), Actor: l.by(ctx), Targets: r.target(),
		Attrs: record.ObjectValue(text("service", r.Service), whole("calls", sum.Calls), whole("tokens", sum.Tokens), whole("credits", sum.Credits),
			whole("last_call_at", at), whole("models_count", int64(len(by))), record.Field("models", record.ArrayValue(models...)))})
}

// KeyChanged changes the key of a provider between two records. name is that of the provider, and change is `stored`,
// `changed` or `removed`.
func (l Ledger) KeyChanged(ctx context.Context, provider, name, driver, change string, write func() error) error {
	return l.around(ctx, send.Event{Action: ProviderKeyChanged, Actor: l.by(ctx), Targets: []record.Target{{Type: "provider", ID: provider}},
		Attrs: record.ObjectValue(text("name", name), text("driver", driver), text("change", change))}, write)
}

func text(name, value string) record.Member { return record.Field(name, record.TextValue(value)) }

func whole(name string, n int64) record.Member { return record.Field(name, record.WholeValue(n)) }
