// Package meterkeys holds the meter's keys in the cache and the scripts that change them. Every error of this package means: refuse the call.
package meterkeys

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/iRavenIO/huginn/internal/domain"
)

// MaxAmount is the largest amount, limit or counter. The sum of two of them is still exact in a Lua number.
const MaxAmount = int64(1) << 52

// The kinds of subjects and of ceilings.
const (
	KindInstallation = "installation"
	KindGroup        = "group"
	KindUser         = "user"
	KindKey          = "key"
	KindProvider     = "provider"
	kindUserDefault  = "user_default"
	kindKeyDefault   = "key_default"
)

// installationID stands in a key for the installation, which has no id.
const installationID = "-"

// keep is how long a cell stays after its window's end.
const keep = 48 * time.Hour

// ErrArgument is a refusal for an argument that is missing or not allowed.
var ErrArgument = errors.New("meterkeys: an argument is missing or not allowed")

// Ceiling is what this package needs of a ceiling of the catalogue.
type Ceiling struct {
	SubjectKind, SubjectID, Window string
	Limit                          int64
	WarnPercent                    int
	// Raised is the limit until Until; zero Until is no raise.
	Raised int64
	Until  time.Time
}

// Of is what this package needs of a ceiling of the catalogue's rows.
func Of(c domain.Ceiling) Ceiling {
	out := Ceiling{SubjectKind: c.SubjectKind, SubjectID: c.SubjectID, Window: c.Window, Limit: c.Limit,
		WarnPercent: int(c.WarnPercent)}
	if c.RaisedCredit != nil && c.RaisedUntil != nil {
		out.Raised, out.Until = *c.RaisedCredit, *c.RaisedUntil
	}
	return out
}

// at is the limit that holds at now.
func (c Ceiling) at(now time.Time) int64 {
	if now.Before(c.Until) && c.Raised > c.Limit {
		return c.Raised
	}
	return c.Limit
}

// Budget is a provider's spending limit.
type Budget struct {
	Window string
	Limit  int64
}

// Catalogue is what this package needs of the catalogue.
type Catalogue struct {
	Zone     *time.Location // of huginn.meter.timezone
	Ceilings []Ceiling      // the enabled ones
	// Providers has every provider by id. The value is nil for one without a budget.
	Providers map[string]*Budget
}

// Caller is who makes the call. User is empty for an installation key without a user, Key for a user's token.
type Caller struct {
	User, Key string
	Groups    []string
}

// Cell is one counter of one subject and window.
type Cell struct {
	Kind, ID, Window, Stamp string
	Limit                   int64
	WarnPercent             int // 0: no warning before the limit
	ResetsAt                time.Time
	// Normal is the limit without the raise that Limit holds until Until. A hold may outlive the raise.
	Normal int64
	Until  time.Time
}

// limitAt is the limit of the cell at now.
func (c Cell) limitAt(now time.Time) int64 {
	if !c.Until.IsZero() && !now.Before(c.Until) {
		return c.Normal
	}
	return c.Limit
}

// heldAt is the cell with the limit that holds at now.
func (c Cell) heldAt(now time.Time) Cell {
	c.Limit = c.limitAt(now)
	return c
}

func (c Cell) name() string { return c.Kind + ":" + c.ID + ":" + c.Window + ":" + c.Stamp }

// validID allows the letters of an id and no more. A colon would let one subject name another's cell,
// a space would split the list of a hold's cells.
func validID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for _, r := range id {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-':
		default:
			return false
		}
	}
	return true
}

func validAmount(n int64) bool { return n >= 0 && n <= MaxAmount }

var windows = []string{domain.WindowDay, domain.WindowWeek, domain.WindowMonth}

// Cells lists the cells of a call, in the order installation, groups by id, user, key, provider, and for each
// day, week, month. A user or key without a ceiling of its own for a window has the default's of that window.
func Cells(cat Catalogue, caller Caller, provider string, now time.Time) ([]Cell, error) {
	if cat.Zone == nil || now.IsZero() || (caller.User == "" && caller.Key == "") {
		return nil, fmt.Errorf("%w: zone, time or caller", ErrArgument)
	}
	budget, known := cat.Providers[provider]
	if !known || !validID(provider) {
		return nil, fmt.Errorf("%w: unknown provider", ErrArgument)
	}
	for _, id := range append([]string{caller.User, caller.Key}, caller.Groups...) {
		if id != "" && !validID(id) {
			return nil, fmt.Errorf("%w: the caller's id", ErrArgument)
		}
	}
	if slices.Contains(caller.Groups, "") {
		return nil, fmt.Errorf("%w: an empty group", ErrArgument)
	}
	for _, c := range cat.Ceilings {
		switch c.SubjectKind {
		case KindInstallation, KindGroup, KindUser, KindKey, kindUserDefault, kindKeyDefault:
		default:
			return nil, fmt.Errorf("%w: a ceiling's subject kind", ErrArgument)
		}
		if !slices.Contains(windows, c.Window) || !validAmount(c.Limit) || !validAmount(c.Raised) {
			return nil, fmt.Errorf("%w: a ceiling's window or limit", ErrArgument)
		}
	}
	if budget != nil && (!slices.Contains(windows, budget.Window) || !validAmount(budget.Limit)) {
		return nil, fmt.Errorf("%w: a provider's budget", ErrArgument)
	}

	l := lister{cat: cat, now: now}
	if err := l.subject(KindInstallation, installationID); err != nil {
		return nil, err
	}
	groups := slices.Clone(caller.Groups)
	slices.Sort(groups)
	for _, g := range slices.Compact(groups) {
		if err := l.subject(KindGroup, g); err != nil {
			return nil, err
		}
	}
	if caller.User != "" {
		if err := l.subject(KindUser, caller.User); err != nil {
			return nil, err
		}
	}
	if caller.Key != "" {
		if err := l.subject(KindKey, caller.Key); err != nil {
			return nil, err
		}
	}
	if err := l.budget(provider); err != nil {
		return nil, err
	}
	return l.out, nil
}

// SubjectCells lists the cells one subject has now: of an installation, a group, a user, a key or a provider.
// id is "-" for the installation. A subject with no ceiling, or a provider with no budget, has none.
func SubjectCells(cat Catalogue, kind, id string, now time.Time) ([]Cell, error) {
	if cat.Zone == nil || now.IsZero() || !validID(id) {
		return nil, fmt.Errorf("%w: zone, time or id", ErrArgument)
	}
	l := lister{cat: cat, now: now}
	var err error
	switch kind {
	case KindProvider:
		err = l.budget(id)
	case KindInstallation, KindGroup, KindUser, KindKey:
		err = l.subject(kind, id)
	default:
		err = fmt.Errorf("%w: a subject kind", ErrArgument)
	}
	return l.out, err
}

// SubjectWindows are the three present windows of a subject, as cells without a limit.
func SubjectWindows(kind, id string, zone *time.Location, now time.Time) ([]Cell, error) {
	var out []Cell
	for _, window := range windows {
		w, err := domain.WindowAt(window, now, zone)
		if err != nil {
			return nil, err
		}
		out = append(out, Cell{Kind: kind, ID: id, Window: window, Stamp: w.Stamp, ResetsAt: w.End})
	}
	return out, nil
}

// FromRows makes the catalogue of this package from the ceilings that are switched on and the providers.
func FromRows(zone *time.Location, ceilings []domain.Ceiling, providers []domain.Provider) Catalogue {
	cat := Catalogue{Zone: zone, Providers: map[string]*Budget{}}
	for _, c := range ceilings {
		cat.Ceilings = append(cat.Ceilings, Of(c))
	}
	for _, p := range providers {
		var b *Budget
		if p.BudgetCredit != nil && p.BudgetWindow != nil {
			b = &Budget{Window: *p.BudgetWindow, Limit: *p.BudgetCredit}
		}
		cat.Providers[p.ID] = b
	}
	return cat
}

type lister struct {
	cat Catalogue
	now time.Time
	out []Cell
}

func (l *lister) add(kind, id, window string, limit int64, warn int) error {
	w, err := domain.WindowAt(window, l.now, l.cat.Zone)
	if err != nil {
		return err
	}
	if warn < 1 || warn > 100 {
		warn = 0
	}
	l.out = append(l.out, Cell{Kind: kind, ID: id, Window: window, Stamp: w.Stamp, Limit: limit, WarnPercent: warn, ResetsAt: w.End})
	return nil
}

// lowest returns the strictest ceiling of a subject for a window.
func (l *lister) lowest(kind, id, window string) (found *Ceiling) {
	for i := range l.cat.Ceilings {
		c := &l.cat.Ceilings[i]
		if c.SubjectKind == kind && c.SubjectID == id && c.Window == window && (found == nil || c.at(l.now) < found.at(l.now)) {
			found = c
		}
	}
	return found
}

// subject adds the cells of one subject. A user or key without a ceiling of its own for a window has the
// default's of that window.
func (l *lister) subject(kind, id string) error {
	ceilingID, fallback := id, ""
	switch kind {
	case KindInstallation:
		ceilingID = ""
	case KindUser:
		fallback = kindUserDefault
	case KindKey:
		fallback = kindKeyDefault
	}
	for _, window := range windows {
		c := l.lowest(kind, ceilingID, window)
		if c == nil && fallback != "" {
			c = l.lowest(fallback, "", window)
		}
		if c == nil {
			continue
		}
		if err := l.add(kind, id, window, c.at(l.now), c.WarnPercent); err != nil {
			return err
		}
		if !c.Until.IsZero() {
			cell := &l.out[len(l.out)-1]
			cell.Normal, cell.Until = c.Limit, c.Until
		}
	}
	return nil
}

func (l *lister) budget(provider string) error {
	b := l.cat.Providers[provider]
	if b == nil {
		return nil
	}
	return l.add(KindProvider, provider, b.Window, b.Limit, 0)
}
