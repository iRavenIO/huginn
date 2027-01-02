package meter

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/meterkeys"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/nats-io/nats.go/jetstream"
)

type subject struct{ kind, id string }

// checkEvery is how often the ceilings and budgets are looked at when no message said that they changed.
const checkCeilings = 30 * time.Second

// ceilingsMark names the ceilings and budgets as they are now. A ceiling's version is part of it, so one that
// was switched off and on again between two looks still counts as changed.
func ceilingsMark(rows domain.Rows) string {
	var parts []string
	for _, c := range rows.Ceilings {
		if c.Enabled {
			parts = append(parts, fmt.Sprint("c", c.ID, ":", c.Version, ":", c.Limit))
		}
	}
	for _, p := range rows.Providers {
		if p.BudgetCredit != nil && p.BudgetWindow != nil {
			parts = append(parts, fmt.Sprint("p", p.ID, ":", *p.BudgetCredit, ":", *p.BudgetWindow))
		}
	}
	slices.Sort(parts)
	sum := sha256.Sum256([]byte(strings.Join(parts, "\n")))
	return hex.EncodeToString(sum[:])
}

// CompareChanged compares at once when a ceiling or a budget was made or changed since the last comparison:
// its cell is empty or old until then. One copy does it, and the mark is kept only after it succeeded, so a
// comparison that could not run is tried again. While `ready` is missing the rebuild does the work.
func (s *Service) CompareChanged(ctx context.Context) error {
	ready, err := s.Meter.Ready(ctx)
	if err != nil || !ready {
		return err
	}
	rows, err := s.Catalog.Store.Load(ctx)
	if err != nil {
		return err
	}
	mark := ceilingsMark(rows)
	last, err := s.Meter.Compared(ctx)
	if err != nil || last == mark {
		return err
	}
	release, ok, err := s.Meter.Lock(ctx, "compare-changed", ids.New("cpy"), 5*time.Minute)
	if err != nil || !ok {
		return err
	}
	defer release()
	if err := s.Compare(ctx); err != nil {
		return err
	}
	return s.Meter.SetCompared(ctx, mark)
}

// Rebuild sets the cells and then `ready`, if `ready` is missing. Until everything it needs answers, `ready`
// stays unset and calls are refused. One copy does it at a time.
//
// The orders of events (all calls were reserved before the loss of the cache, or are refused now):
//  1. A call settled and written before the sum: in the trace store, counted once.
//  2. A call settled and published, not yet written: in the queue, counted from there and left out of the
//     store's sum by its id, so that one written between the two reads is not counted twice. The queue is read
//     first: a message leaves it only after its row is in the store.
//  3. A call in flight that settles after the settled amounts were first read: the settle adds to the cell,
//     and the write keeps that addition on top of the sum. If its record was also read, it is counted twice
//     until the comparison: never too little.
//  4. A call settled just before that first read, whose record is not yet published: Grace waits for it.
//  5. The cache is emptied again meanwhile: the mark is gone, nothing is written and `ready` stays unset.
//  6. Only `ready` was lost: holds keep their amounts, and no settled amount is lowered.
//
// Not covered: a record that a gateway still keeps in memory because the queue refused it.
func (s *Service) Rebuild(ctx context.Context) error {
	ready, err := s.Meter.Ready(ctx)
	if err != nil || ready {
		return err
	}
	release, ok, err := s.Meter.Lock(ctx, "rebuild", ids.New("cpy"), 5*time.Minute)
	if err != nil || !ok {
		return err
	}
	defer release()
	ctx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	if !s.alerted.Swap(true) {
		s.alert(ctx, "raised", rebuildAlert, nil)
	}
	if _, err := s.correct(ctx, true); err != nil {
		return err
	}
	s.alerted.Store(false)
	s.alert(ctx, "cleared", rebuildAlert, nil)
	return nil
}

func (s *Service) compareHourly(ctx context.Context) error {
	ready, err := s.Meter.Ready(ctx)
	if err != nil || !ready {
		return err
	}
	// The lock is not given back: its life is what makes this hourly, for all copies.
	_, ok, err := s.Meter.Lock(ctx, "compare", ids.New("cpy"), compareEvery)
	if err != nil || !ok {
		return err
	}
	return errors.Join(s.tellUsed(ctx), s.endFrames(ctx), s.Compare(ctx))
}

// Compare writes the sums of what was used into cells that differ, and publishes each difference.
func (s *Service) Compare(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	changed, err := s.correct(ctx, false)
	for _, c := range changed {
		if perr := s.Queue.Publish(ctx, corrected, queue.Actor{},
			map[string]any{"cell": c.Cell.Name(), "was": c.Was, "is": c.Is}); perr != nil {
			return perr
		}
	}
	return err
}

// correct takes the sums and writes them. See Rebuild for the order of events.
func (s *Service) correct(ctx context.Context, rebuild bool) ([]meterkeys.Corrected, error) {
	behind, err := s.Behind(ctx)
	if err != nil {
		return nil, err
	}
	most := s.MaxBehind
	if most == 0 {
		most = 5 * time.Second
	}
	if behind > most {
		return nil, errNotYet
	}
	db, err := s.Trace(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := s.Catalog.Store.Load(ctx)
	if err != nil {
		return nil, err
	}
	zone, err := s.Zone()
	if err != nil {
		return nil, err
	}
	now := s.Clock.Now()
	table, err := s.checkedTable()
	if err != nil {
		return nil, err
	}
	token := ids.New("cpy")
	if err := s.Meter.Mark(ctx, token); err != nil {
		return nil, err
	}

	// A frame that the gateways do not see would be no bound, so they all go to the cache before it is ready.
	var frames map[string]frame
	if rebuild {
		if frames, err = s.publishFrames(ctx); err != nil {
			return nil, err
		}
	}

	// The ceilings and budgets: which subjects have a cell, and for which windows.
	own := map[string][]subject{}
	fallback := map[string]map[string]bool{}
	for _, c := range rows.Ceilings {
		if !c.Enabled {
			continue
		}
		switch c.SubjectKind {
		case "user_default", "key_default":
			if fallback[c.Window] == nil {
				fallback[c.Window] = map[string]bool{}
			}
			fallback[c.Window][c.SubjectKind[:len(c.SubjectKind)-len("_default")]] = true
			own[c.Window] = append(own[c.Window], []subject{}...) // the window counts also with defaults only
		case meterkeys.KindInstallation:
			own[c.Window] = append(own[c.Window], subject{c.SubjectKind, "-"})
		default:
			own[c.Window] = append(own[c.Window], subject{c.SubjectKind, c.SubjectID})
		}
	}
	for _, p := range rows.Providers {
		if p.BudgetCredit != nil && p.BudgetWindow != nil {
			own[*p.BudgetWindow] = append(own[*p.BudgetWindow], subject{meterkeys.KindProvider, p.ID})
		}
	}
	windows, err := windowsAt(slices.Collect(maps.Keys(own)), now, zone)
	if err != nil {
		return nil, err
	}

	cellOf := func(window string, k subject) meterkeys.Cell {
		w := windows[window]
		return meterkeys.Cell{Kind: k.kind, ID: k.id, Window: window, Stamp: w.Stamp, ResetsAt: w.End}
	}
	// gather reads what was used, for every subject that has a cell, and at a rebuild for every run that has one: its
	// ceiling is in the cache alone, and a comparison would read the whole life of each run every hour.
	gather := func() (map[string]map[subject]int64, []meterkeys.Correction, error) {
		// Parked records are read before the queue: one leaves the cache only once the queue has it.
		queued, err := s.parked(ctx)
		if err != nil {
			return nil, nil, err
		}
		if err := s.waiting(ctx, maxBacklog, func(m *jetstream.RawStreamMsg) {
			if r, err := s.parse(m.Data); err == nil {
				queued = append(queued, r)
			}
		}); err != nil {
			return nil, nil, err
		}
		seen := map[string]bool{}
		queued = slices.DeleteFunc(queued, func(r *row) bool {
			again := seen[r.Call]
			seen[r.Call] = true
			return again
		})
		skip := slices.Collect(maps.Keys(seen))
		if len(skip) == 0 {
			skip = []string{""}
		}
		out := map[string]map[subject]int64{}
		for window, w := range windows {
			sums := map[subject]int64{}
			add := func(k subject, n int64) { sums[k] = min(sums[k]+n, meterkeys.MaxAmount) }
			found, err := db.Query(ctx, "SELECT s.1, s.2, toInt64(least(sum(toUInt128(credits) + toUInt128(guard_credits)), 4503599627370496)) "+
				"FROM "+table+" FINAL ARRAY JOIN arrayConcat([('installation', '-'), ('user', user), ('key', key), ('provider', provider)], "+
				"arrayMap(g -> ('group', g), groups)) AS s "+
				"WHERE tenant = ? AND at >= toDateTime64(?, 3, 'UTC') AND at < toDateTime64(?, 3, 'UTC') AND call NOT IN (?) "+
				"GROUP BY s.1, s.2 SETTINGS max_execution_time = 120", s.Tenant, utc(w.Start), utc(w.End), skip)
			if err != nil {
				return nil, nil, err
			}
			for found.Next() {
				var k subject
				var n int64
				if err := found.Scan(&k.kind, &k.id, &n); err != nil {
					_ = found.Close()
					return nil, nil, err
				}
				add(k, n)
			}
			if err := errors.Join(found.Err(), found.Close()); err != nil {
				return nil, nil, err
			}
			for _, r := range queued {
				if r.at.Before(w.Start) || !r.at.Before(w.End) {
					continue
				}
				n := int64(r.Credits + r.GuardCredits)
				add(subject{"installation", "-"}, n)
				add(subject{"user", r.User}, n)
				add(subject{"key", r.Key}, n)
				add(subject{"provider", r.Provider}, n)
				for _, g := range r.Groups {
					add(subject{"group", g}, n)
				}
			}
			want := map[subject]int64{}
			for _, k := range own[window] {
				want[k] = sums[k]
			}
			for k, n := range sums {
				if k.id != "" && fallback[window][k.kind] {
					want[k] = n
				}
			}
			out[window] = want
		}
		if !rebuild {
			return out, nil, nil
		}
		runs, err := s.runsSpent(ctx, db, table, queued, skip, now)
		if err != nil {
			return nil, nil, err
		}
		runs = slices.DeleteFunc(runs, func(c meterkeys.Correction) bool { return frames[c.Cell.ID].id != "" })
		more, err := s.framesSpent(ctx, db, table, frames, queued, skip)
		return out, append(runs, more...), err
	}
	cells := func(used map[string]map[subject]int64) (out []meterkeys.Cell, sums []int64) {
		for window, subjects := range used {
			for k, n := range subjects {
				out, sums = append(out, cellOf(window, k)), append(sums, n)
			}
		}
		return out, sums
	}

	// What the cells hold before the sums are taken. The records are read for this too: they name the subjects
	// that only a default covers, whose cells must be read as well or what they hold would be added again.
	early, runs, err := gather()
	if err != nil {
		return nil, err
	}
	first, _ := cells(early)
	for _, r := range runs {
		first = append(first, r.Cell)
	}
	amounts, err := s.Meter.State(ctx, first)
	if err != nil {
		return nil, err
	}
	before := map[string]int64{}
	for i, a := range amounts {
		before[first[i].Name()] = a.Settled
	}
	if err := s.grace(ctx); err != nil {
		return nil, err
	}
	used, runs, err := gather()
	if err != nil {
		return nil, err
	}
	var list []meterkeys.Correction
	last, sums := cells(used)
	for i, c := range last {
		list = append(list, meterkeys.Correction{Cell: c, Sum: sums[i], Before: before[c.Name()]})
	}
	for _, r := range runs {
		r.Before = before[r.Cell.Name()]
		list = append(list, r)
	}
	changed, written, err := s.Meter.Correct(ctx, token, rebuild, list)
	if err == nil && !written {
		err = errNotYet
	}
	return changed, err
}

func utc(t time.Time) string { return t.UTC().Format(atForm) }

// parked are the records that stopped gateways left in the cache.
func (s *Service) parked(ctx context.Context) ([]*row, error) {
	all, err := s.Meter.Parked(ctx, 0)
	if err != nil {
		return nil, err
	}
	var out []*row
	for _, record := range all {
		var p struct {
			Row json.RawMessage `json:"row"`
		}
		if json.Unmarshal([]byte(record), &p) != nil {
			continue
		}
		if r, err := s.parseRow(p.Row); err == nil {
			out = append(out, r)
		}
	}
	return out, nil
}
