package meter

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/ch"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/rq"

	"github.com/iRavenIO/huginn/internal/meterkeys"
)

const (
	frameRight = "huginn.ceiling.run"
	// maxOnly is how many patterns a frame can have.
	maxOnly = 32
	// seenEvery is how exact the time of the last call of a run is.
	seenEvery = time.Hour
	framePage = 500
)

var (
	// ofHeimdall is the id of a run as Heimdall takes it.
	ofHeimdall = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	onlyForm   = regexp.MustCompile(`^[A-Za-z0-9._:@*-]{1,128}/[A-Za-z0-9._:/@*-]{1,128}$`)
)

// frame is a row: what the service that began a run has fixed for it.
type frame struct {
	id      string // of the counter of the run
	Service string
	Run     string
	meterkeys.Frame
	Made, Last time.Time
}

// Frames is the table of the frames.
type Frames struct {
	DB     *rq.DB
	Tenant string

	table string // a seam for tests; empty is the real one

	mu   sync.Mutex
	seen map[string]time.Time // when this copy last wrote the last call of a run
}

func (f *Frames) name() string { return or(f.table, "huginn_run_frame") }

func (f *Frames) read(ctx context.Context, level rq.Level, where string, args ...any) ([]frame, error) {
	rows, err := f.DB.Query(ctx, level, rq.Stmt{SQL: "SELECT id, service, run, credits, only_routes, created_at, last_call_at FROM " + f.name() +
		" WHERE tenant_id = ? AND " + where, Args: append([]any{f.Tenant}, args...)})
	if err != nil {
		return nil, err
	}
	var out []frame
	for rows.Next() {
		var x frame
		var only string
		var made, last int64
		if err := rows.Scan(&x.id, &x.Service, &x.Run, &x.Credits, &only, &made, &last); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(only), &x.Only); err != nil {
			return nil, err
		}
		x.Made, x.Last = time.UnixMilli(made), time.UnixMilli(last)
		out = append(out, x)
	}
	return out, nil
}

// add keeps the first frame of a run, and gives the one that holds.
func (f *Frames) add(ctx context.Context, x frame, by string, now time.Time) (holds frame, made bool, err error) {
	only, err := json.Marshal(x.Only)
	if err != nil {
		return frame{}, false, err
	}
	done, err := f.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO " + f.name() + " (id, service, run, credits, only_routes, made_by, tenant_id, created_at, last_call_at) " +
		"VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (id) DO NOTHING",
		Args: []any{x.id, x.Service, x.Run, x.Credits, string(only), by, f.Tenant, now.UnixMilli(), now.UnixMilli()}})
	if err != nil {
		return frame{}, false, err
	}
	found, err := f.read(ctx, rq.Strong, "id = ?", x.id)
	if err != nil {
		return frame{}, false, err
	}
	if len(found) == 0 {
		return frame{}, false, errors.New("meter: a frame is gone")
	}
	return found[0], len(done) > 0 && done[0].RowsAffected > 0, nil
}

// called writes that these runs had a call, for each one at most once in seenEvery.
func (f *Frames) called(ctx context.Context, ids []string, now time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	var late []any
	for _, id := range ids {
		if now.Sub(f.seen[id]) >= seenEvery && !slices.Contains(late, any(id)) {
			late = append(late, id)
		}
	}
	if len(late) == 0 {
		return nil
	}
	_, err := f.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE " + f.name() + " SET last_call_at = ? WHERE tenant_id = ? AND last_call_at <= ? AND id IN (?" +
		strings.Repeat(", ?", len(late)-1) + ")", Args: append([]any{now.UnixMilli(), f.Tenant, now.Add(-seenEvery).UnixMilli()}, late...)})
	if err != nil {
		return err
	}
	if f.seen == nil {
		f.seen = map[string]time.Time{}
	}
	for id, at := range f.seen {
		if now.Sub(at) >= seenEvery {
			delete(f.seen, id)
		}
	}
	for _, id := range late {
		f.seen[id.(string)] = now
	}
	return nil
}

// publishFrames gives every frame to the cache, and gives those with a ceiling.
func (s *Service) publishFrames(ctx context.Context) (map[string]frame, error) {
	out := map[string]frame{}
	if s.Frames == nil {
		return out, nil
	}
	for after := ""; ; {
		list, err := s.Frames.read(ctx, rq.Strong, "id > ? ORDER BY id LIMIT ?", after, framePage)
		if err != nil || len(list) == 0 {
			return out, err
		}
		for _, x := range list {
			if err := s.Meter.SetFrame(ctx, x.id, x.Frame); err != nil {
				return nil, err
			}
			out[x.id], after = x, x.id
		}
	}
}

// endFrames removes the frames of runs that made no call for FrameLife. The cache goes first: a row that is left is found
// again, and a run so old has no credential any more.
func (s *Service) endFrames(ctx context.Context) error {
	if s.Frames == nil {
		return nil
	}
	before := s.Clock.Now().Add(-meterkeys.FrameLife).UnixMilli()
	for {
		list, err := s.Frames.read(ctx, rq.Strong, "last_call_at < ? ORDER BY last_call_at LIMIT ?", before, framePage)
		if err != nil || len(list) == 0 {
			return err
		}
		for _, x := range list {
			if err := s.Meter.DropFrame(ctx, x.id); err != nil {
				return err
			}
			if _, err := s.Frames.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM " + s.Frames.name() + " WHERE id = ? AND last_call_at < ?", Args: []any{x.id, before}}); err != nil {
				return err
			}
		}
	}
}

// framesSpent reads what each run with a frame that has a ceiling has used: in the store, without the calls in skip, and in
// the records that wait.
func (s *Service) framesSpent(ctx context.Context, db *ch.Conn, table string, frames map[string]frame, queued []*row, skip []string) ([]meterkeys.Correction, error) {
	sums, last := map[string]int64{}, map[string]time.Time{}
	add := func(run string, n int64, at time.Time) {
		sums[run] = min(sums[run]+n, meterkeys.MaxAmount)
		if at.After(last[run]) {
			last[run] = at
		}
	}
	var capped []string
	for id, x := range frames {
		if x.Credits > 0 {
			capped = append(capped, id)
		}
	}
	for _, r := range queued {
		if frames[r.Run].Credits > 0 {
			add(r.Run, int64(r.Credits+r.GuardCredits), r.at)
		}
	}
	for part := range slices.Chunk(capped, framePage) {
		found, err := db.Query(ctx, "SELECT run, toInt64(least(sum(toUInt128(credits) + toUInt128(guard_credits)), 4503599627370496)), max(at) FROM "+table+
			" FINAL WHERE tenant = ? AND run IN (?) AND call NOT IN (?) GROUP BY run SETTINGS max_execution_time = 120", s.Tenant, part, skip)
		if err != nil {
			return nil, err
		}
		for found.Next() {
			var run string
			var n int64
			var at time.Time
			if err := found.Scan(&run, &n, &at); err != nil {
				_ = found.Close()
				return nil, err
			}
			add(run, n, at)
		}
		if err := errors.Join(found.Err(), found.Close()); err != nil {
			return nil, err
		}
	}
	var out []meterkeys.Correction
	for run, n := range sums {
		out = append(out, meterkeys.Correction{Cell: meterkeys.FrameCell(run, frames[run].Credits, last[run]), Sum: n})
	}
	return out, nil
}

// frameView is a frame as the routes answer it. Without a ceiling its credits are null.
type frameView struct {
	Run       string    `json:"run"`
	Service   string    `json:"service"`
	Credits   *int64    `json:"credits"`
	Only      []string  `json:"only"`
	CreatedAt time.Time `json:"created_at"`
}

func (x frame) view() frameView {
	v := frameView{Run: x.Run, Service: x.Service, Only: append([]string{}, x.Only...), CreatedAt: x.Made.UTC()}
	if x.Credits > 0 {
		v.Credits = &x.Credits
	}
	return v
}

func smallStore(err error) error {
	return errors.Join(errs.New("store_unavailable", map[string]any{"store": "small"}), err)
}

type frameBody struct {
	Credits *int64          `json:"credits"`
	Calls   json.RawMessage `json:"calls"`
	Need    json.RawMessage `json:"need"`
	Only    []string        `json:"only"`
}

// putFrame fixes the frame of a run. The first one holds. It is for the service that began the run: its key client and the
// id of the run name the run together, as in the credential of the run.
func (s *Service) putFrame(w http.ResponseWriter, r *http.Request) error {
	run := r.PathValue("run")
	var in frameBody
	if err := httpx.Decode(r, &in, maxBody); err != nil {
		return err
	}
	caller := credential.From(r.Context())
	if caller.Kind != credential.Key || caller.Client == "" {
		return errs.New("forbidden", map[string]any{"reason": "no_key_client"})
	}
	// A bound that is not kept is never taken.
	switch {
	case !ofHeimdall.MatchString(run):
		return httpx.Invalid("run")
	case in.Calls != nil:
		return httpx.Invalid("calls")
	case in.Need != nil:
		return httpx.Invalid("need")
	case in.Credits != nil && (*in.Credits < 1 || *in.Credits > meterkeys.MaxAmount):
		return httpx.Invalid("credits")
	case len(in.Only) > maxOnly || slices.ContainsFunc(in.Only, func(p string) bool { return !onlyForm.MatchString(p) }):
		return httpx.Invalid("only")
	}
	want := frame{id: meterkeys.RunID(meterkeys.OfService(caller.Client, run)), Service: caller.Client, Run: run}
	want.Only = append([]string{}, in.Only...)
	slices.Sort(want.Only)
	want.Only = slices.Compact(want.Only)
	if in.Credits != nil {
		want.Credits = *in.Credits
	}
	holds, made, err := s.fix(r.Context(), want, cmp.Or(caller.Key, caller.Client))
	if err != nil {
		return err
	}
	// The same request again brings it here too, so nobody starts a run whose frame the gateways do not know.
	if err := s.Meter.SetFrame(r.Context(), holds.id, holds.Frame); err != nil {
		return errors.Join(errs.New("meter_unavailable"), err)
	}
	status := http.StatusOK
	if made {
		status = http.StatusCreated
	}
	return httpx.JSON(w, status, holds.view())
}

// fix keeps the frame of a run that has none. A frame that is there already is only compared, and the ledger knows it.
func (s *Service) fix(ctx context.Context, want frame, by string) (holds frame, made bool, err error) {
	same := func() error {
		if holds.Credits != want.Credits || !slices.Equal(holds.Only, want.Only) {
			return errs.New("frame_fixed")
		}
		return nil
	}
	found, err := s.Frames.read(ctx, rq.Strong, "id = ?", want.id)
	if err != nil {
		return frame{}, false, smallStore(err)
	}
	if len(found) > 0 {
		holds = found[0]
		return holds, false, same()
	}
	err = s.Ledger.Fixed(ctx, want.told(), func() error {
		var err error
		if holds, made, err = s.Frames.add(ctx, want, by, s.Clock.Now()); err != nil {
			return smallStore(err)
		}
		return same()
	})
	return holds, made, err
}

// spentOn is what the calls of a run to one model cost.
type spentOn struct {
	ID      string `json:"id"`
	Credits int64  `json:"credits"`
	Calls   int64  `json:"calls"`
	tokens  int64
}

// getFrame tells the frame of a run, what is spent and what is held. It is for a caller with the right and for the user for
// whom the run has made a call.
func (s *Service) getFrame(w http.ResponseWriter, r *http.Request) error {
	q := r.URL.Query()
	for name, v := range q {
		if name != "service" || len(v) != 1 {
			return httpx.Invalid(name)
		}
	}
	ctx, caller, run := r.Context(), credential.From(r.Context()), r.PathValue("run")
	if !ofHeimdall.MatchString(run) {
		return errs.New("not_found")
	}
	holder := authz.Rule{Permission: frameRight}.Decide(caller) == nil
	service := q.Get("service")
	if service == "" && holder && caller.Kind == credential.Key {
		service = caller.Client
	}
	list, err := s.Frames.read(ctx, rq.Weak, "run = ? AND (? = '' OR service = ?) ORDER BY service", run, service, service)
	if err != nil {
		return smallStore(err)
	}
	var by map[string][]spentOn
	if len(list) > 0 {
		var mine map[string]bool
		by, mine, err = s.spentByModel(ctx, list, caller.User)
		if err != nil && !holder {
			return traceDown(err)
		}
		if err != nil {
			logx.Event(ctx, "meter.spending_not_read", logx.ErrorKind("trace_store"))
			by = nil
		}
		if !holder {
			list = slices.DeleteFunc(list, func(x frame) bool { return !mine[x.id] })
		}
	}
	switch {
	case len(list) == 0:
		return errs.New("not_found")
	case len(list) > 1: // two services have a run of this name
		return httpx.Invalid("service")
	}
	x := list[0]
	out := struct {
		frameView
		Spent       *int64    `json:"spent_credits"`
		Held        *int64    `json:"held_credits"`
		Calls       *int64    `json:"calls"`
		ByModel     []spentOn `json:"by_model"`
		Unavailable string    `json:"unavailable,omitempty"`
	}{frameView: x.view()}
	if by == nil {
		out.Unavailable = "trace_store"
	} else {
		var calls, spent int64
		for _, m := range by[x.id] {
			calls, spent = calls+m.Calls, spent+m.Credits
		}
		out.Calls, out.Spent, out.ByModel = &calls, &spent, append([]spentOn{}, by[x.id]...)
	}
	if x.Credits > 0 {
		now, err := s.Meter.State(ctx, []meterkeys.Cell{meterkeys.FrameCell(x.id, x.Credits, s.Clock.Now())})
		if err != nil || len(now) != 1 {
			return errors.Join(errs.New("meter_unavailable"), err)
		}
		// The counter is ahead of the records.
		out.Spent, out.Held = &now[0].Settled, &now[0].Held
	}
	return httpx.JSON(w, http.StatusOK, out)
}

// spentByModel reads the records of these runs, and which of them have one of the user.
func (s *Service) spentByModel(ctx context.Context, list []frame, user string) (map[string][]spentOn, map[string]bool, error) {
	db, err := s.Trace(ctx)
	if err != nil {
		return nil, nil, err
	}
	table, err := s.checkedTable()
	if err != nil {
		return nil, nil, err
	}
	var ids []string
	for _, x := range list {
		ids = append(ids, x.id)
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	found, err := db.Query(ctx, "SELECT run, model, toInt64(sum(credits + guard_credits)) AS c, toInt64(countIf(status != 'refused')), toInt64(countIf(user = ?)), toInt64(sum(input_token + cached_input_token + cache_write_token + output_token)) FROM "+
		table+" FINAL WHERE tenant = ? AND run IN (?) GROUP BY run, model ORDER BY c DESC, model SETTINGS max_execution_time = 15", user, s.Tenant, ids)
	if err != nil {
		return nil, nil, err
	}
	by, mine := map[string][]spentOn{}, map[string]bool{}
	for found.Next() {
		var run string
		var m spentOn
		var own int64
		if err := found.Scan(&run, &m.ID, &m.Credits, &m.Calls, &own, &m.tokens); err != nil {
			_ = found.Close()
			return nil, nil, err
		}
		mine[run] = mine[run] || user != "" && own > 0
		if m.ID != "" { // a call that was refused before its model was chosen
			by[run] = append(by[run], m)
		}
	}
	return by, mine, errors.Join(found.Err(), found.Close())
}
