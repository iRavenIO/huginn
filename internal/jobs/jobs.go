package jobs

// The routes of the jobs. A job's provider is asked and its end is made in run.go.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/gateway"
)

// The steps of a job's row. Each is left by one change of the row, and what a step does may be done again.
const (
	starting = "starting" // the provider may have the job; its id is not known
	polling  = "polling"  // the provider is asked how it is
	ending   = "ending"   // the end is decided; the hold is to be settled and the record sent
	settled  = "settled"  // the event is to be sent
	done     = "done"
)

const (
	// listed is how many jobs a list gives.
	listed = 100
	// startLife is how long a row may stay starting before its copy is taken to be dead.
	startLife = 10 * time.Minute
	// firstPoll is when a new job is first asked about; the wait doubles from there up to slowest.
	firstPoll = 5 * time.Second
	slowest   = 5 * time.Minute
)

// job is a row of huginn_job.
type job struct {
	id, name, model, provider, kind, upstream, state, step, resultFile, errorCode, plan, record string
	sum                                                                                         string
	owner                                                                                       owner
	polls, cancel, cost, expires, created, finished                                             int64
}

const jobColumns = "id, user, key, name, model, provider, kind, coalesce(upstream_id, ''), state, step, " +
	"coalesce(result_file, ''), coalesce(error_code, ''), plan, record, polls, cancel, cost, expires_at, created_at, " +
	"coalesce(finished_at, 0), coalesce(repeat_sum, '')"

func (s *Service) jobRows(ctx context.Context, where string, args ...any) ([]job, error) {
	found, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT " + jobColumns + " FROM huginn_job WHERE tenant_id = ? AND " + where,
		Args: append([]any{s.Tenant}, args...)})
	if err != nil {
		return nil, err
	}
	var out []job
	for found.Next() {
		var j job
		if err := found.Scan(&j.id, &j.owner.user, &j.owner.key, &j.name, &j.model, &j.provider, &j.kind, &j.upstream,
			&j.state, &j.step, &j.resultFile, &j.errorCode, &j.plan, &j.record, &j.polls, &j.cancel, &j.cost, &j.expires,
			&j.created, &j.finished, &j.sum); err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, nil
}

func (j job) answer() map[string]any {
	out := map[string]any{"id": j.id, "name": j.name, "kind": j.kind, "state": j.state, "model": j.model,
		"provider": j.provider, "credits": j.cost, "created_at": when(j.created), "expires_at": when(j.expires)}
	if j.owner.user != "" {
		out["user"] = j.owner.user
	} else {
		out["key"] = j.owner.key
	}
	for name, v := range map[string]string{"result_file": j.resultFile, "error_code": j.errorCode} {
		if v != "" {
			out[name] = v
		}
	}
	if j.finished != 0 {
		out["finished_at"] = when(j.finished)
	}
	return out
}

func (s *Service) registerJobs(rt *authz.Router) {
	const base = "/huginn/v1/jobs"
	within := authz.Rule{AllowAnonymous: true}
	rt.Handle("POST "+base, s.submit, writing)
	rt.Handle("GET "+base, s.listJobs, within)
	rt.Handle("GET "+base+"/{id}", s.getJob, within)
	rt.Handle("DELETE "+base+"/{id}", s.cancelJob, writing)
}

// submit takes a job through the steps of a call and starts it. A request that is sent again under its
// Idempotency-Key is answered with the job of the first.
func (s *Service) submit(w http.ResponseWriter, r *http.Request) error {
	me, err := ownerOf(credential.From(r.Context()))
	if err != nil {
		return err
	}
	again, err := repeatOf(r)
	if err != nil {
		return err
	}
	// What the provider has is written down also when the caller leaves.
	keep := context.WithoutCancel(r.Context())
	id, saved := ids.New(domain.PrefixJob), false
	var sum string
	var before *job
	// first looks for the job that the key already has.
	first := func() (err error) {
		if before, err = s.sentBefore(keep, me, again, sum); err == nil && before != nil {
			return errRepeat
		}
		return err
	}
	upstream, plan, err := s.Gateway.StartJob(w, r, id, func(body []byte) error {
		if again == "" {
			return nil
		}
		sum = digest(body)
		return first()
	}, func(p gateway.JobPlan) error {
		saved = true
		if err := s.save(keep, id, me, again, sum, p); err != nil {
			// Another request took the key since it was looked for.
			if again != "" && rq.IsConstraint(err) {
				return or(first(), errs.New("idempotency_conflict", map[string]any{"reason": "in_progress"}))
			}
			return err
		}
		// The row knows the hold now, so the hold may live as long as the job.
		if err := s.Gateway.KeepJob(keep, p, s.holdLife(s.Clock.Now().Add(time.Duration(s.JobDays())*24*time.Hour).UnixMilli())); err != nil {
			return errs.New("meter_unavailable")
		}
		return nil
	})
	if before != nil {
		return httpx.JSON(w, http.StatusAccepted, before.answer())
	}
	if plan == nil {
		if saved {
			_, gone := s.exec(keep, "DELETE FROM huginn_job WHERE id = ? AND tenant_id = ?", id, s.Tenant)
			return or(err, gone)
		}
		return err
	}
	if err != nil {
		rows, found := s.jobRows(keep, "id = ?", id)
		if found == nil && len(rows) == 1 {
			// The row stays starting if this fails, and is ended from there.
			s.conclude(keep, rows[0], *plan, end{state: driver.JobFailed, code: errorCode(err), cost: plan.Held, estimated: true})
		}
		return err
	}
	now := s.Clock.Now()
	if _, err := s.exec(keep, "UPDATE huginn_job SET step = ?, upstream_id = ?, next_poll_at = ?, updated_at = ? "+
		"WHERE id = ? AND tenant_id = ? AND step = ?", polling, upstream, now.Add(firstPoll).UnixMilli(), now.UnixMilli(),
		id, s.Tenant, starting); err != nil {
		return err
	}
	rows, err := s.jobRows(keep, "id = ?", id)
	if err != nil || len(rows) != 1 {
		return or(err, errs.New("internal_error"))
	}
	return httpx.JSON(w, http.StatusAccepted, rows[0].answer())
}

func errorCode(err error) string {
	if e, ok := err.(*errs.Error); ok {
		return e.Code
	}
	return "internal_error"
}

// errRepeat stops a request whose job is there already.
var errRepeat = errors.New("jobs: the request is a repeat")

// repeatOf is what is kept of a request's Idempotency-Key, empty without one. An application has keys of its own.
func repeatOf(r *http.Request) (string, error) {
	if len(r.Header.Values("Idempotency-Key")) == 0 {
		return "", nil
	}
	key := r.Header.Get("Idempotency-Key")
	if len(key) < 1 || len(key) > 128 || strings.ContainsFunc(key, func(c rune) bool { return c < '!' || c > '~' }) {
		return "", httpx.Invalid("Idempotency-Key")
	}
	var app string
	if c := credential.From(r.Context()); c.App {
		app = c.Client
	}
	return digest([]byte(app + "\n" + key)), nil
}

func digest(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// sentBefore is the job that the owner started under this key, nil when there is none.
func (s *Service) sentBefore(ctx context.Context, me owner, again, sum string) (*job, error) {
	rows, err := s.jobRows(ctx, "user = ? AND key = ? AND repeat_key = ?", me.user, me.key, again)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	if rows[0].sum != sum {
		return nil, errs.New("idempotency_conflict")
	}
	return &rows[0], nil
}

// save writes the row before the provider is asked, and again when another provider is.
func (s *Service) save(ctx context.Context, id string, me owner, again, sum string, p gateway.JobPlan) error {
	plan, err := json.Marshal(p)
	if err != nil {
		return err
	}
	now := s.Clock.Now()
	_, err = s.exec(ctx, "INSERT INTO huginn_job (id, user, key, name, model, provider, route, kind, state, hold, "+
		"hold_credits, next_poll_at, expires_at, tenant_id, created_at, updated_at, updated_by, step, plan, repeat_key, repeat_sum) "+
		"VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'queued', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, nullif(?, ''), nullif(?, '')) ON CONFLICT (id) DO UPDATE SET "+
		"model = excluded.model, provider = excluded.provider, route = excluded.route, hold = excluded.hold, "+
		"hold_credits = excluded.hold_credits, plan = excluded.plan",
		id, me.user, me.key, p.Name, p.Model, p.Provider, p.Route, p.Kind, p.Hold, p.Held, now.Add(startLife).UnixMilli(),
		now.Add(time.Duration(s.JobDays())*24*time.Hour).UnixMilli(), s.Tenant, now.UnixMilli(), now.UnixMilli(), me.id(),
		starting, string(plan), again, sum)
	return err
}

// readableJobs tells whose jobs a caller may see: its own, or with huginn.jobs.read the facts of all.
func readableJobs(c credential.Caller) (me owner, all bool, err error) {
	writes := writing.Decide(c)
	all = readsAll(c)
	if writes != nil && !all {
		return me, false, writes
	}
	me, err = ownerOf(c)
	if all {
		err = nil
	}
	return me, all, err
}

func (s *Service) listJobs(w http.ResponseWriter, r *http.Request) error {
	me, all, err := readableJobs(credential.From(r.Context()))
	if err != nil {
		return err
	}
	where, args := "user = ? AND key = ?", []any{me.user, me.key}
	if all {
		where, args = "1 = 1", nil
	}
	rows, err := s.jobRows(r.Context(), where+" ORDER BY created_at DESC, id DESC LIMIT ?", append(args, listed)...)
	if err != nil {
		return err
	}
	out := make([]map[string]any, 0, len(rows))
	for _, j := range rows {
		out = append(out, j.answer())
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"jobs": out})
}

// oneJob is the job of the address, if it is there for this caller.
func (s *Service) oneJob(r *http.Request, me owner, all bool) (job, error) {
	var rows []job
	var err error
	if id := r.PathValue("id"); ids.Valid(id, domain.PrefixJob) {
		rows, err = s.jobRows(r.Context(), "id = ?", id)
	}
	if err != nil || len(rows) == 0 || !all && rows[0].owner != me {
		return job{}, or(err, errs.New("job_not_found"))
	}
	return rows[0], nil
}

func (s *Service) getJob(w http.ResponseWriter, r *http.Request) error {
	me, all, err := readableJobs(credential.From(r.Context()))
	if err != nil {
		return err
	}
	j, err := s.oneJob(r, me, all)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, j.answer())
}

// cancelJob asks for the end of the caller's own job. The provider is told by the copy that asks it next; a
// job it does not cancel goes on and is counted.
func (s *Service) cancelJob(w http.ResponseWriter, r *http.Request) error {
	me, err := ownerOf(credential.From(r.Context()))
	if err != nil {
		return err
	}
	j, err := s.oneJob(r, me, false)
	if err != nil {
		return err
	}
	if _, err := s.exec(r.Context(), "UPDATE huginn_job SET cancel = 1, next_poll_at = ? WHERE id = ? AND tenant_id = ? "+
		"AND cancel = 0 AND step IN (?, ?)", s.Clock.Now().UnixMilli(), j.id, s.Tenant, starting, polling); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// cancelAll asks for the end of the jobs of an owner that is gone. column is of huginn_file.
func (s *Service) cancelAll(ctx context.Context, column, id string) error {
	if column == "owner_user" {
		column = "user"
	} else {
		column = "key"
	}
	_, err := s.exec(ctx, "UPDATE huginn_job SET cancel = 1, next_poll_at = ? WHERE tenant_id = ? AND "+column+" = ? "+
		"AND cancel = 0 AND step IN (?, ?)", s.Clock.Now().UnixMilli(), s.Tenant, id, starting, polling)
	return err
}

// forgetJobs removes the rows of jobs that ended longer ago than a file is kept.
func (s *Service) forgetJobs(ctx context.Context) error {
	_, err := s.exec(ctx, "DELETE FROM huginn_job WHERE tenant_id = ? AND step = ? AND finished_at <= ?", s.Tenant, done,
		s.Clock.Now().Add(-time.Duration(s.KeepDays())*24*time.Hour).UnixMilli())
	return err
}
