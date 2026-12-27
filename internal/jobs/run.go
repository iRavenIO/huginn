package jobs

// What moves a job on: the questions to its provider, its result and its end. A row is claimed before it is
// worked on, so that one copy does it; every step may be done again by another copy after a fault.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"

	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/gateway"
	"github.com/iRavenIO/huginn/internal/meterkeys"
)

const (
	// claimLife is how long a claimed row is left alone; fetchTime, shorter, bounds the longest work on it.
	claimLife = 30 * time.Minute
	fetchTime = 20 * time.Minute
	// due is how many rows one turn takes, atOnce how many are worked on at a time.
	due    = 100
	atOnce = 8
	// maxLine is the longest line of a result that is read for its usage.
	maxLine  = 16 << 20
	finished = "odin.huginn.job.finished"
)

// Tick works on every job that is due, and returns when that is done.
func (s *Service) Tick(ctx context.Context) error {
	var work sync.WaitGroup
	defer work.Wait()
	return s.take(ctx, make(chan struct{}, atOnce), &work)
}

// take claims the rows that are due and works on them, each in its turn of slots.
func (s *Service) take(ctx context.Context, slots chan struct{}, work *sync.WaitGroup) error {
	now := s.Clock.Now().UnixMilli()
	rows, err := s.jobRows(ctx, "step <> ? AND next_poll_at <= ? AND claim <= ? ORDER BY next_poll_at LIMIT ?", done, now, now, due)
	if err != nil {
		return err
	}
	for _, j := range rows {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		j, mine, err := s.claim(ctx, j.id)
		if err != nil || !mine {
			<-slots
			if err != nil {
				return err
			}
			continue
		}
		work.Go(func() {
			defer func() { <-slots }()
			s.advance(ctx, j)
		})
	}
	return nil
}

// claim takes a row that is still due, and reads it as it is then.
func (s *Service) claim(ctx context.Context, id string) (job, bool, error) {
	now := s.Clock.Now()
	n, err := s.exec(ctx, "UPDATE huginn_job SET claim = ? WHERE id = ? AND tenant_id = ? AND step <> ? AND next_poll_at <= ? "+
		"AND claim <= ?", now.Add(claimLife).UnixMilli(), id, s.Tenant, done, now.UnixMilli(), now.UnixMilli())
	if err != nil || n != 1 {
		return job{}, false, err
	}
	rows, err := s.jobRows(ctx, "id = ?", id)
	if err != nil || len(rows) != 1 {
		return job{}, false, err
	}
	return rows[0], true, nil
}

func (s *Service) advance(ctx context.Context, j job) {
	var plan gateway.JobPlan
	if err := json.Unmarshal([]byte(j.plan), &plan); err != nil {
		logx.Event(ctx, "job.unreadable", logx.ID(j.id))
		return
	}
	switch j.step {
	case starting:
		// The copy that started it is gone, so it may run. It is never started again.
		s.conclude(ctx, j, plan, end{state: driver.JobFailed, code: "upstream_timeout", cost: plan.Held, estimated: true})
	case polling:
		s.poll(ctx, j, plan)
	default:
		s.finish(ctx, j, plan)
	}
}

// poll asks the provider once.
func (s *Service) poll(ctx context.Context, j job, plan gateway.JobPlan) {
	expired := s.Clock.Now().UnixMilli() >= j.expires
	// What may have run is counted by what was held.
	held := end{state: driver.JobFailed, cost: plan.Held, estimated: true}
	said, err := s.Gateway.AskJob(ctx, plan, j.upstream)
	switch {
	case errors.Is(err, gateway.ErrProviderGone):
		held.code = "provider_removed"
		s.conclude(ctx, j, plan, held)
	case errors.Is(err, gateway.ErrJobGone):
		held.code = "upstream_error"
		if j.cancel != 0 {
			held.state = driver.JobCancelled
		}
		s.conclude(ctx, j, plan, held)
	case err != nil && expired:
		held.state = driver.JobExpired
		s.conclude(ctx, j, plan, held)
	case err != nil:
		s.later(ctx, j, j.state, j.cancel)
	case said.State != driver.JobQueued && said.State != driver.JobRunning:
		s.end(ctx, j, plan, said, expired)
	case expired:
		held.state = driver.JobExpired
		// A job that still waits and takes the cancel has done no work.
		if taken, _ := s.Gateway.CancelJob(ctx, plan, j.upstream, said.State); taken && said.State == driver.JobQueued {
			held.cost, held.estimated = 0, false
		}
		s.conclude(ctx, j, plan, held)
	default:
		cancel := j.cancel
		if cancel == 1 {
			if taken, _ := s.Gateway.CancelJob(ctx, plan, j.upstream, said.State); taken {
				cancel = 2
			}
		}
		s.later(ctx, j, said.State, cancel)
	}
}

// later puts the row back for another turn. A cancel that was asked meanwhile is not put off.
func (s *Service) later(ctx context.Context, j job, state string, cancel int64) {
	wait := min(firstPoll<<min(j.polls+1, 10), slowest)
	now := s.Clock.Now()
	if _, err := s.exec(ctx, "UPDATE huginn_job SET state = ?, polls = polls + 1, claim = 0, "+
		"next_poll_at = CASE WHEN cancel <> ? THEN next_poll_at ELSE ? END, cancel = max(cancel, ?), updated_at = ? "+
		"WHERE id = ? AND tenant_id = ?", state, j.cancel, now.Add(wait).UnixMilli(), cancel, now.UnixMilli(), j.id, s.Tenant); err != nil {
		logx.Event(ctx, "job.not_written", logx.ID(j.id))
	}
}

// end is how a job ended and what it costs.
type end struct {
	state, code, file string
	cost              int64
	// estimated says that the cost is what was held.
	estimated bool
	usage     driver.Usage
}

// The faults of a result that end a job as failed.
var (
	errResultLarge   = errors.New("jobs: the result is too large")
	errResultBlocked = errors.New("jobs: a guard holds the result back")
)

// end stores what an ended job gave and prices it.
func (s *Service) end(ctx context.Context, j job, plan gateway.JobPlan, said driver.JobStatus, expired bool) {
	e := end{state: said.State}
	if e.state == driver.JobFailed {
		e.code = "upstream_error"
	}
	var lines tally
	if said.ResultURL != "" {
		lines.plan, lines.read = plan, said.UsageInResult
		var err error
		e.file, err = s.fetch(ctx, j, plan, said.ResultURL, &lines)
		switch {
		case errors.Is(err, errResultBlocked):
			e.state, e.code = driver.JobFailed, "guard_refused"
		case errors.Is(err, errResultLarge):
			e.state, e.code, lines.lost = driver.JobFailed, "result_too_large", true
		case errors.Is(err, gateway.ErrProviderGone):
			e.state, e.code, lines.lost = driver.JobFailed, "provider_removed", true
		case err != nil && !expired:
			// The work has ended, but the job has not while its result is not here.
			logx.Event(ctx, "job.result_waits", logx.ID(j.id))
			s.later(ctx, j, driver.JobRunning, j.cancel)
			return
		case err != nil:
			e.state, e.code, lines.lost = driver.JobFailed, "upstream_error", true
		}
	}
	e.price(plan, said, lines)
	s.conclude(ctx, j, plan, e)
}

// price sets the cost: what the provider tells of the usage, nothing where it documents no charge, and else
// what was held.
func (e *end) price(plan gateway.JobPlan, said driver.JobStatus, lines tally) {
	ok := false
	switch {
	case said.Usage != nil:
		e.usage = *said.Usage
		e.cost, ok = gateway.JobCost(plan, e.usage)
	case said.UsageInResult && said.ResultURL != "":
		e.usage, e.cost, ok = lines.usage, lines.cost, !lines.lost
	case said.Unbilled:
		ok = true
	}
	if !ok {
		e.cost, e.estimated = plan.Held, true
	}
}

// tally reads the usage of a result line by line, as it passes.
type tally struct {
	gateway    *gateway.Gateway
	plan       gateway.JobPlan
	read, lost bool
	line       []byte
	usage      driver.Usage
	cost       int64
}

func (t *tally) Write(p []byte) (int, error) {
	for rest := p; t.read && !t.lost && len(rest) > 0; {
		i := bytes.IndexByte(rest, '\n')
		if i < 0 {
			t.line = append(t.line, rest...)
			t.lost = len(t.line) > maxLine
			break
		}
		t.line = append(t.line, rest[:i]...)
		t.count()
		rest = rest[i+1:]
	}
	return len(p), nil
}

// count prices the line read so far, each by itself as the provider counts it.
func (t *tally) count() {
	line := bytes.TrimSpace(t.line)
	t.line = t.line[:0]
	if len(line) == 0 || t.lost {
		return
	}
	u, ok := t.gateway.JobLine(t.plan, line)
	if !ok {
		t.lost = true
		return
	}
	if u == (driver.Usage{}) {
		return
	}
	cost, ok := gateway.JobCost(t.plan, u)
	if !ok || cost > meterkeys.MaxAmount-t.cost {
		t.lost = true
		return
	}
	t.cost += cost
	t.usage.InputToken += u.InputToken
	t.usage.CachedInputToken += u.CachedInputToken
	t.usage.CacheWriteToken += u.CacheWriteToken
	t.usage.OutputToken += u.OutputToken
	t.usage.ReasoningToken += u.ReasoningToken
}

// capped counts what is read and fails past the limit.
type capped struct {
	r       io.Reader
	n, most int64
	// failed is the fault of the source, which the store's own error would hide.
	failed error
}

func (c *capped) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	if c.n > c.most {
		c.failed = errResultLarge
		return 0, errResultLarge
	}
	if err != nil && err != io.EOF {
		c.failed = err
	}
	return n, err
}

// fetch streams a result into a file of the job's owner and answers its id. It keeps none for an owner that is
// gone, nor what a guard holds back; the usage is read all the same.
func (s *Service) fetch(ctx context.Context, j job, plan gateway.JobPlan, address string, lines *tally) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, fetchTime)
	defer cancel()
	body, contentType, err := s.Gateway.JobResult(ctx, plan, address)
	if err != nil {
		return "", err
	}
	defer body.Close()
	lines.gateway = s.Gateway
	source := &capped{r: io.TeeReader(body, lines), most: s.MaxResultMB() << 20}
	_, gone, err := s.Cache.Get(ctx, goneKey(j.owner.id()))
	if err != nil {
		return "", err
	}
	blocked := s.Gateway.ResultBlocked(plan)
	var file string
	if gone || blocked {
		_, err = io.Copy(io.Discard, source)
	} else {
		file, err = s.keepResult(ctx, j, contentType, source)
	}
	lines.count() // the last line may have no end
	switch {
	case source.failed != nil:
		return "", source.failed
	case err != nil:
		return "", err
	case blocked:
		return "", errResultBlocked
	}
	return file, nil
}

// keepResult makes the file of a result. Its names come from the job's id, so that doing it again writes over
// the same. It counts in the owner's total and is never refused for it: the work is paid.
func (s *Service) keepResult(ctx context.Context, j job, contentType string, source *capped) (string, error) {
	store, err := s.Objects(ctx)
	if err != nil {
		return "", err
	}
	id := domain.PrefixFile + strings.TrimPrefix(j.id, domain.PrefixJob)
	if !ids.Valid(id, domain.PrefixFile) {
		return "", errors.New("jobs: no id for the result")
	}
	kind, _, _ := strings.Cut(strings.ToLower(contentType), ";")
	if kind = strings.TrimSpace(kind); !mediaType.MatchString(kind) {
		kind = "application/octet-stream"
	}
	f := file{id: id, owner: j.owner, mediaType: kind}
	f.object = f.filesPrefix() + id
	if err := store.Put(ctx, f.object, kind, source); err != nil {
		return "", err
	}
	now := s.Clock.Now()
	_, err = s.exec(ctx, "INSERT INTO huginn_file (id, owner_user, owner_key, purpose, media_type, bytes, state, expires_at, "+
		"tenant_id, created_at, updated_at, updated_by, object) VALUES (?, ?, ?, 'job_result', ?, ?, 'ready', ?, ?, ?, ?, ?, ?) "+
		"ON CONFLICT (id) DO UPDATE SET media_type = excluded.media_type, bytes = excluded.bytes, object = excluded.object",
		id, j.owner.user, j.owner.key, kind, source.n, now.Add(time.Duration(s.KeepDays())*24*time.Hour).UnixMilli(), s.Tenant,
		now.UnixMilli(), now.UnixMilli(), j.owner.id(), f.object)
	if err != nil {
		return "", err
	}
	// An owner deleted meanwhile keeps nothing; the job ends without a file.
	if err := s.keptOfGone(ctx, f); err != nil {
		if errorCode(err) == "file_not_found" {
			return "", nil
		}
		return "", err
	}
	return id, nil
}

// conclude writes the end of a job down, once, and goes on to finish it.
func (s *Service) conclude(ctx context.Context, j job, plan gateway.JobPlan, e end) {
	now := s.Clock.Now()
	row := plan.Record
	status, code := "ok", e.code
	if e.state != driver.JobSucceeded {
		status, code = "error", or2(code, e.state)
	}
	estimated := 0
	if e.estimated {
		estimated = 1
	}
	for name, v := range map[string]any{"status": status, "error_code": code, "estimated": estimated, "credits": e.cost,
		"duration_ms": now.UnixMilli() - j.created, "input_token": e.usage.InputToken,
		"cached_input_token": e.usage.CachedInputToken, "cache_write_token": e.usage.CacheWriteToken,
		"output_token": e.usage.OutputToken, "reasoning_token": e.usage.ReasoningToken, "video_second": e.usage.VideoSecond} {
		row[name] = v
	}
	record, err := json.Marshal(row)
	if err != nil {
		logx.Event(ctx, "job.unreadable", logx.ID(j.id))
		return
	}
	n, err := s.exec(ctx, "UPDATE huginn_job SET step = ?, state = ?, error_code = ?, result_file = nullif(?, ''), cost = ?, "+
		"record = ?, finished_at = ?, next_poll_at = ?, claim = ?, polls = 0, updated_at = ? "+
		"WHERE id = ? AND tenant_id = ? AND step IN (?, ?)", ending, e.state, e.code, e.file, e.cost, string(record),
		now.UnixMilli(), now.UnixMilli(), now.Add(claimLife).UnixMilli(), now.UnixMilli(), j.id, s.Tenant, starting, polling)
	if err != nil || n != 1 {
		if err != nil {
			logx.Event(ctx, "job.not_written", logx.ID(j.id))
		}
		return
	}
	j.step, j.state, j.cost, j.record, j.polls = ending, e.state, e.cost, string(record), 0
	s.finish(ctx, j, plan)
}

func or2(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// finish settles the hold, sends the record and tells that the job ended.
func (s *Service) finish(ctx context.Context, j job, plan gateway.JobPlan) {
	if j.step == ending {
		var row map[string]any
		err := json.Unmarshal([]byte(j.record), &row)
		if err == nil {
			err = s.Gateway.SettleJob(ctx, plan, j.cost)
		}
		if err == nil {
			err = s.Gateway.RecordJob(ctx, plan, row)
		}
		if err == nil {
			_, err = s.exec(ctx, "UPDATE huginn_job SET step = ? WHERE id = ? AND tenant_id = ? AND step = ?",
				settled, j.id, s.Tenant, ending)
		}
		if err != nil {
			s.wait(ctx, j)
			return
		}
	}
	err := s.Gateway.Queue.Publish(ctx, finished, plan.Actor, map[string]any{"job": j.id, "state": j.state})
	if err == nil {
		_, err = s.exec(ctx, "UPDATE huginn_job SET step = ?, claim = 0 WHERE id = ? AND tenant_id = ?", done, j.id, s.Tenant)
	}
	if err != nil {
		s.wait(ctx, j)
	}
}

// wait puts a step that could not be done back.
func (s *Service) wait(ctx context.Context, j job) {
	logx.Event(ctx, "job.end_waits", logx.ID(j.id))
	s.later(ctx, j, j.state, j.cancel)
}

// Renew keeps the holds of the jobs that live, and makes again those that the cache lost. A job whose end is
// decided is left alone: its hold may be settled already.
func (s *Service) Renew(ctx context.Context) error {
	rows, err := s.jobRows(ctx, "step IN (?, ?)", starting, polling)
	if err != nil {
		return err
	}
	for _, j := range rows {
		var plan gateway.JobPlan
		if err := json.Unmarshal([]byte(j.plan), &plan); err != nil {
			continue
		}
		// A hold that could not be kept is counted all the same when the job is settled.
		if err := s.Gateway.KeepJob(ctx, plan, s.holdLife(j.expires)); err != nil {
			logx.Event(ctx, "job.hold_not_kept", logx.ID(j.id))
		}
	}
	return nil
}

// holdLife is how long a job's hold is kept from now: past the job's own end, by a day in which any copy that
// comes back settles it.
func (s *Service) holdLife(expires int64) time.Duration {
	return max(time.UnixMilli(expires).Sub(s.Clock.Now()), 0) + 24*time.Hour
}

// Run moves the jobs on, keeps their holds and sweeps, until ctx ends.
func (s *Service) Run(ctx context.Context) {
	var work sync.WaitGroup
	defer work.Wait()
	slots := make(chan struct{}, atOnce)
	every := func(d time.Duration, name logx.Word, do func(context.Context) error) {
		work.Go(func() {
			tick := time.NewTicker(d)
			defer tick.Stop()
			for {
				if err := do(ctx); err != nil && ctx.Err() == nil {
					logx.Event(ctx, name, logx.ErrorKind("store"))
				}
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
				}
			}
		})
	}
	every(sweepEvery, "files.sweep_failed", s.Sweep)
	every(meterkeys.RenewEvery, "jobs.renew_failed", s.Renew)
	every(time.Second, "jobs.turn_failed", func(ctx context.Context) error { return s.take(ctx, slots, &work) })
	<-ctx.Done()
}
