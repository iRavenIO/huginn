package meter

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/iRavenIO/odin/pkg/ch"

	"github.com/iRavenIO/huginn/internal/meterkeys"
)

// spent is what one run used in one hour, or by one call, and when its first and last calls in it were.
type spent struct {
	run         string
	limit, used int64
	from, to    time.Time
}

// runsSpent reads what each run that still has its ceiling has used: in the store, without the calls in skip, and in
// the records that wait.
func (s *Service) runsSpent(ctx context.Context, db *ch.Conn, table string, queued []*row, skip []string, now time.Time) ([]meterkeys.Correction, error) {
	var list []spent
	waiting := []string{""}
	for _, r := range queued {
		if r.Run == "" || r.RunCeiling == 0 {
			continue
		}
		waiting = append(waiting, r.Run)
		list = append(list, spent{r.Run, int64(r.RunCeiling), int64(r.Credits + r.GuardCredits), r.at, r.at})
	}
	found, err := db.Query(ctx, "SELECT run, toInt64(argMax(run_ceiling, at)), "+
		"toInt64(least(sum(toUInt128(credits) + toUInt128(guard_credits)), 4503599627370496)), min(at), max(at) "+
		"FROM "+table+" FINAL WHERE tenant = ? AND run != '' AND run_ceiling > 0 AND call NOT IN (?) AND (run IN (?) OR run IN "+
		"(SELECT run FROM "+table+" WHERE tenant = ? AND run != '' AND run_ceiling > 0 AND at >= toDateTime64(?, 3, 'UTC'))) "+
		"GROUP BY run, toStartOfHour(at) SETTINGS max_execution_time = 120",
		s.Tenant, skip, waiting, s.Tenant, utc(now.Add(-meterkeys.RunLife)))
	if err != nil {
		return nil, err
	}
	for found.Next() {
		var x spent
		if err := found.Scan(&x.run, &x.limit, &x.used, &x.from, &x.to); err != nil {
			_ = found.Close()
			return nil, err
		}
		list = append(list, x)
	}
	if err := errors.Join(found.Err(), found.Close()); err != nil {
		return nil, err
	}
	return runCells(list, now), nil
}

// runCells adds up each run from its last call back to the first pause as long as the life of its ceiling. What came
// before such a pause was another ceiling of the same name.
func runCells(list []spent, now time.Time) (out []meterkeys.Correction) {
	slices.SortFunc(list, func(a, b spent) int { return cmp.Or(cmp.Compare(a.run, b.run), b.to.Compare(a.to)) })
	var run string
	var from time.Time
	over := false
	for _, x := range list {
		switch {
		case x.run != run:
			run, from = x.run, x.from
			if over = now.Sub(x.to) > meterkeys.RunLife; !over {
				out = append(out, meterkeys.Correction{Cell: meterkeys.RunCell(x.run, x.limit, x.to), Sum: x.used})
			}
			continue
		case over:
			continue
		case from.Sub(x.to) > meterkeys.RunLife:
			over = true
			continue
		}
		last := &out[len(out)-1]
		last.Sum = min(last.Sum+x.used, meterkeys.MaxAmount)
		if x.from.Before(from) {
			from = x.from
		}
	}
	return out
}
