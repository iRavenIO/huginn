package meter

import (
	"context"
	"strings"
	"time"

	"github.com/iRavenIO/odin/pkg/rq"

	"github.com/iRavenIO/huginn/internal/ledger"
)

// quiet is how long a run makes no call until the ledger is told what it used: without a token of its user a run gets no new
// credential for longer. A run that goes on after it is told of once more.
const quiet = 24 * time.Hour

func (x frame) told() ledger.Run {
	return ledger.Run{ID: x.id, Service: x.Service, Name: x.Run, Credits: x.Credits, Only: x.Only}
}

// tellReached tells the ledger, once for each run, that its ceiling has refused a call.
func (s *Service) tellReached(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	args := []any{}
	for _, id := range ids {
		args = append(args, id)
	}
	list, err := s.Frames.read(ctx, rq.Strong, "reached_at = 0 AND id IN (?"+strings.Repeat(", ?", len(ids)-1)+")", args...)
	if err != nil {
		return err
	}
	for _, x := range list {
		s.Ledger.Reached(ctx, x.told())
		if err := s.Frames.mark(ctx, "reached_at", x.id, s.Clock.Now()); err != nil {
			return err
		}
	}
	return nil
}

// tellUsed tells the ledger what each run has used that is over. The row is marked after that, so a stop in between tells of the
// same run again, under the same id.
func (s *Service) tellUsed(ctx context.Context) error {
	if s.Frames == nil || s.Ledger.Teller == nil {
		return nil
	}
	before := s.Clock.Now().Add(-quiet).UnixMilli()
	for {
		list, err := s.Frames.read(ctx, rq.Strong, "used_at < last_call_at AND last_call_at < ? ORDER BY last_call_at LIMIT ?", before, framePage)
		if err != nil || len(list) == 0 {
			return err
		}
		by, _, err := s.spentByModel(ctx, list, "")
		if err != nil {
			return err
		}
		for _, x := range list {
			var used []ledger.Used
			for _, m := range by[x.id] {
				used = append(used, ledger.Used{Model: m.ID, Calls: m.Calls, Tokens: m.tokens, Credits: m.Credits})
			}
			s.Ledger.Spent(ctx, x.told(), x.Last, used)
			if err := s.Frames.mark(ctx, "used_at", x.id, x.Last); err != nil {
				return err
			}
		}
	}
}

// mark writes what the ledger was told of a run.
func (f *Frames) mark(ctx context.Context, column, id string, at time.Time) error {
	_, err := f.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE " + f.name() + " SET " + column + " = ? WHERE id = ?", Args: []any{at.UnixMilli(), id}})
	return err
}
