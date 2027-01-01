package gateway

import (
	"cmp"
	"context"
	"slices"
	"strconv"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/logx"

	"github.com/iRavenIO/huginn/internal/meterkeys"
)

const runCeiling = "huginn.ceiling.run"

// ofRun finds the ceiling of the run that the tag names, and makes it when the header gives an amount and there is
// none. A run is that of the user, or of a key that names none, so no other caller can fill or narrow it.
//
// The credential of a run names the run itself, so its tag is a tag and no more. A run and the runs that it started
// spend from one ceiling, and none of them leaves it by naming something else. What the service that began it has fixed for it,
// its frame, holds before the header.
func (c *call) ofRun() error {
	owner, tag := cmp.Or(c.caller.User, c.caller.Key), c.tags["run"]
	if c.caller.Kind == credential.Run {
		owner, tag = meterkeys.OfService(c.caller.Run.Service, cmp.Or(c.caller.Run.Parent, c.caller.Run.ID))
	}
	var limit int64
	if v := c.r.Header.Get("Odin-Run-Ceiling"); v != "" {
		if (authz.Rule{Permission: runCeiling, Run: true}).Decide(c.caller) != nil {
			return errs.New("forbidden", map[string]any{"permission": runCeiling})
		}
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 1 || n > meterkeys.MaxAmount {
			return errs.New("invalid_request", map[string]any{"field": "odin-run-ceiling"})
		}
		if tag == "" {
			return errs.New("invalid_request", map[string]any{"field": "odin-tag-run"})
		}
		limit = n
	}
	if tag == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(c.ctx, cacheLimit)
	defer cancel()
	run, err := c.g.Meter.Run(ctx, owner, tag, limit, c.trial != nil)
	if err != nil {
		logx.Event(ctx, "call.meter_unavailable", logx.ErrorKind("meter"))
		return errs.New("meter_unavailable")
	}
	if f := run.Frame; f != nil {
		if limit > 0 && limit != f.Credits {
			return errs.New("frame_fixed")
		}
		c.runID, c.only = run.Cell.ID, f.Only
	}
	if run.Cell.Limit > 0 {
		c.runID, c.runCell = run.Cell.ID, &run.Cell
		c.tellRun(run.Used)
	}
	return nil
}

// tellRun writes the ceiling of the run and what is left of it into the headers of the answer. It is called after
// each change of the hold until the answer begins, so every answer has both: a refusal and one from the cache too.
func (c *call) tellRun(used int64) {
	c.runUsed = used
	h := c.w.Header()
	h.Set("Odin-Run-Ceiling-In-Force", strconv.FormatInt(c.runCell.Limit, 10))
	h.Set("Odin-Run-Ceiling-Left", strconv.FormatInt(max(0, c.runCell.Limit-used), 10))
}

// heldNow tells what the counters said when the hold changed or was refused.
func (c *call) heldNow(cells []meterkeys.Cell, used []int64) {
	i := slices.IndexFunc(cells, func(x meterkeys.Cell) bool { return x.Kind == meterkeys.KindRun })
	if c.runCell != nil && i >= 0 && i < len(used) {
		c.tellRun(used[i])
	}
}
