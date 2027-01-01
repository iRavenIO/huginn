package gateway

import (
	"cmp"
	"context"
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
// spend from one ceiling, and none of them leaves it by naming something else.
func (c *call) ofRun() error {
	owner, tag := cmp.Or(c.caller.User, c.caller.Key), c.tags["run"]
	if c.caller.Kind == credential.Run {
		// No user and no key has this word as its id. Two services may each have a run of the same name.
		owner, tag = credential.Run, c.caller.Run.Service+"\x00"+cmp.Or(c.caller.Run.Parent, c.caller.Run.ID)
	}
	var limit int64
	if v := c.r.Header.Get("Odin-Run-Ceiling"); v != "" {
		if (authz.Rule{Permission: runCeiling, Run: true}).Decide(c.caller) != nil {
			return errs.New("forbidden")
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
	cell, ok, err := c.g.Meter.Run(ctx, owner, tag, limit, c.trial != nil)
	if err != nil {
		logx.Event(ctx, "call.meter_unavailable", logx.ErrorKind("meter"))
		return errs.New("meter_unavailable")
	}
	if ok {
		c.runCell = &cell
	}
	return nil
}
