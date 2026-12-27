package gateway

// A model guard tried on past calls: its model is asked for the person who tries, under the ceiling that
// the person agreed to. Each request is a call of that person, held, sent and settled like any other, with a row
// of usage of the door "guard" and the policy "trial". Nothing of the text is kept, and nothing is written that
// would run again.

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"

	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/guards"
)

// trialPolicy marks the usage row of a request that a try sent.
const trialPolicy = "trial"

// framing is more than the tokens a provider adds around the two messages of a request.
const framing = 64

// mostTokens bounds the tokens of a request: a token is at least one byte of the text that the model reads.
func mostTokens(body []byte) int64 {
	var said struct {
		Messages []struct {
			Content string `json:"content"`
		} `json:"messages"`
	}
	if json.Unmarshal(body, &said) != nil {
		return int64(len(body)) + framing
	}
	n := int64(framing)
	for _, m := range said.Messages {
		n += int64(len(m.Content))
	}
	return n
}

type trialModel struct {
	g      *Gateway
	index  *catalog.Index
	found  string // the name of the guard's model
	config guards.ModelConfig
	member credential.Caller
	most   int64
}

// TrialModel is the model of a guard as a try on past calls asks it for member.
func (g *Gateway) TrialModel(ctx context.Context, member credential.Caller, guard guards.Guard) (guards.Asked, error) {
	// Who may ask a model here is who may ask one at a door. No role holds huginn.call: it is a right of keys.
	if err := doorRule.Decide(member); err != nil {
		return nil, err
	}
	index := g.Catalogue()
	if index == nil {
		return nil, errs.New("meter_unavailable")
	}
	if found := index.ByName[guard.Model.Name]; found == nil || !found.Enabled {
		return nil, errs.New("name_not_found")
	}
	// This copy takes no calls, so nobody else reads the health of the routes for it.
	if g.Health != nil && g.Health.Refresh(ctx, routesOf(index)) != nil {
		return nil, errs.New("cache_unavailable")
	}
	t := &trialModel{g: g, index: index, found: guard.Model.Name, config: *guard.Model, member: member}
	// The dearest of the routes, for the longest text that one request judges, of the widest characters.
	c, err := t.call(ctx, strings.Repeat("\U0001D51E", guards.MaxJudged))
	if err != nil {
		return nil, err
	}
	c.pricing = true
	if err := c.estimate(); err != nil {
		return nil, err
	}
	if err := c.candidates(); err != nil {
		return nil, err
	}
	for _, x := range c.list {
		t.most = max(t.most, x.EstCredits)
	}
	return t, nil
}

func (t *trialModel) Most() int64 { return t.most }

// call makes one request about a text, as the gateway makes that of a guard.
func (t *trialModel) call(ctx context.Context, text string) (*call, error) {
	body := t.config.Request(text)
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, "/", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	r.Header.Set("Content-Type", "application/json")
	found := t.index.ByName[t.found]
	return &call{ctx: ctx, g: t.g, w: &recorder{header: http.Header{}}, r: r, id: ids.New(domain.PrefixCall),
		start: t.g.Clock.Now(), status: "ok", caller: t.member, index: t.index, name: found.Name, found: found,
		guarded: found.Name, onTrial: true, mostInput: mostTokens(body),
		req: driver.Request{Door: driver.DoorOpenAIChat, Body: body, Header: r.Header}}, nil
}

func (t *trialModel) Ask(ctx context.Context, text string, under *guards.Cap) (bool, string, error) {
	if ctx.Err() != nil {
		return false, "", guards.ErrModel
	}
	if !under.Count() {
		return false, "", guards.ErrRequests
	}
	var c *call
	defer func() {
		if c == nil {
			under.Done(0, 0, false)
			return
		}
		under.Done(c.capHeld, c.spent, c.wasSent)
	}()
	c, err := t.call(ctx, text)
	if err != nil {
		return false, "", guards.ErrModel
	}
	c.under = under
	c.alone()
	out := c.w.(*recorder)
	switch {
	case c.overCap && (c.failed != nil || c.status != "ok"):
		return false, "", guards.ErrCeiling
	case c.failed != nil || c.status != "ok" || out.status != http.StatusOK:
		return false, "", guards.ErrModel
	}
	allow, reason, err := guards.Verdict(out.body.Bytes())
	if err != nil {
		return false, "", guards.ErrModel
	}
	return allow, reason, nil
}

// cover takes from the ceiling of a try what a hold is about to be.
func (c *call) cover(amount int64) *errs.Error {
	if c.under == nil || amount <= c.capHeld {
		return nil
	}
	if !c.under.Raise(c.capHeld, amount) {
		c.overCap = true
		return errs.New("ceiling_reached", map[string]any{"subject_kind": "trial", "window": "request"})
	}
	c.capHeld = amount
	return nil
}
