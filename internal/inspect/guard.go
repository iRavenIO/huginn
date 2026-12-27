package inspect

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"

	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/choose"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/guards"
	"github.com/iRavenIO/huginn/internal/meterkeys"
)

// triesAMinute bounds the tries of model guards of one member.
const triesAMinute = int64(10)

// TryGuard is the try of a model guard: one request to the first route of the guard's name that can take it,
// held against the caller's ceilings and settled like a test of a provider. The text is neither stored nor
// logged.
func (s *Service) TryGuard(r *http.Request, m guards.ModelConfig, text string) (allow bool, reason string, credits int64, err error) {
	if text == "" || utf8.RuneCountInString(text) > guards.MaxJudged {
		return false, "", 0, httpx.Invalid("text")
	}
	if err := s.admitTry(r.Context()); err != nil {
		return false, "", 0, err
	}
	rows, err := s.Store.Load(r.Context())
	if err != nil {
		return false, "", 0, errs.New("store_unavailable", map[string]any{"store": "small"})
	}
	t, err := s.planGuard(rows, m, text)
	if err != nil {
		return false, "", 0, err
	}
	secret, err := catalog.OpenSecret(r.Context(), s.Sealer, t.provider)
	if err != nil {
		return false, "", 0, errs.New("key_service_unavailable")
	}
	defer clear(secret)
	// A caller that leaves must not leave a hold that nobody settles.
	ctx := context.WithoutCancel(r.Context())
	hold, err := s.hold(ctx, rows, t)
	if err != nil {
		return false, "", 0, err
	}
	start := s.Clock.Now()
	// It stops the request, and what was sent by then is paid.
	out, usage, cost, answer := s.send(r.Context(), t, string(secret))
	out.OK = out.Code == codeOK
	out.Duration = s.Clock.Now().Sub(start).Milliseconds()
	p := s.record(ctx, t, hold, out, usage, cost, start)
	p.row["door"], p.row["name"], p.row["credits"], p.row["guard_credits"] = "guard", m.Name, 0, cost
	s.keep(p)
	if out.OK {
		if allow, reason, err = guards.Verdict(answer); err == nil {
			return allow, reason, cost, nil
		}
	}
	return false, "", 0, errs.New("upstream_error", map[string]any{"reason": guards.Failed})
}

// admitTry counts a try against the member's ten a minute.
func (s *Service) admitTry(ctx context.Context) error {
	if s.Meter == nil {
		return errs.New("meter_unavailable")
	}
	c := credential.From(ctx)
	member := c.User
	if member == "" {
		member = c.Key
	}
	bounded, cancel := context.WithTimeout(context.WithoutCancel(ctx), cacheTime)
	defer cancel()
	limit := triesAMinute
	// A counter of its own, apart from the member's calls.
	ticket, err := s.Meter.Admit(bounded, []meterkeys.Subject{{Kind: meterkeys.KindUser, ID: "guardtry_" + member, RPM: &limit}},
		ids.New(domain.PrefixCall), 0, s.Clock.Now().Add(time.Minute))
	var limited *meterkeys.Limited
	switch {
	case errors.As(err, &limited):
		return errs.New("rate_limited", map[string]any{"limit": limited.Limit,
			"retry_after": int(max((limited.RetryAfter+time.Second-1)/time.Second, 1))})
	case err != nil:
		logx.Event(ctx, "guard_try.meter_unavailable", logx.ErrorKind("meter"))
		return errs.New("meter_unavailable")
	}
	if err := ticket.Finish(bounded, 0); err != nil {
		logx.Event(ctx, "guard_try.rate_not_counted", logx.ErrorKind("cache"))
	}
	return nil
}

// planGuard finds the route that judges: the first priced one, in the order of the name's models, whose model
// serves openai_chat. Without a price nothing is sent.
func (s *Service) planGuard(rows domain.Rows, m guards.ModelConfig, text string) (trial, error) {
	cat := domain.Build(rows, s.Clock.Now())
	i := slices.IndexFunc(cat.Names, func(n domain.DocName) bool { return strings.EqualFold(n.Name, m.Name) })
	if i < 0 {
		return trial{}, errs.New("name_not_found")
	}
	members := slices.Clone(cat.Names[i].Models)
	slices.SortStableFunc(members, func(a, b domain.NameModel) int { return int(a.Priority - b.Priority) })
	unpriced := false
	for _, member := range members {
		for _, model := range cat.Models {
			if model.ID != member.Model || !slices.Contains(model.Doors, string(driver.DoorOpenAIChat)) {
				continue
			}
			for _, route := range model.Routes {
				p := slices.IndexFunc(rows.Providers, func(p domain.Provider) bool { return p.ID == route.Provider && p.Enabled })
				if p < 0 {
					continue
				}
				d, ok := s.Drivers.Get(rows.Providers[p].Driver)
				if !ok {
					continue
				}
				t := trial{provider: rows.Providers[p], driver: d, route: route, model: model.Slug,
					req: driver.Request{Door: driver.DoorOpenAIChat, Body: m.Request(text),
						Header: http.Header{"Content-Type": {"application/json"}}}}
				e, err := d.Estimate(t.req)
				if err != nil {
					return t, err
				}
				t.usage = driver.Usage{InputToken: e.InputTokens, OutputToken: e.MaxOutputTokens, Estimated: true}
				if t.estimate, ok = choose.Cost(&t.route, t.usage); !ok || choose.TooLarge(t.estimate) {
					unpriced = true
					continue
				}
				return t, nil
			}
		}
	}
	if unpriced {
		return trial{}, errs.New("price_missing")
	}
	return trial{}, errs.New("model_unavailable")
}
