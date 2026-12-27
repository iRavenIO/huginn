package inspect

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/netguard"

	"github.com/iRavenIO/huginn/internal/alerts"
	"github.com/iRavenIO/huginn/internal/catalog"
	"github.com/iRavenIO/huginn/internal/choose"
	"github.com/iRavenIO/huginn/internal/domain"
	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/gateway"
	"github.com/iRavenIO/huginn/internal/meterkeys"
)

const (
	testTokens = 8
	testTime   = 15 * time.Second
	maxAnswer  = 1 << 20
	cacheTime  = 2 * time.Second
)

// The codes a test answers. Nothing else of what a provider said leaves the service.
const (
	codeOK             = "ok"
	codeUnreachable    = "unreachable"
	codeAddressRefused = "address_refused"
	codeTimeout        = "timeout"
	codeKeyRefused     = "key_refused"
	codeRateLimited    = "rate_limited"
	codeRefused        = "refused"
	codeProviderError  = "provider_error"
	codeUnreadable     = "unexpected_answer"
)

type result struct {
	OK       bool   `json:"ok"`
	Status   *int   `json:"status"`
	Duration int64  `json:"duration_ms"`
	Code     string `json:"code"`
}

// trial is one test call: what is asked, of which route, and what it is taken to cost at most.
type trial struct {
	provider domain.Provider
	driver   driver.Driver
	route    domain.DocRoute // with the prices of the upstream model; no id when the catalogue has no route to it
	model    string          // the slug
	req      driver.Request
	usage    driver.Usage // the estimate
	estimate int64
}

// test is POST /providers/{id}/test. It tries a provider that is off too: one tests before switching on. What
// it finds counts nothing in the health of a route.
func (s *Service) test(w http.ResponseWriter, r *http.Request) error {
	var b struct {
		UpstreamModel string `json:"upstream_model"`
	}
	id := r.PathValue("id")
	if !ids.Valid(id, domain.PrefixProvider) {
		return errs.New("not_found")
	}
	if err := httpx.Decode(r, &b, 4<<10); err != nil {
		return err
	}
	rows, err := s.Store.Load(r.Context())
	if err != nil {
		return errs.New("store_unavailable", map[string]any{"store": "small"})
	}
	t, err := s.plan(rows, id, b.UpstreamModel)
	if err != nil {
		return err
	}
	secret, err := catalog.OpenSecret(r.Context(), s.Sealer, t.provider)
	if err != nil {
		return errs.New("key_service_unavailable")
	}
	defer clear(secret)
	// A caller that leaves must not leave a hold that nobody settles, or a call that nobody counts.
	ctx := context.WithoutCancel(r.Context())
	hold, err := s.hold(ctx, rows, t)
	if err != nil {
		return err
	}
	out := s.settledCall(ctx, t, string(secret), hold)
	if out.OK {
		s.alerts().Clear(ctx, alerts.Provider, t.provider.ID, map[string]any{"provider": t.provider.ID})
	}
	return httpx.JSON(w, http.StatusOK, out)
}

// plan finds the upstream model, the request that fits it and its price. Without a price nothing is sent.
func (s *Service) plan(rows domain.Rows, id, upstream string) (trial, error) {
	var t trial
	i := slices.IndexFunc(rows.Providers, func(p domain.Provider) bool { return p.ID == id })
	if i < 0 {
		return t, errs.New("not_found")
	}
	t.provider = rows.Providers[i]
	d, ok := s.Drivers.Get(t.provider.Driver)
	if !ok {
		return t, httpx.Invalid("driver")
	}
	t.driver = d
	var doors []string
	for _, m := range domain.Build(rows, s.Clock.Now()).Models {
		for _, x := range m.Routes {
			if x.Provider == id && (upstream == "" || x.UpstreamModel == upstream) && t.route.ID == "" {
				t.route, t.model, doors = x, m.Slug, m.Doors
				upstream = x.UpstreamModel
			}
		}
	}
	if upstream == "" || len(upstream) > 200 {
		return t, httpx.Invalid("upstream_model")
	}
	// The prices of an upstream model are those of a route to it, whether or not the catalogue has one.
	priced := rows
	priced.Models, priced.Names = []domain.Model{{ID: "mdl_test"}}, nil
	priced.Routes = []domain.Route{{ModelID: "mdl_test", ProviderID: id, UpstreamModel: upstream}}
	t.route.Prices = domain.Build(priced, s.Clock.Now()).Models[0].Routes[0].Prices
	t.route.Provider, t.route.UpstreamModel = id, upstream

	var err error
	if t.req, err = request(t.provider, doors, upstream); err != nil {
		return t, err
	}
	e, err := d.Estimate(t.req)
	if err != nil {
		return t, err
	}
	t.usage = driver.Usage{InputToken: e.InputTokens, Estimated: true}
	if t.req.Door != driver.DoorEmbeddings {
		t.usage.OutputToken = testTokens
	}
	t.estimate, ok = choose.Cost(&t.route, t.usage)
	if !ok || choose.TooLarge(t.estimate) {
		return t, errs.New("price_missing")
	}
	return t, nil
}

// request is the smallest call of this upstream model: a chat, or an embedding for a model that only embeds.
func request(p domain.Provider, doors []string, upstream string) (driver.Request, error) {
	door := driver.DoorOpenAIChat
	body := map[string]any{"model": upstream, "messages": []any{map[string]any{"role": "user", "content": "ping"}}}
	// OpenAI's newer models take only the second name of the limit; services like it know the first.
	limit := "max_tokens"
	if u, err := url.Parse(p.BaseURL); err == nil && u.Hostname() == "api.openai.com" {
		limit = "max_completion_tokens"
	}
	body[limit] = testTokens
	if slices.Contains(doors, string(driver.DoorEmbeddings)) && !slices.Contains(doors, string(driver.DoorOpenAIChat)) {
		door, body = driver.DoorEmbeddings, map[string]any{"model": upstream, "input": "ping"}
	}
	b, err := json.Marshal(body)
	return driver.Request{Door: door, Body: b, Header: http.Header{"Content-Type": {"application/json"}}}, err
}

// hold reserves the estimate against every ceiling of the caller and the provider's budget.
func (s *Service) hold(ctx context.Context, rows domain.Rows, t trial) (*meterkeys.Hold, error) {
	if s.Meter == nil {
		return nil, errs.New("meter_unavailable")
	}
	zone, err := s.Zone()
	if err != nil {
		return nil, errs.New("meter_unavailable")
	}
	c := credential.From(ctx)
	cat := meterkeys.FromRows(zone, domain.Build(rows, s.Clock.Now()).Ceilings, rows.Providers)
	cells, err := meterkeys.Cells(cat, meterkeys.Caller{User: c.User, Key: c.Key, Groups: c.Groups}, t.provider.ID, s.Clock.Now())
	if err != nil {
		return nil, errs.New("meter_unavailable")
	}
	bounded, cancel := context.WithTimeout(ctx, cacheTime)
	defer cancel()
	id := ids.New("cpy")
	h, err := s.Meter.Reserve(bounded, meterkeys.Reservation{HoldID: ids.New(domain.PrefixHold), Gateway: id,
		Call: ids.New(domain.PrefixCall), Amount: t.estimate, Cells: cells})
	var full *meterkeys.Refused
	switch {
	case errors.As(err, &full):
		return nil, errs.New("ceiling_reached", map[string]any{"subject_kind": full.Cell.Kind, "window": full.Cell.Window,
			"resets_at": full.Cell.ResetsAt.UTC().Format(time.RFC3339)})
	case err != nil:
		logx.Event(ctx, "provider_test.meter_unavailable", logx.ErrorKind("meter"))
		return nil, errs.New("meter_unavailable")
	}
	return h, nil
}

// settledCall makes the call and settles the hold once, however the call ends.
func (s *Service) settledCall(ctx context.Context, t trial, secret string, hold *meterkeys.Hold) (out result) {
	start := s.Clock.Now()
	// Until the call says otherwise, it is taken to have cost the estimate.
	usage, cost := t.usage, t.estimate
	defer func() {
		out.OK = out.Code == codeOK
		out.Duration = s.Clock.Now().Sub(start).Milliseconds()
		s.keep(s.record(ctx, t, hold, out, usage, cost, start))
	}()
	out, usage, cost, _ = s.send(ctx, t, secret)
	return out
}

// send asks the provider. It tells what came of it, what was used and what that costs: nothing when the
// provider cannot have worked on it, and the estimate when it may have and its answer cannot say.
func (s *Service) send(ctx context.Context, t trial, secret string) (result, driver.Usage, int64, []byte) {
	bound := s.bound
	if bound == nil {
		bound = func(ctx context.Context) (context.Context, context.CancelFunc) {
			return context.WithTimeout(ctx, testTime)
		}
	}
	ctx, cancel := bound(ctx)
	defer cancel()
	var wrote atomic.Bool
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		// From here on the provider may have the call.
		WroteHeaders: func() { wrote.Store(true) },
	})
	none := driver.Usage{}
	options := map[string]any{}
	for k, v := range t.provider.Options {
		options[k] = v
	}
	req, err := t.driver.Build(ctx, t.req, driver.Target{BaseURL: t.provider.BaseURL, Secret: secret,
		UpstreamModel: t.route.UpstreamModel, Options: options})
	if err != nil {
		return result{Code: codeRefused}, none, 0, nil
	}
	dial := s.dial
	if dial == nil {
		dial = gateway.Dialer(s.AllowPrivate != nil && s.AllowPrivate(), req.URL.Scheme == "http")
	}
	transport := gateway.NewTransport(dial)
	transport.DisableKeepAlives = true
	// RoundTrip follows no redirect.
	resp, err := transport.RoundTrip(req)
	if err != nil {
		code := codeUnreachable
		switch {
		case errors.Is(err, netguard.ErrNotAllowed):
			code = codeAddressRefused
		case ctx.Err() != nil:
			code = codeTimeout
		}
		if wrote.Load() {
			return result{Code: code}, t.usage, t.estimate, nil
		}
		return result{Code: code}, none, 0, nil
	}
	defer func() { _ = resp.Body.Close() }()
	status := resp.StatusCode
	out := result{Status: &status, Code: refusal(status)}
	if out.Code != codeOK {
		return out, none, 0, nil
	}
	usage, answer, ok := answered(t, resp)
	if !ok {
		out.Code = codeUnreadable
		if ctx.Err() != nil {
			out.Code = codeTimeout
		}
		return out, t.usage, t.estimate, nil
	}
	cost, priced := choose.Cost(&t.route, usage)
	if usage.Estimated || !priced || choose.TooLarge(cost) {
		return out, t.usage, t.estimate, answer
	}
	return out, usage, cost, answer
}

func refusal(status int) string {
	switch {
	case status >= 200 && status < 300:
		return codeOK
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return codeKeyRefused
	case status == http.StatusTooManyRequests:
		return codeRateLimited
	case status >= 500:
		return codeProviderError
	case status >= 400:
		return codeRefused
	}
	return codeUnreadable
}

// answered reads the whole answer, and tells whether it is one.
func answered(t trial, resp *http.Response) (driver.Usage, []byte, bool) {
	resp.Body = struct {
		io.Reader
		io.Closer
	}{io.LimitReader(resp.Body, maxAnswer), resp.Body}
	a, err := t.driver.Read(t.req, resp)
	if err != nil {
		return driver.Usage{}, nil, false
	}
	defer func() { _ = a.Close() }()
	var body bytes.Buffer
	for {
		chunk, _, done, err := a.Next()
		body.Write(chunk)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return driver.Usage{}, nil, false
		}
		if done {
			break
		}
	}
	text := strings.TrimSpace(body.String())
	return a.Usage(), []byte(text), strings.HasPrefix(text, "{") && json.Valid([]byte(text))
}
