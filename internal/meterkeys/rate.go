package meterkeys

import (
	"context"
	_ "embed"
	"fmt"
	"sync"
	"time"
)

// OpenLease is how long a call counts among those in flight without being renewed. A gateway renews at every
// heartbeat, so the calls of one that died are let go after this.
const OpenLease = 2 * time.Minute

var (
	//go:embed renewopen.lua
	renewOpenLua    string
	renewOpenScript = script(renewOpenLua)
)

// Subject is who a rate limit counts: a user, a key or the installation. A nil limit is no limit.
type Subject struct {
	Kind, ID             string
	RPM, TPM, Concurrent *int64
}

// Limited says which rate limit refused a call.
type Limited struct {
	SubjectKind string
	Limit       string // "rpm", "tpm" or "concurrent"
	RetryAfter  time.Duration
}

func (l *Limited) Error() string { return "meterkeys: rate limited: " + l.SubjectKind + " " + l.Limit }

// Ticket is a call that was let in. Finish takes it out of the calls in flight, once.
type Ticket struct {
	m        *Meter
	call     string
	subjects []Subject
	mu       sync.Mutex
	done     bool
}

func limit(p *int64) (int64, error) {
	if p == nil {
		return -1, nil
	}
	if !validAmount(*p) {
		return 0, fmt.Errorf("%w: a rate limit", ErrArgument)
	}
	return *p, nil
}

// Admit counts a call against the rate limits of its subjects, or refuses it and counts nothing. mustEnd is
// the latest moment at which the call can still be running.
func (m *Meter) Admit(ctx context.Context, subjects []Subject, call string, tokens int64, mustEnd time.Time) (*Ticket, error) {
	if err := m.admit(ctx, subjects, call, tokens, mustEnd, take); err != nil {
		return nil, err
	}
	return &Ticket{m: m, call: call, subjects: append([]Subject(nil), subjects...)}, nil
}

func (m *Meter) admit(ctx context.Context, subjects []Subject, call string, tokens int64, mustEnd time.Time, mode string) error {
	now := m.clock.Now()
	if len(subjects) == 0 || !validID(call) || !validAmount(tokens) || !mustEnd.After(now) {
		return fmt.Errorf("%w: subjects, call, tokens or end", ErrArgument)
	}
	minute := now.Unix() / 60
	end := time.Unix((minute+1)*60, 0)
	seen := map[string]bool{}
	var rates, open []string
	args := []any{now.UnixMilli(), end.UnixMilli(), tokens, call, mustEnd.UnixMilli(), mode}
	for _, s := range subjects {
		ok := s.Kind == KindInstallation && s.ID == installationID ||
			(s.Kind == KindUser || s.Kind == KindKey) && validID(s.ID)
		if !ok || seen[s.Kind] {
			return fmt.Errorf("%w: a subject", ErrArgument)
		}
		seen[s.Kind] = true
		rates, open = append(rates, m.rateKey(s, minute)), append(open, m.openKey(s))
		for _, p := range []*int64{s.RPM, s.TPM, s.Concurrent} {
			v, err := limit(p)
			if err != nil {
				return err
			}
			args = append(args, v)
		}
	}
	list, err := m.run(ctx, rateScript, append(rates, open...), args...)
	if err != nil {
		return err
	}
	if len(list) == 0 {
		return ErrAnswer
	}
	switch first, ok := list[0].(int64); {
	case ok && first == 1:
		return nil
	case ok && first == 0 && len(list) == 3:
		i, ok1 := list[1].(int64)
		which, ok2 := list[2].(string)
		if !ok1 || !ok2 || i < 1 || i > int64(len(subjects)) {
			return ErrAnswer
		}
		after := end.Sub(now)
		if which == "concurrent" {
			after = time.Second
		}
		return &Limited{SubjectKind: subjects[i-1].Kind, Limit: which, RetryAfter: after}
	}
	return ErrAnswer
}

// MayAdmit tells whether Admit would let the call in now, with the same refusals, and counts nothing.
func (m *Meter) MayAdmit(ctx context.Context, subjects []Subject, call string, tokens int64, mustEnd time.Time) error {
	return m.admit(ctx, subjects, call, tokens, mustEnd, look)
}

// Renew keeps the call among those in flight until lease from now. A finished ticket stays finished.
func (t *Ticket) Renew(ctx context.Context, lease time.Duration) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.done {
		return nil
	}
	if lease <= 0 {
		return fmt.Errorf("%w: lease", ErrArgument)
	}
	var open []string
	for _, s := range t.subjects {
		open = append(open, t.m.openKey(s))
	}
	now := t.m.clock.Now()
	_, err := t.m.run(ctx, renewOpenScript, open, now.UnixMilli(), now.Add(lease).UnixMilli(), t.call)
	return err
}

// Finish removes the call from the calls in flight and adds its real output tokens to this minute.
func (t *Ticket) Finish(ctx context.Context, outputTokens int64) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.done {
		return nil
	}
	if !validAmount(outputTokens) {
		return fmt.Errorf("%w: tokens", ErrArgument)
	}
	minute := t.m.clock.Now().Unix() / 60
	var rates, open []string
	for _, s := range t.subjects {
		rates, open = append(rates, t.m.rateKey(s, minute)), append(open, t.m.openKey(s))
	}
	list, err := t.m.run(ctx, finishScript, append(rates, open...), t.call, outputTokens)
	if err != nil {
		return err
	}
	if first, _, err := code(list); err != nil || first != 1 {
		return ErrAnswer
	}
	t.done = true
	return nil
}
