package meterkeys

import (
	"context"
	_ "embed"
	"fmt"
	"sync"
	"time"
)

var (
	//go:embed provider.lua
	providerLua string
	//go:embed spend.lua
	spendLua string

	providerScript = script(providerLua)
	spendScript    = script(spendLua)
)

// ProviderLimit is a provider's own limits a minute. A nil limit is no limit.
type ProviderLimit struct {
	ID       string
	RPM, TPM *int64
}

// Busy says that a provider has no room in the present minute.
type Busy struct{ RetryAfter time.Duration }

func (*Busy) Error() string { return "meterkeys: the provider has no room" }

// Slot is one request counted at a provider. A nil slot is a provider without limits: nothing is counted.
// Spend and Cancel count once between them.
type Slot struct {
	m              *Meter
	key            string
	minute, tokens int64
	mu             sync.Mutex
	done           bool
}

// Room tells whether the provider could take a request of these tokens now, and counts nothing.
func (m *Meter) Room(ctx context.Context, p ProviderLimit, tokens int64) (bool, time.Duration, error) {
	if p.RPM == nil && p.TPM == nil {
		return true, 0, nil
	}
	ok, n, err := m.provider(ctx, p, tokens, "room")
	if err != nil || ok {
		return ok, 0, err
	}
	return false, time.Duration(n) * time.Second, nil
}

// Take counts a request that is about to be sent, with the estimate of its tokens, or answers *Busy and counts
// nothing. The minute is that of the cache, so copies with different clocks agree.
func (m *Meter) Take(ctx context.Context, p ProviderLimit, tokens int64) (*Slot, error) {
	if p.RPM == nil && p.TPM == nil {
		return nil, nil
	}
	ok, n, err := m.provider(ctx, p, tokens, "take")
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, &Busy{RetryAfter: time.Duration(n) * time.Second}
	}
	return &Slot{m: m, key: m.providerKey(p.ID), minute: n, tokens: tokens}, nil
}

func (m *Meter) providerKey(id string) string { return m.key("provider-rate", id) }

// providerNow is 0 for the cache's own time.
func (m *Meter) providerNow() int64 {
	if m.ProviderTime == nil {
		return 0
	}
	return m.ProviderTime().Unix()
}

func (m *Meter) provider(ctx context.Context, p ProviderLimit, tokens int64, mode string) (bool, int64, error) {
	if !validID(p.ID) || !validAmount(tokens) {
		return false, 0, fmt.Errorf("%w: a provider or tokens", ErrArgument)
	}
	rpm, err := limit(p.RPM)
	if err != nil {
		return false, 0, err
	}
	tpm, err := limit(p.TPM)
	if err != nil {
		return false, 0, err
	}
	list, err := m.run(ctx, providerScript, []string{m.providerKey(p.ID)}, tokens, rpm, tpm, mode, m.providerNow())
	if err != nil {
		return false, 0, err
	}
	first, second, err := code(list)
	if err != nil || len(list) != 2 || first != 0 && first != 1 {
		return false, 0, ErrAnswer
	}
	return first == 1, second, nil
}

// Spend puts the tokens that were really used in place of the estimate.
func (s *Slot) Spend(ctx context.Context, tokens int64) error {
	if s == nil {
		return nil
	}
	return s.end(ctx, 0, max(0, min(tokens, MaxAmount))-s.tokens)
}

// Cancel takes back a request that was not sent.
func (s *Slot) Cancel(ctx context.Context) error {
	if s == nil {
		return nil
	}
	return s.end(ctx, 1, -s.tokens)
}

func (s *Slot) end(ctx context.Context, requests, tokens int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return nil
	}
	if _, err := s.m.run(ctx, spendScript, []string{s.key}, s.minute, requests, tokens, s.m.providerNow()); err != nil {
		return err
	}
	s.done = true
	return nil
}
