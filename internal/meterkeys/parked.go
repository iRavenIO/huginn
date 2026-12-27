package meterkeys

import (
	"context"
	_ "embed"
	"strconv"
	"time"

	"github.com/iRavenIO/odin/pkg/cache"
)

// Records of usage that a stopping gateway could not hand to the queue wait here until any gateway can. They
// hold ids and numbers only.
const (
	MostParked = 10_000
	parkedLife = 14 * 24 * time.Hour // as long as the queue keeps a record
)

var (
	//go:embed park.lua
	parkLua string
	//go:embed parked.lua
	parkedLua  string
	parkScript = script(parkLua)
	someScript = script(parkedLua)
	dropScript = cache.NewScript("return redis.call('HDEL', KEYS[1], unpack(ARGV))")
)

func (m *Meter) parkedKey() string { return m.key("parked") }

// Park keeps records by their call's id and answers the ids that were kept: none past MostParked.
func (m *Meter) Park(ctx context.Context, records map[string]string) ([]string, error) {
	args := []any{MostParked, parkedLife.Milliseconds()}
	for id, record := range records {
		args = append(args, id, record)
	}
	list, err := m.run(ctx, parkScript, []string{m.parkedKey()}, args...)
	if err != nil {
		return nil, err
	}
	return texts(list)
}

// Parked gives at most n of the records that wait, by their call's id; with 0, all of them.
func (m *Meter) Parked(ctx context.Context, n int) (map[string]string, error) {
	list, err := m.run(ctx, someScript, []string{m.parkedKey()}, strconv.Itoa(n))
	if err != nil {
		return nil, err
	}
	all, err := texts(list)
	if err != nil || len(all)%2 != 0 {
		return nil, ErrAnswer
	}
	out := make(map[string]string, len(all)/2)
	for i := 0; i < len(all); i += 2 {
		out[all[i]] = all[i+1]
	}
	return out, nil
}

// Unpark takes records away that the queue has.
func (m *Meter) Unpark(ctx context.Context, ids ...string) error {
	if len(ids) == 0 {
		return nil
	}
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	_, err := m.cache.Run(ctx, dropScript, []string{m.parkedKey()}, args...)
	return err
}

func texts(list []any) ([]string, error) {
	out := make([]string, len(list))
	for i, v := range list {
		s, ok := v.(string)
		if !ok {
			return nil, ErrAnswer
		}
		out[i] = s
	}
	return out, nil
}
