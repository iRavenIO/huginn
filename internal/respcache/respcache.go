// Package respcache keeps the answers of names that cache. It is the one place
// where Huginn keeps content: in the cache only, for the life the name sets, and in no log.
package respcache

import (
	"context"
	"encoding/json"
	"strconv"
	"time"

	"github.com/iRavenIO/odin/pkg/cache"

	"github.com/iRavenIO/huginn/internal/driver"
	"github.com/iRavenIO/huginn/internal/guards"
)

const (
	// All keys stand in one slot, so that one script sees a user's mark, the entry and the index.
	prefix = "huginn:{resp}:"
	// Shared is the scope of the entries that every caller of a name may be answered with.
	Shared = "shared"
	// MaxAnswer is the largest answer that is kept.
	MaxAnswer = 1 << 20
	// gone is how long the mark of a deleted user stays: longer than any call lasts, and than any entry lives.
	gone = 7 * 24 * time.Hour
)

// Entry is one answer, as its caller got it.
type Entry struct {
	Status      int            `json:"status"`
	ContentType string         `json:"content_type"`
	Body        []byte         `json:"body"`
	Usage       driver.Usage   `json:"usage"`
	Model       string         `json:"model"`
	Provider    string         `json:"provider"`
	ServedName  string         `json:"provider_name"`
	Credits     int64          `json:"credits"`
	Flags       []guards.Fired `json:"flags,omitempty"`
}

// Store is the entries in the cache that the copies share.
type Store struct{ Cache cache.Client }

// Key is where the answer of a call is kept.
func Key(scope, hash string) string { return prefix + scope + ":" + hash }

// Get gives the entry of a key. A cache that does not answer, and an entry that cannot be read, are none.
func (s Store) Get(ctx context.Context, key string) (Entry, bool) {
	var e Entry
	v, found, err := s.Cache.Get(ctx, key)
	if err != nil || !found || json.Unmarshal([]byte(v), &e) != nil || e.Status == 0 || len(e.Body) == 0 {
		return Entry{}, false
	}
	return e, true
}

// A user who was deleted leaves a mark, and it is looked at in the same step as the write: a call that was in
// flight then stores nothing. The index names every entry that a user's calls made, with the time at which it ends.
// Nothing else finds them, so that time is the cache's own: a copy whose clock is wrong takes no entry out early.
var put = cache.NewScript(`
if KEYS[2] and redis.call('EXISTS', KEYS[2]) == 1 then return 0 end
local life = tonumber(ARGV[2])
redis.call('SET', KEYS[1], ARGV[1], 'PX', life)
if KEYS[3] then
	local time = redis.call('TIME')
	local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
	redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', string.format('(%.0f', now))
	redis.call('ZADD', KEYS[3], string.format('%.0f', now + life), KEYS[1])
	if redis.call('PTTL', KEYS[3]) < life then redis.call('PEXPIRE', KEYS[3], life) end
end
return 1`)

func goneKey(user string) string  { return prefix + "gone:" + user }
func indexKey(user string) string { return prefix + "of:" + user }

// Put keeps an entry for life. user is who made the call, empty for a key that names none.
func (s Store) Put(ctx context.Context, key, user string, e Entry, life time.Duration) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	keys := []string{key}
	if user != "" {
		keys = append(keys, goneKey(user), indexKey(user))
	}
	_, err = s.Cache.Run(ctx, put, keys, string(b), strconv.FormatInt(life.Milliseconds(), 10))
	return err
}

// The mark first: from here on nothing more of the user is written. The index holds the entries' names as they were
// sent, so they are removed as they stand there. They lie in the slot of KEYS. One run removes forgetStep of them at
// most, so that the server, which other installations share, is not held long; it answers how many are left.
var forget = cache.NewScript(`
redis.call('SET', KEYS[1], '1', 'PX', ARGV[1])
for _, k in ipairs(redis.call('ZRANGE', KEYS[2], 0, tonumber(ARGV[2]) - 1)) do
  redis.call('DEL', k)
  redis.call('ZREM', KEYS[2], k)
end
return redis.call('ZCOUNT', KEYS[2], '-inf', '+inf')`)

const forgetStep = 500

// DeleteUser removes the entries that a user's calls made: those of the user's own scope, and the shared ones. It is
// safe to repeat. It asks the index and never lists the keys of the cache, which other installations share.
func (s Store) DeleteUser(ctx context.Context, user string) error {
	for {
		left, err := s.Cache.Run(ctx, forget, []string{goneKey(user), indexKey(user)},
			strconv.FormatInt(gone.Milliseconds(), 10), strconv.Itoa(forgetStep))
		if err != nil {
			return err
		}
		if n, ok := left.(int64); !ok || n == 0 {
			return nil
		}
	}
}
