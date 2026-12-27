-- KEYS: the counter of one provider.
-- ARGV: the minute the request was counted in, requests to take back (0 or 1), tokens to add, which may be
-- negative, a time in seconds or "0" for the cache's own.
-- A minute that has passed is given nothing back: only tokens that were used go to the present one.
if #KEYS ~= 1 or #ARGV ~= 4 then fail('arguments') end
local of, back, tokens = num(ARGV[1], 'minute'), num(ARGV[2], 'requests'), int(ARGV[3], 'tokens')
local now = num(ARGV[4], 'time')
if now == 0 then now = tonumber(redis.call('TIME')[1]) end
local minute = math.floor(now / 60)
local r, t = 0, 0
local same = kind(KEYS[1], 'hash') and field(KEYS[1], 'm') == minute
if same then r, t = field(KEYS[1], 'r'), field(KEYS[1], 't') end
if of ~= minute then back, tokens = 0, math.max(0, tokens) end
if back == 0 and tokens == 0 then return { 1 } end
redis.call('HSET', KEYS[1], 'm', str(minute), 'r', str(math.max(0, r - back)),
  't', str(math.max(0, math.min(MAX, t + tokens))))
redis.call('PEXPIRE', KEYS[1], 120000)
return { 1 }
