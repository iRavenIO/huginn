-- KEYS: the counter of one provider.
-- ARGV: tokens, rpm, tpm (-1: no limit), mode ("take" counts, "room" only looks), a time in seconds or "0" for
-- the cache's own.
-- Returns {1, minute}, or {0, seconds left of the minute}. A refusal changes nothing.
if #KEYS ~= 1 or #ARGV ~= 5 then fail('arguments') end
local tokens, rpm, tpm = num(ARGV[1], 'tokens'), int(ARGV[2], 'rpm'), int(ARGV[3], 'tpm')
local now = num(ARGV[5], 'time')
if now == 0 then now = tonumber(redis.call('TIME')[1]) end
local minute = math.floor(now / 60)
local r, t = 0, 0
if kind(KEYS[1], 'hash') and field(KEYS[1], 'm') == minute then r, t = field(KEYS[1], 'r'), field(KEYS[1], 't') end
if (rpm >= 0 and r + 1 > rpm) or (tpm >= 0 and t + tokens > tpm) then return { 0, 60 - now % 60 } end
if ARGV[4] == 'take' then
  redis.call('HSET', KEYS[1], 'm', str(minute), 'r', str(math.min(MAX, r + 1)), 't', str(math.min(MAX, t + tokens)))
  redis.call('PEXPIRE', KEYS[1], 120000)
end
return { 1, minute }
