-- KEYS: the rate key of this minute of each subject, then the open set of each subject.
-- ARGV: call, output tokens.
local n = #KEYS / 2
if n < 1 or n % 1 ~= 0 or #ARGV ~= 2 or ARGV[1] == '' then fail('arguments') end
local tokens = num(ARGV[2], 'tokens')
local t = {}
for i = 1, n do
  kind(KEYS[i], 'hash')
  kind(KEYS[n + i], 'zset')
  t[i] = field(KEYS[i], 't')
end
for i = 1, n do
  redis.call('ZREM', KEYS[n + i], ARGV[1])
  if tokens > 0 then
    redis.call('HSET', KEYS[i], 't', str(math.min(MAX, t[i] + tokens)))
    live(KEYS[i], 120000)
  end
end
return { 1 }
