-- KEYS: the rate key of each subject, then the open set of each subject.
-- ARGV: now, minute end, tokens, call, must-end time, mode ("take" counts, "look" only tells), then rpm, tpm,
-- concurrent for each subject (-1: no limit).
-- Returns {1}, or {0, subject number, limit}. A refusal changes nothing, and neither does a look.
local n = #KEYS / 2
if n < 1 or n % 1 ~= 0 or #ARGV ~= 6 + 3 * n or ARGV[4] == '' then fail('arguments') end
if ARGV[6] ~= 'take' and ARGV[6] ~= 'look' then fail('mode') end
local now, minute = num(ARGV[1], 'now'), num(ARGV[2], 'minute')
local tokens, call, must = num(ARGV[3], 'tokens'), ARGV[4], num(ARGV[5], 'must end')
if must <= now or minute <= now then fail('time') end
local list = {}
for i = 1, n do
  kind(KEYS[i], 'hash')
  kind(KEYS[n + i], 'zset')
  local s = { r = field(KEYS[i], 'r'), t = field(KEYS[i], 't') }
  s.rpm, s.tpm, s.concurrent = int(ARGV[3 * i + 4], 'rpm'), int(ARGV[3 * i + 5], 'tpm'), int(ARGV[3 * i + 6], 'concurrent')
  if s.rpm >= 0 and s.r + 1 > s.rpm then return { 0, i, 'rpm' } end
  if s.tpm >= 0 and s.t + tokens > s.tpm then return { 0, i, 'tpm' } end
  if s.concurrent >= 0 and redis.call('ZCOUNT', KEYS[n + i], '(' .. str(now), '+inf') >= s.concurrent then
    return { 0, i, 'concurrent' }
  end
  list[i] = s
end
if ARGV[6] == 'look' then return { 1 } end
for i, s in ipairs(list) do
  redis.call('HSET', KEYS[i], 'r', str(math.min(MAX, s.r + 1)), 't', str(math.min(MAX, s.t + tokens)))
  live(KEYS[i], 120000)
  local open = KEYS[n + i]
  redis.call('ZREMRANGEBYSCORE', open, '-inf', str(now))
  redis.call('ZADD', open, str(must), call)
  -- The set lives as long as its last call may.
  if redis.call('PTTL', open) < must - now then redis.call('PEXPIRE', open, str(must - now)) end
end
return { 1 }
