-- KEYS: ready, holds, gw set, hold, done, cells...
-- ARGV: hold id, amount, now, ttl, gwi, call, mode ("take" holds, "look" only tells), then for each cell its limit
-- and its life in ms.
-- Returns {1, what is counted in each cell}, or {0, the number of the cell that refuses, what is counted in each}.
if #KEYS < 5 or #ARGV ~= 7 + 2 * (#KEYS - 5) then fail('arguments') end
for i = 1, 7 do if not ARGV[i] or ARGV[i] == '' then fail('argument') end end
if ARGV[7] ~= 'take' and ARGV[7] ~= 'look' then fail('mode') end
local id, amount = ARGV[1], num(ARGV[2], 'amount')
local now, ttl = num(ARGV[3], 'now'), num(ARGV[4], 'ttl')
if ttl == 0 or now + ttl > MAX then fail('ttl') end
if redis.call('EXISTS', KEYS[1]) == 0 then return { -1 } end
kind(KEYS[2], 'zset')
kind(KEYS[3], 'set')
if kind(KEYS[4], 'hash') or redis.call('EXISTS', KEYS[5]) == 1 then return { -4 } end
local list = cells(6)
for i, c in ipairs(list) do
  c.limit = num(ARGV[6 + 2 * i], 'limit')
  c.life = num(ARGV[7 + 2 * i], 'life')
  if c.life == 0 then fail('life') end
end
for i, c in ipairs(list) do
  if c.settled + c.held + amount > c.limit then return { 0, i, unpack(used(list, 0)) } end
end
if ARGV[7] == 'look' then return { 1 } end
for _, c in ipairs(list) do
  redis.call('HSET', c.key, 'held', str(c.held + amount))
  live(c.key, c.life)
end
-- The hold has no life of its own: only a settle or a release removes it, so its amount cannot stay held
-- for ever because the hold vanished first. Its expiry is its score in the sorted set.
redis.call('HSET', KEYS[4], 'amount', str(amount), 'gw', ARGV[5], 'cells', joined(6), 'call', ARGV[6])
redis.call('ZADD', KEYS[2], str(now + ttl), id)
redis.call('SADD', KEYS[3], id)
return { 1, unpack(used(list, amount)) }
