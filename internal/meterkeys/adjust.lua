-- KEYS: ready, hold, cells...
-- ARGV: delta, then for each cell its limit and its life in ms.
-- Returns as reserve.lua does.
if #KEYS < 2 or #ARGV ~= 1 + 2 * (#KEYS - 2) then fail('arguments') end
local delta = int(ARGV[1], 'delta')
if redis.call('EXISTS', KEYS[1]) == 0 then return { -1 } end
if not kind(KEYS[2], 'hash') then return { -2 } end
if redis.call('HGET', KEYS[2], 'cells') ~= joined(3) then return { -3 } end
local amount = field(KEYS[2], 'amount')
if delta < -amount then delta = -amount end
if amount + delta > MAX then fail('amount') end
local list = cells(3)
for i, c in ipairs(list) do
  c.limit = num(ARGV[2 * i], 'limit')
  c.life = num(ARGV[2 * i + 1], 'life')
  if c.life == 0 then fail('life') end
end
if delta > 0 then
  for i, c in ipairs(list) do
    if c.settled + c.held + delta > c.limit then return { 0, i, unpack(used(list, 0)) } end
  end
end
for _, c in ipairs(list) do
  if c.there or delta > 0 then
    redis.call('HSET', c.key, 'held', str(math.max(0, c.held + delta)))
    live(c.key, c.life)
  end
end
redis.call('HSET', KEYS[2], 'amount', str(amount + delta))
return { 1, unpack(used(list, delta)) }
