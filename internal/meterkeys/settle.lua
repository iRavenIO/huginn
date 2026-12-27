-- KEYS: holds, gw set, hold, done, cells...
-- ARGV: hold id, cost, life of the done mark in ms, then for each cell its life in ms.
-- Returns {1}: settled; {2}: the hold was released before, the cost is counted all the same;
-- {3}: this hold was settled before, nothing changes; {-3}: these are not the hold's cells.
if #KEYS < 4 or #ARGV ~= 3 + (#KEYS - 4) or ARGV[1] == '' then fail('arguments') end
local id, cost, mark = ARGV[1], num(ARGV[2], 'cost'), num(ARGV[3], 'mark')
if mark == 0 then fail('mark') end
if redis.call('EXISTS', KEYS[4]) == 1 then return { 3 } end
kind(KEYS[1], 'zset')
kind(KEYS[2], 'set')
local existed = kind(KEYS[3], 'hash')
local amount = 0
if existed then
  if redis.call('HGET', KEYS[3], 'cells') ~= joined(5) then return { -3 } end
  amount = field(KEYS[3], 'amount')
end
local list = cells(5)
for i, c in ipairs(list) do
  c.life = num(ARGV[3 + i], 'life')
  if c.life == 0 then fail('life') end
end
for _, c in ipairs(list) do
  if c.there or cost > 0 then
    -- A counter at MAX stays there: the cell then refuses everything.
    redis.call('HSET', c.key, 'held', str(math.max(0, c.held - amount)), 'settled', str(math.min(MAX, c.settled + cost)))
    live(c.key, c.life)
  end
end
redis.call('DEL', KEYS[3])
redis.call('ZREM', KEYS[1], id)
redis.call('SREM', KEYS[2], id)
redis.call('SET', KEYS[4], '1', 'PX', str(mark))
if existed then return { 1 } end
return { 2 }
