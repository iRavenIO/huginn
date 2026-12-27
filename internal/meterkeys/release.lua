-- The meter's release of a lost hold: nothing is counted and no done mark is set, so that the call's own
-- settle still counts.
-- KEYS: holds, gw set, hold, cells...
-- ARGV: hold id, the time the hold must have expired by, or -1 for any hold.
if #KEYS < 3 or #ARGV ~= 2 or ARGV[1] == '' then fail('arguments') end
local id, by = ARGV[1], int(ARGV[2], 'time')
kind(KEYS[1], 'zset')
kind(KEYS[2], 'set')
local existed = kind(KEYS[3], 'hash')
if by >= 0 then
  local score = redis.call('ZSCORE', KEYS[1], id)
  if score and tonumber(score) > by then return { 0 } end
end
local amount = 0
if existed then
  if redis.call('HGET', KEYS[3], 'cells') ~= joined(4) then return { -3 } end
  amount = field(KEYS[3], 'amount')
end
local list = cells(4)
for _, c in ipairs(list) do
  if c.there and existed then redis.call('HSET', c.key, 'held', str(math.max(0, c.held - amount))) end
end
redis.call('DEL', KEYS[3])
redis.call('ZREM', KEYS[1], id)
redis.call('SREM', KEYS[2], id)
if existed then return { 1 } end
return { 2 }
