-- The release of a hold of a gateway copy that is silent. It is checked and done in one step, so that a copy
-- that was heard again, or a hold that was renewed, keeps its amount. Like release, it counts nothing.
-- KEYS: gws, holds, gw set, then with a hold id: hold, cells...
-- ARGV: hold id or '', gwi, the latest heartbeat of a lost copy, the latest expiry of a hold not renewed since.
-- With '' it forgets the copy if it is silent and has no hold.
if #KEYS < 3 or #ARGV ~= 4 then fail('arguments') end
local id, gwi, cutoff, expiry = ARGV[1], ARGV[2], num(ARGV[3], 'cutoff'), num(ARGV[4], 'expiry')
kind(KEYS[1], 'zset')
kind(KEYS[2], 'zset')
kind(KEYS[3], 'set')
local beat = redis.call('ZSCORE', KEYS[1], gwi)
if not beat or tonumber(beat) > cutoff then return { 0 } end
if id == '' then
  if redis.call('SCARD', KEYS[3]) == 0 then redis.call('ZREM', KEYS[1], gwi) end
  return { 0 }
end
local score = redis.call('ZSCORE', KEYS[2], id)
if score and tonumber(score) > expiry then return { 0 } end
local existed = kind(KEYS[4], 'hash')
local amount = 0
if existed then
  if redis.call('HGET', KEYS[4], 'cells') ~= joined(5) then return { 0 } end
  amount = field(KEYS[4], 'amount')
end
local list = cells(5)
for _, c in ipairs(list) do
  if c.there and existed then redis.call('HSET', c.key, 'held', str(math.max(0, c.held - amount))) end
end
redis.call('DEL', KEYS[4])
redis.call('ZREM', KEYS[2], id)
redis.call('SREM', KEYS[3], id)
if existed then return { 1 } end
return { 0 }
