-- KEYS: hold. ARGV: the same key as the caller names it, without what the cache's client put before it.
-- Returns the gateway copy and the cells of a hold, or nothing. A hold keeps its cells as they were sent; they are
-- given back as the caller names them, so that the client can send them again.
if #KEYS ~= 1 or #ARGV ~= 1 then fail('arguments') end
local before = #KEYS[1] - #ARGV[1]
if ARGV[1] == '' or before < 0 or string.sub(KEYS[1], before + 1) ~= ARGV[1] then fail('name') end
if not kind(KEYS[1], 'hash') then return {} end
local h = redis.call('HMGET', KEYS[1], 'gw', 'cells')
if h[2] then
  local named = {}
  for cell in string.gmatch(h[2], '%S+') do named[#named + 1] = string.sub(cell, before + 1) end
  h[2] = table.concat(named, ' ')
end
return h
