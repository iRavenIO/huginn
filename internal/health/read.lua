-- What choosing needs of one route. KEYS: the route's hash.
-- Returns {open, ms until the probe may go, ms to the first byte, ms of the whole, calls and failures of 10 minutes,
-- the open_until of an open route in ms of the cache's time, 1 when a result was ever taken in}.
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local v = redis.call('HMGET', KEYS[1], 'state', 'open_until', 'ttfb_ms', 'total_ms')
local calls, failed = 0, 0
for m = math.floor(tonumber(time[1]) / 60) - 9, math.floor(tonumber(time[1]) / 60) do
  local b = redis.call('HMGET', KEYS[1] .. ':b:' .. m, 'ok', 'fail')
  calls = calls + (tonumber(b[1]) or 0) + (tonumber(b[2]) or 0)
  failed = failed + (tonumber(b[2]) or 0)
end
local open = v[1] == 'open'
return { open and 1 or 0, open and math.max(0, (tonumber(v[2]) or 0) - now) or 0,
  tonumber(v[3]) or 0, tonumber(v[4]) or 0, calls, failed,
  open and (tonumber(v[2]) or 0) or 0, redis.call('EXISTS', KEYS[1]) }
