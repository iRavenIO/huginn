-- Takes in the result of one try. All time is the cache's, so that every copy of the gateway agrees.
-- KEYS: the route's hash, its probe. ARGV: ok, probe, auth (1 or 0), ms to the first byte, ms of the whole (-1: none).
-- Returns "opened", "closed", "authok" or "".
local route, probe = KEYS[1], KEYS[2]
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local bucket = route .. ':b:' .. math.floor(tonumber(time[1]) / 60)
local ok = ARGV[1] == '1'
redis.call('HINCRBY', bucket, ok and 'ok' or 'fail', 1)
redis.call('PEXPIRE', bucket, 660000)

local function number(name) return tonumber(redis.call('HGET', route, name)) end
local function average(name, sample)
  if sample < 0 then return end
  local old = number(name)
  redis.call('HSET', route, name, old and math.floor(0.8 * old + 0.2 * sample + 0.5) or sample)
end
-- A route that left the catalogue is forgotten in time.
redis.call('PEXPIRE', route, 604800000)

local state = redis.call('HGET', route, 'state')
if ok then
  average('ttfb_ms', tonumber(ARGV[4]))
  average('total_ms', tonumber(ARGV[5]))
  local auth = redis.call('HDEL', route, 'auth')
  redis.call('HSET', route, 'fails_in_row', 0)
  if state == 'open' then
    redis.call('HSET', route, 'state', 'closed', 'open_seconds', 30)
    redis.call('HDEL', route, 'open_until')
    redis.call('DEL', probe)
    return 'closed'
  end
  return auth == 1 and 'authok' or ''
end

if ARGV[3] == '1' then redis.call('HSET', route, 'auth', 1) end
local row = redis.call('HINCRBY', route, 'fails_in_row', 1)
local seconds = number('open_seconds') or 30
local function open()
  redis.call('HSET', route, 'state', 'open', 'open_until', now + seconds * 1000, 'open_seconds', math.min(600, seconds * 2))
  redis.call('DEL', probe)
end
if state == 'open' then
  -- Only the probe's failure opens it again; a call begun before it opened says nothing new.
  if ARGV[2] == '1' then open() end
  return ''
end
local good = tonumber(redis.call('HGET', bucket, 'ok')) or 0
local bad = tonumber(redis.call('HGET', bucket, 'fail')) or 0
if row >= 5 or (good + bad >= 20 and bad * 2 > good + bad) then
  open()
  return 'opened'
end
return ''
