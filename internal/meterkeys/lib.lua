-- Put before every script. A script reads and checks everything first and writes after that, so that it
-- never stops halfway.
local MAX = 4503599627370496 -- 2^52

local function fail(what) error('ERR meterkeys: ' .. what, 0) end

-- num reads a whole number from 0 to MAX.
local function num(s, what)
  if type(s) ~= 'string' or #s > 16 or not string.match(s, '^%d+$') then fail(what) end
  local n = tonumber(s)
  if n > MAX then fail(what) end
  return n
end

-- int also allows a minus sign.
local function int(s, what)
  if type(s) == 'string' and string.sub(s, 1, 1) == '-' then return -num(string.sub(s, 2), what) end
  return num(s, what)
end

-- str writes a whole number without an exponent.
local function str(n) return string.format('%.0f', n) end

local function kind(key, want)
  local t = redis.call('TYPE', key).ok
  if t ~= 'none' and t ~= want then fail('wrong type of ' .. key) end
  return t ~= 'none'
end

local function field(key, name)
  local v = redis.call('HGET', key, name)
  if not v then return 0 end
  return num(v, 'field of ' .. key)
end

-- cells reads the cells KEYS[first..].
local function cells(first)
  local out = {}
  for i = first, #KEYS do
    local there = kind(KEYS[i], 'hash')
    out[#out + 1] = { key = KEYS[i], there = there, settled = field(KEYS[i], 'settled'), held = field(KEYS[i], 'held') }
  end
  return out
end

-- used is what is counted in each cell after more was held in it.
local function used(list, more)
  local out = {}
  for i, c in ipairs(list) do out[i] = math.max(0, c.settled + c.held + more) end
  return out
end

local function joined(first)
  return table.concat(KEYS, ' ', first, #KEYS)
end

local function live(key, ms)
  if redis.call('PTTL', key) == -1 then redis.call('PEXPIRE', key, str(ms)) end
end
