-- The meter writes the cells in one step (rebuild and comparison).
-- KEYS: mark, ready, holds, cells...
-- ARGV: token, 1 for a rebuild, then for each cell: what was used, what was settled before that sum was taken,
-- the cell's life in ms and the limit that the cell itself keeps (a run's; 0 for every other).
-- Returns {0}: the mark is gone, nothing was written; else {1, then cell number, was, is for each change}.
if #KEYS < 3 or #ARGV ~= 2 + 4 * (#KEYS - 3) or ARGV[1] == '' then fail('arguments') end
local rebuild = ARGV[2] == '1'
-- The holds stand beside their set, under whatever the cache's client put before its key.
local stem, last = string.match(KEYS[3], '^(.*:)([^:]*)$')
if last ~= 'holds' then fail('the key of the holds') end
local prefix = stem .. 'hld:'
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return { 0 } end
kind(KEYS[3], 'zset')
local held = {}
if rebuild then
  -- A hold that lives keeps its amount: nothing of it is counted as free.
  for _, id in ipairs(redis.call('ZRANGE', KEYS[3], 0, -1)) do
    local h = redis.call('HMGET', prefix .. id, 'amount', 'cells')
    if h[1] and h[2] then
      for cell in string.gmatch(h[2], '%S+') do held[cell] = math.min(MAX, (held[cell] or 0) + num(h[1], 'amount')) end
    end
  end
end
local list = cells(4)
for i, c in ipairs(list) do
  c.sum = num(ARGV[4 * i - 1], 'sum')
  c.before = num(ARGV[4 * i], 'before')
  c.life = num(ARGV[4 * i + 1], 'life')
  c.limit = num(ARGV[4 * i + 2], 'limit')
  if c.life == 0 then fail('life') end
end
local out = { 1 }
for i, c in ipairs(list) do
  local is = math.min(MAX, c.sum + math.max(0, c.settled - c.before))
  if rebuild then
    is = math.max(is, c.settled)
  elseif c.settled > c.before then
    -- What the cell gained since may be in the sum too. A comparison counts nothing twice; a cell that is too
    -- high and still moves is lowered by a later one.
    is = math.max(c.sum, c.settled)
  end
  local h = c.held
  if rebuild then h = held[c.key] or 0 end
  if c.there or is > 0 or h > 0 or c.limit > 0 then
    redis.call('HSET', c.key, 'held', str(h), 'settled', str(is))
    if c.limit > 0 then redis.call('HSET', c.key, 'limit', str(c.limit)) end
    live(c.key, c.life)
  end
  if is ~= c.settled then
    out[#out + 1] = i
    out[#out + 1] = c.settled
    out[#out + 1] = is
  end
end
if rebuild then redis.call('SET', KEYS[2], '1') end
return out
