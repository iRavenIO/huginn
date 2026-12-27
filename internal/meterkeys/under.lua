-- KEYS: ready, the marks, the cells, the marker of each of them for this level, then the markers to forget.
-- ARGV: the mark, the number of cells, then for each cell the settled amount at which it raises (-1: never) and
-- the one that holds an alert which a refusal raised.
-- Returns {1} if the mark was taken away by this run. The markers go with it, so that what is crossed after
-- this is told again.
local n = num(ARGV[2], 'cells')
if #KEYS < 2 + 2 * n or #ARGV ~= 2 + 2 * n then fail('arguments') end
if redis.call('EXISTS', KEYS[1]) == 0 then return { 0 } end
for i = 1, n do
  kind(KEYS[2 + i], 'hash')
  local at = int(ARGV[2 * i + 1], 'at')
  -- For "reached", ARGV[2 * i + 1] is the limit, which the marker of a refusal names.
  local marker = redis.call('GET', KEYS[2 + n + i])
  if marker == 'r' or marker == 'r' .. ARGV[2 * i + 1] then at = int(ARGV[2 * i + 2], 'near') end
  if at >= 0 and field(KEYS[2 + i], 'settled') >= at then return { 0 } end
end
if redis.call('HDEL', KEYS[2], ARGV[1]) == 0 then return { 0 } end
for i = 3 + 2 * n, #KEYS do redis.call('DEL', KEYS[i]) end
return { 1 }
