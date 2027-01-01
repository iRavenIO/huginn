-- KEYS: the cell of a run, ready.
-- ARGV: the limit to make its ceiling with (0: none), the life in ms, mode ("take" writes, "look" only tells, "keep"
-- writes for a hold that is there already, also while the counters are not ready).
-- Returns {limit, settled, held}, with 0 as the limit of a run without a ceiling; {-1} while the counters are not
-- ready. The first limit holds. The life is never made shorter.
if #KEYS ~= 2 or #ARGV ~= 3 then fail('arguments') end
local limit, life = num(ARGV[1], 'limit'), num(ARGV[2], 'life')
if life == 0 then fail('life') end
if ARGV[3] ~= 'take' and ARGV[3] ~= 'look' and ARGV[3] ~= 'keep' then fail('mode') end
local first, settled, held = 0, 0, 0
if kind(KEYS[1], 'hash') then
  first, settled, held = field(KEYS[1], 'limit'), field(KEYS[1], 'settled'), field(KEYS[1], 'held')
end
-- A ceiling made now would count from zero, while the rebuild still looks for what the run has spent.
if ARGV[3] ~= 'keep' and redis.call('EXISTS', KEYS[2]) == 0 then return { -1 } end
if ARGV[3] == 'look' then
  if first == 0 then first = limit end
  return { first, settled, held }
end
if first == 0 and limit > 0 then
  redis.call('HSET', KEYS[1], 'limit', str(limit))
  first = limit
end
if first > 0 and redis.call('PTTL', KEYS[1]) < life then redis.call('PEXPIRE', KEYS[1], str(life)) end
return { first, settled, held }
