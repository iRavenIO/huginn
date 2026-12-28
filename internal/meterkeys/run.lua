-- KEYS: the cell of a run.
-- ARGV: the limit to make its ceiling with (0: none), the life in ms, mode ("take" writes, "look" only tells).
-- Returns {limit}, 0 for a run without a ceiling. The first limit holds. The life is never made shorter.
if #KEYS ~= 1 or #ARGV ~= 3 then fail('arguments') end
local limit, life = num(ARGV[1], 'limit'), num(ARGV[2], 'life')
if life == 0 then fail('life') end
if ARGV[3] ~= 'take' and ARGV[3] ~= 'look' then fail('mode') end
local first = 0
if kind(KEYS[1], 'hash') then first = field(KEYS[1], 'limit') end
if ARGV[3] == 'look' then
  if first == 0 then first = limit end
  return { first }
end
if first == 0 and limit > 0 then
  redis.call('HSET', KEYS[1], 'limit', str(limit))
  first = limit
end
if first > 0 and redis.call('PTTL', KEYS[1]) < life then redis.call('PEXPIRE', KEYS[1], str(life)) end
return { first }
