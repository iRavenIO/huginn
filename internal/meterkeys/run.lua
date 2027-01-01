-- KEYS: the cell of a run, ready, and, if the run can have a frame, the frame and the cell of a run with one.
-- ARGV: the limit to make its ceiling with (0: none), the life in ms, mode ("take" writes, "look" only tells, "keep"
-- writes for a hold that is there already, also while the counters are not ready), the life of a run with a frame.
-- Returns {limit, settled, held}, with 0 as the limit of a run without a ceiling, and behind it the credits and the routes of
-- the frame, if there is one; {-1} while the counters are not ready. The first limit holds, and that of a frame before any
-- other. The life is never made shorter.
if #KEYS ~= 2 and #KEYS ~= 4 or #ARGV ~= 4 then fail('arguments') end
local limit, life = num(ARGV[1], 'limit'), num(ARGV[2], 'life')
if life == 0 then fail('life') end
if ARGV[3] ~= 'take' and ARGV[3] ~= 'look' and ARGV[3] ~= 'keep' then fail('mode') end
local cell, frame = KEYS[1], nil
if #KEYS == 4 and kind(KEYS[3], 'hash') then
  frame = { field(KEYS[3], 'credits'), redis.call('HGET', KEYS[3], 'only') or '[]' }
  cell, limit, life = KEYS[4], frame[1], num(ARGV[4], 'life')
end
local first, settled, held = 0, 0, 0
if kind(cell, 'hash') then
  first, settled, held = field(cell, 'limit'), field(cell, 'settled'), field(cell, 'held')
end
-- A ceiling made now would count from zero, while the rebuild still looks for what the run has spent.
if ARGV[3] ~= 'keep' and redis.call('EXISTS', KEYS[2]) == 0 then return { -1 } end
if first == 0 and limit > 0 then
  if ARGV[3] ~= 'look' then redis.call('HSET', cell, 'limit', str(limit)) end
  first = limit
end
if ARGV[3] ~= 'look' then
  if first > 0 and redis.call('PTTL', cell) < life then redis.call('PEXPIRE', cell, str(life)) end
  -- The frame must not go before the row from which it was made.
  if frame and redis.call('PTTL', KEYS[3]) < 2 * life then redis.call('PEXPIRE', KEYS[3], str(2 * life)) end
end
if frame then return { first, settled, held, frame[1], frame[2] } end
return { first, settled, held }
