-- KEYS: for each cell: the cell, its warn mark, its reached mark.
-- ARGV: for each cell: the settled amount at which a warning is due (-1: none), the limit, the life of a mark.
-- Returns pairs of cell number and level (1: warn, 2: reached) that are due and were not marked before, each with the settled amount.
if #KEYS == 0 or #KEYS % 3 ~= 0 or #ARGV ~= #KEYS then fail('arguments') end
local list = {}
for i = 1, #KEYS / 3 do
  local key = KEYS[3 * i - 2]
  kind(key, 'hash')
  list[i] = { settled = field(key, 'settled'), at = { int(ARGV[3 * i - 2], 'warn'), num(ARGV[3 * i - 1], 'limit') },
    life = num(ARGV[3 * i], 'life') }
  if list[i].life == 0 then fail('life') end
end
local out = {}
for i, c in ipairs(list) do
  for level = 1, 2 do
    if c.at[level] >= 0 and c.settled >= c.at[level] then
      local marker = KEYS[3 * i - 2 + level]
      if redis.call('SET', marker, '1', 'NX', 'PX', str(c.life)) then
        out[#out + 1] = i
        out[#out + 1] = level
        out[#out + 1] = c.settled
      elseif string.sub(redis.call('GET', marker) or '', 1, 1) == 'r' then
        -- A refusal told it first; now the limit itself is reached, and only its passing holds the alert.
        redis.call('SET', marker, '1', 'KEEPTTL')
      end
    end
  end
end
return out
