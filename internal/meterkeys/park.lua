-- KEYS: the parked records. ARGV: the most there may be, the life in ms, then for each record: id, record.
-- Returns the ids that were kept.
local most, life = num(ARGV[1], 'most'), num(ARGV[2], 'life')
kind(KEYS[1], 'hash')
local kept = {}
local n = redis.call('HLEN', KEYS[1])
for i = 3, #ARGV, 2 do
  local new = redis.call('HEXISTS', KEYS[1], ARGV[i]) == 0
  if not new or n < most then
    redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 1])
    if new then n = n + 1 end
    kept[#kept + 1] = ARGV[i]
  end
end
if #kept > 0 then redis.call('PEXPIRE', KEYS[1], life) end
return kept
