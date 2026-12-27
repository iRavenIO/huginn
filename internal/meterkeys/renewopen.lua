-- KEYS: the open set of each subject.
-- ARGV: now, the new end of the lease, call.
if #KEYS == 0 or #ARGV ~= 3 or ARGV[3] == '' then fail('arguments') end
local now, must = num(ARGV[1], 'now'), num(ARGV[2], 'must end')
if must <= now then fail('time') end
for i = 1, #KEYS do kind(KEYS[i], 'zset') end
for i = 1, #KEYS do
  redis.call('ZADD', KEYS[i], str(must), ARGV[3])
  if redis.call('PTTL', KEYS[i]) < must - now then redis.call('PEXPIRE', KEYS[i], str(must - now)) end
end
return { 1 }
