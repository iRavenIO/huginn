-- KEYS: holds, hold. ARGV: hold id, now, ttl. {2}: the hold is gone.
if #KEYS ~= 2 or #ARGV ~= 3 or ARGV[1] == '' then fail('arguments') end
local now, ttl = num(ARGV[2], 'now'), num(ARGV[3], 'ttl')
if ttl == 0 or now + ttl > MAX then fail('ttl') end
kind(KEYS[1], 'zset')
if not kind(KEYS[2], 'hash') then return { 2 } end
redis.call('ZADD', KEYS[1], str(now + ttl), ARGV[1])
return { 1 }
