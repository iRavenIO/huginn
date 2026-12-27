-- KEYS: a sorted set by time. ARGV: the time. Returns at most 1,000 members that are not later than it.
if #KEYS ~= 1 or #ARGV ~= 1 then fail('arguments') end
if not kind(KEYS[1], 'zset') then return {} end
return redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', str(num(ARGV[1], 'time')), 'LIMIT', 0, 1000)
