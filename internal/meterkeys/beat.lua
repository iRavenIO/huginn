-- KEYS: gws. ARGV: gwi, now.
if #KEYS ~= 1 or #ARGV ~= 2 or ARGV[1] == '' then fail('arguments') end
kind(KEYS[1], 'zset')
redis.call('ZADD', KEYS[1], str(num(ARGV[2], 'now')), ARGV[1])
return { 1 }
