-- KEYS: the parked records. ARGV: how many, 0 for all. Returns id, record, id, record.
local n = num(ARGV[1], 'number')
if not kind(KEYS[1], 'hash') then return {} end
if n == 0 then return redis.call('HGETALL', KEYS[1]) end
return redis.call('HRANDFIELD', KEYS[1], n, 'WITHVALUES')
