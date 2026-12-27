-- KEYS: a cell, its reached marker.
-- ARGV: the settled amount from which a refusal is told, the life of the marker, the limit that refused. The
-- marker keeps it: under another limit, after a raise, the refusal holds the alert no longer.
-- Returns {1, settled} if it is due and was not marked before, else {0}.
if #KEYS ~= 2 or #ARGV ~= 3 then fail('arguments') end
local at, life = num(ARGV[1], 'at'), num(ARGV[2], 'life')
local limit = num(ARGV[3], 'limit')
if life == 0 then fail('life') end
kind(KEYS[1], 'hash')
local settled = field(KEYS[1], 'settled')
if settled >= at and redis.call('SET', KEYS[2], 'r' .. str(limit), 'NX', 'PX', str(life)) then return { 1, settled } end
return { 0 }
