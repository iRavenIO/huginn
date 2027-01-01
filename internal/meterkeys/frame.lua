-- KEYS: the frame of a run.
-- ARGV: its credits (0: no ceiling), its routes as a list in JSON, its life in ms.
if #KEYS ~= 1 or #ARGV ~= 3 then fail('arguments') end
local credits, life = num(ARGV[1], 'credits'), num(ARGV[3], 'life')
if life == 0 then fail('life') end
kind(KEYS[1], 'hash')
redis.call('HSET', KEYS[1], 'credits', str(credits), 'only', ARGV[2])
if redis.call('PTTL', KEYS[1]) < life then redis.call('PEXPIRE', KEYS[1], str(life)) end
return { 1 }
