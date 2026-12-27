-- KEYS: cells... Returns settled and held of each.
local out = {}
for _, c in ipairs(cells(1)) do
  out[#out + 1] = c.settled
  out[#out + 1] = c.held
end
return out
