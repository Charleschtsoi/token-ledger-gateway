-- Post-Flight TPM & Concurrency Reconciliation
-- KEYS[1]: tpm:bucket (HASH)
-- ARGV[1]: tier ("P0" | "P1" | "P2")
-- ARGV[2]: est_tokens (integer reserved at admission)
-- ARGV[3]: actual_tokens (integer measured at completion)
-- ARGV[4]: burst_max (bucket max tokens)

local key = KEYS[1]
local tier = ARGV[1]
local est_tokens = tonumber(ARGV[2])
local actual_tokens = tonumber(ARGV[3])
local burst_max = tonumber(ARGV[4])

local vals = redis.call('HMGET', key, 'tokens', 'in_flight_req', 'in_flight_tok', 'p2_in_flight_tok')
local tokens = tonumber(vals[1]) or burst_max
local in_flight_req = math.max(0, (tonumber(vals[2]) or 0) - 1)
local in_flight_tok = math.max(0, (tonumber(vals[3]) or 0) - est_tokens)
local p2_in_flight_tok = tonumber(vals[4]) or 0
if tier == 'P2' then
  p2_in_flight_tok = math.max(0, p2_in_flight_tok - est_tokens)
end

-- Delta = actual - est: refund if negative, deduct debt if positive
local delta = actual_tokens - est_tokens
tokens = math.min(burst_max, tokens - delta)

redis.call('HMSET', key,
  'tokens', tostring(tokens),
  'in_flight_req', tostring(in_flight_req),
  'in_flight_tok', tostring(in_flight_tok),
  'p2_in_flight_tok', tostring(p2_in_flight_tok)
)

return {1, math.floor(tokens), delta}
