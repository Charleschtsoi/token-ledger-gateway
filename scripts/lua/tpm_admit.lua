-- Atomic Sub-Minute Token Bucket + Priority Watermark + Concurrency Admission
-- KEYS[1]: tpm:bucket (HASH)
-- ARGV[1]: tier ("P0" | "P1" | "P2")
-- ARGV[2]: est_tokens (integer)
-- ARGV[3]: tps_max (tokens/sec refill rate, e.g. 20000)
-- ARGV[4]: burst_max (bucket max tokens, e.g. 40000)
-- ARGV[5]: max_conc (max global concurrent requests, e.g. 200)
-- ARGV[6]: max_inflight_tok (max global in-flight KV tokens, e.g. 400000)
-- ARGV[7]: p2_watermark_pct (AIMD effective cap %, e.g. 70)
-- ARGV[8]: now_ms override (0 => use redis.call('TIME'))

local key = KEYS[1]
local tier = ARGV[1]
local est_tokens = tonumber(ARGV[2])
local tps_max = tonumber(ARGV[3])
local burst_max = tonumber(ARGV[4])
local max_conc = tonumber(ARGV[5])
local max_inflight_tok = tonumber(ARGV[6])
local p2_watermark_pct = tonumber(ARGV[7])
local now_ms = tonumber(ARGV[8])

if not now_ms or now_ms <= 0 then
  local t = redis.call('TIME')
  now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

local vals = redis.call('HMGET', key, 'tokens', 'last_refill_ms', 'in_flight_req', 'in_flight_tok', 'p2_in_flight_tok')
local tokens = tonumber(vals[1])
local last_refill = tonumber(vals[2])
local in_flight_req = tonumber(vals[3]) or 0
local in_flight_tok = tonumber(vals[4]) or 0
local p2_in_flight_tok = tonumber(vals[5]) or 0

if not tokens then
  tokens = burst_max
  last_refill = now_ms
else
  local elapsed_ms = math.max(0, now_ms - last_refill)
  local refilled = (elapsed_ms / 1000.0) * tps_max
  tokens = math.min(burst_max, tokens + refilled)
  last_refill = now_ms
end

local tokens_after = tokens - est_tokens

-- Tier-specific admission watermarks
if tier == 'P2' then
  if p2_watermark_pct <= 0 then
    return {0, 'P2_CIRCUIT_OPEN', math.floor(tokens)}
  end
  local min_reserve = math.floor((burst_max * (100 - p2_watermark_pct)) / 100)
  if tokens_after < min_reserve then
    return {0, 'P2_WATERMARK_EXCEEDED', math.floor(tokens)}
  end
  if (in_flight_req + 1) > math.floor(max_conc * 0.65) then
    return {0, 'P2_CONCURRENCY_WATERMARK', math.floor(tokens)}
  end
  if (p2_in_flight_tok + est_tokens) > math.floor(max_inflight_tok * 0.20) then
    return {0, 'P2_KV_CACHE_CAP', math.floor(tokens)}
  end
elseif tier == 'P1' then
  local min_reserve = math.floor((burst_max * 10) / 100) -- Preserve 10% instant headroom for P0
  if tokens_after < min_reserve then
    return {0, 'P1_WATERMARK_EXCEEDED', math.floor(tokens)}
  end
  if (in_flight_req + 1) > math.floor(max_conc * 0.85) then
    return {0, 'P1_CONCURRENCY_WATERMARK', math.floor(tokens)}
  end
elseif tier == 'P0' then
  if tokens_after < 0 then
    return {0, 'POOL_TPM_EXHAUSTED', math.floor(tokens)}
  end
  if (in_flight_req + 1) > max_conc then
    return {0, 'POOL_CONCURRENCY_EXHAUSTED', math.floor(tokens)}
  end
else
  return {0, 'INVALID_TIER', math.floor(tokens)}
end

-- Admit request
in_flight_req = in_flight_req + 1
in_flight_tok = in_flight_tok + est_tokens
if tier == 'P2' then
  p2_in_flight_tok = p2_in_flight_tok + est_tokens
end

redis.call('HMSET', key,
  'tokens', tostring(tokens_after),
  'last_refill_ms', tostring(last_refill),
  'in_flight_req', tostring(in_flight_req),
  'in_flight_tok', tostring(in_flight_tok),
  'p2_in_flight_tok', tostring(p2_in_flight_tok)
)

return {1, 'ADMITTED', math.floor(tokens_after)}
