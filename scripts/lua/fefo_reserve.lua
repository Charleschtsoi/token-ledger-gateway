-- Atomic Forward-FEFO Credit Reservation
-- KEYS[1]: fefo:{tenant}:grants (ZSET: grant_id -> expires_at_ms)
-- KEYS[2]: fefo:{tenant}:resv:{request_id} (HASH)
-- KEYS[3]: fefo:reaper:deadlines (ZSET: tenant:request_id -> reap_at_ms)
-- KEYS[4]: fefo:ledger:stream (STREAM)
-- ARGV[1]: tenant_id
-- ARGV[2]: request_id
-- ARGV[3]: reserve_amount (integer > 0)
-- ARGV[4]: reaper_ttl_ms (integer, e.g. 180000)
-- ARGV[5]: now_ms override (0 => use redis.call('TIME'))

local grants_zset = KEYS[1]
local resv_key = KEYS[2]
local reaper_zset = KEYS[3]
local ledger_stream = KEYS[4]

local tenant_id = ARGV[1]
local request_id = ARGV[2]
local reserve_amount = tonumber(ARGV[3])
local reaper_ttl_ms = tonumber(ARGV[4])
local now_ms = tonumber(ARGV[5])

if not now_ms or now_ms <= 0 then
  local t = redis.call('TIME')
  now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

-- 1. Idempotency check
local existing_slices = redis.call('HGET', resv_key, 'slices')
if existing_slices then
  return {1, 'IDEMPOTENT', existing_slices}
end

-- 2. Walk grants in FEFO order (expires_at_ms ASC, strictly > now_ms)
local grant_ids = redis.call('ZRANGEBYSCORE', grants_zset, '(' .. tostring(now_ms), '+inf')
local need = reserve_amount
local plan = {}

for _, gid in ipairs(grant_ids) do
  if need <= 0 then break end
  local gkey = 'fefo:{' .. tenant_id .. '}:grant:' .. gid
  local gvals = redis.call('HMGET', gkey, 'remaining', 'effective_at_ms', 'expires_at_ms')
  local rem = tonumber(gvals[1]) or 0
  local eff = tonumber(gvals[2]) or 0
  local exp = tonumber(gvals[3]) or 0

  if rem > 0 and eff <= now_ms and exp > now_ms then
    local take = math.min(rem, need)
    table.insert(plan, { grant_id = gid, gkey = gkey, amount = take, expires_at_ms = exp })
    need = need - take
  end
end

-- 3. All-or-nothing check (zero partial deduction on insufficient credits)
if need > 0 then
  return {0, 'INSUFFICIENT_CREDITS', ''}
end

-- 4. Apply deductions atomically & emit RESERVE ledger events
local slices = {}
for _, item in ipairs(plan) do
  redis.call('HINCRBY', item.gkey, 'remaining', -item.amount)
  redis.call('HINCRBY', item.gkey, 'reserved', item.amount)
  table.insert(slices, { grant_id = item.grant_id, amount = item.amount, expires_at_ms = item.expires_at_ms })
  redis.call('XADD', ledger_stream, '*',
    'request_id', request_id,
    'tenant_id', tenant_id,
    'grant_id', item.grant_id,
    'event_type', 'RESERVE',
    'delta_tokens', tostring(-item.amount),
    'ts_ms', tostring(now_ms)
  )
end

local slices_json = cjson.encode(slices)
redis.call('HMSET', resv_key,
  'status', 'OPEN',
  'reserved_total', tostring(reserve_amount),
  'slices', slices_json,
  'created_at_ms', tostring(now_ms)
)
redis.call('ZADD', reaper_zset, now_ms + reaper_ttl_ms, tenant_id .. ':' .. request_id)

return {1, 'RESERVED', slices_json}
