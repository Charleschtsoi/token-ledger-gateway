-- Atomic FEFO Settlement with Reverse-FEFO Refund & Mid-Flight Expiry Handling
-- KEYS[1]: fefo:{tenant}:grants (ZSET)
-- KEYS[2]: fefo:{tenant}:resv:{request_id} (HASH)
-- KEYS[3]: fefo:reaper:deadlines (ZSET)
-- KEYS[4]: fefo:ledger:stream (STREAM)
-- ARGV[1]: tenant_id
-- ARGV[2]: request_id
-- ARGV[3]: actual_cost (integer >= 0)
-- ARGV[4]: now_ms override (0 => use redis.call('TIME'))

local grants_zset = KEYS[1]
local resv_key = KEYS[2]
local reaper_zset = KEYS[3]
local ledger_stream = KEYS[4]

local tenant_id = ARGV[1]
local request_id = ARGV[2]
local actual_cost = tonumber(ARGV[3])
local now_ms = tonumber(ARGV[4])

if not now_ms or now_ms <= 0 then
  local t = redis.call('TIME')
  now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

-- 1. Idempotency & existence check
local status = redis.call('HGET', resv_key, 'status')
if not status then
  return {0, 'RESERVATION_NOT_FOUND', ''}
end
if status == 'SETTLED' then
  return {1, 'IDEMPOTENT', ''}
end

local reserved_total = tonumber(redis.call('HGET', resv_key, 'reserved_total'))
local slices = cjson.decode(redis.call('HGET', resv_key, 'slices'))
local summary = {}

if actual_cost <= reserved_total then
  -- Walk slices in REVERSE FEFO order (latest-expiring grant refunded first!)
  local refund_left = reserved_total - actual_cost
  for i = #slices, 1, -1 do
    local s = slices[i]
    local gkey = 'fefo:{' .. tenant_id .. '}:grant:' .. s.grant_id
    local refund_here = math.min(s.amount, refund_left)
    local settled_here = s.amount - refund_here
    refund_left = refund_left - refund_here

    redis.call('HINCRBY', gkey, 'reserved', -s.amount)
    if settled_here > 0 then
      redis.call('HINCRBY', gkey, 'settled', settled_here)
      redis.call('XADD', ledger_stream, '*',
        'request_id', request_id,
        'tenant_id', tenant_id,
        'grant_id', s.grant_id,
        'event_type', 'SETTLE',
        'delta_tokens', tostring(0),
        'settled_tokens', tostring(settled_here),
        'ts_ms', tostring(now_ms)
      )
    end

    if refund_here > 0 then
      if s.expires_at_ms <= now_ms then
        -- MID-FLIGHT EXPIRY: Lapse unused tokens instead of resurrecting expired grant!
        redis.call('HINCRBY', gkey, 'expired', refund_here)
        redis.call('XADD', ledger_stream, '*',
          'request_id', request_id,
          'tenant_id', tenant_id,
          'grant_id', s.grant_id,
          'event_type', 'EXPIRE',
          'delta_tokens', tostring(-refund_here),
          'ts_ms', tostring(now_ms)
        )
        table.insert(summary, { grant_id = s.grant_id, settled = settled_here, expired = refund_here, refunded = 0 })
      else
        redis.call('HINCRBY', gkey, 'remaining', refund_here)
        redis.call('XADD', ledger_stream, '*',
          'request_id', request_id,
          'tenant_id', tenant_id,
          'grant_id', s.grant_id,
          'event_type', 'RELEASE',
          'delta_tokens', tostring(refund_here),
          'ts_ms', tostring(now_ms)
        )
        table.insert(summary, { grant_id = s.grant_id, settled = settled_here, expired = 0, refunded = refund_here })
      end
    else
      table.insert(summary, { grant_id = s.grant_id, settled = settled_here, expired = 0, refunded = 0 })
    end
  end
else
  -- Undershoot case (actual_cost > reserved_total): settle reserved slices, then draw extra FEFO or OVERDRAFT
  for _, s in ipairs(slices) do
    local gkey = 'fefo:{' .. tenant_id .. '}:grant:' .. s.grant_id
    redis.call('HINCRBY', gkey, 'reserved', -s.amount)
    redis.call('HINCRBY', gkey, 'settled', s.amount)
    redis.call('XADD', ledger_stream, '*',
      'request_id', request_id,
      'tenant_id', tenant_id,
      'grant_id', s.grant_id,
      'event_type', 'SETTLE',
      'delta_tokens', tostring(0),
      'settled_tokens', tostring(s.amount),
      'ts_ms', tostring(now_ms)
    )
    table.insert(summary, { grant_id = s.grant_id, settled = s.amount, expired = 0, refunded = 0 })
  end

  local extra = actual_cost - reserved_total
  local grant_ids = redis.call('ZRANGEBYSCORE', grants_zset, '(' .. tostring(now_ms), '+inf')
  for _, gid in ipairs(grant_ids) do
    if extra <= 0 then break end
    local gkey = 'fefo:{' .. tenant_id .. '}:grant:' .. gid
    local gvals = redis.call('HMGET', gkey, 'remaining', 'effective_at_ms', 'expires_at_ms')
    local rem = tonumber(gvals[1]) or 0
    local eff = tonumber(gvals[2]) or 0
    local exp = tonumber(gvals[3]) or 0
    if rem > 0 and eff <= now_ms and exp > now_ms then
      local take = math.min(rem, extra)
      redis.call('HINCRBY', gkey, 'remaining', -take)
      redis.call('HINCRBY', gkey, 'settled', take)
      redis.call('XADD', ledger_stream, '*',
        'request_id', request_id,
        'tenant_id', tenant_id,
        'grant_id', gid,
        'event_type', 'SETTLE',
        'delta_tokens', tostring(-take),
        'settled_tokens', tostring(take),
        'ts_ms', tostring(now_ms)
      )
      extra = extra - take
    end
  end

  if extra > 0 then
    redis.call('XADD', ledger_stream, '*',
      'request_id', request_id,
      'tenant_id', tenant_id,
      'grant_id', 'OVERDRAFT',
      'event_type', 'OVERDRAFT',
      'delta_tokens', tostring(-extra),
      'ts_ms', tostring(now_ms)
    )
  end
end

redis.call('HSET', resv_key, 'status', 'SETTLED', 'actual_cost', tostring(actual_cost), 'settled_at_ms', tostring(now_ms))
redis.call('ZREM', reaper_zset, tenant_id .. ':' .. request_id)

return {1, 'SETTLED', cjson.encode(summary)}
