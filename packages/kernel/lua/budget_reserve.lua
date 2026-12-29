-- budget_reserve.lua
-- Atomic pre-flight dollar cap reservation with TTL expiry cleanup
-- Returns: { ok: 1, reserved: "amount" } or { ok: 0, error: "reason" } or { ok: -1, error: "cache_miss" }

local function hydrate_from_postgres(redis, project_id)
  -- This is called from the TypeScript wrapper when cache miss occurs
  -- The TypeScript layer will hydrate budget:cap and budget:settled from Postgres
  return nil
end

-- Keys:
-- budget:cap:{project_id} = total dollar cap (string)
-- budget:settled:{project_id} = already settled amount (string)
-- budget:reserved:{project_id} = currently reserved amount (string)
-- budget:reservations:{project_id} = hash of reservation_id -> {amount, expires_at, worker_id}

local project_id = KEYS[1]
local amount = tonumber(ARGV[1])
local reservation_id = ARGV[2]
local ttl_seconds = tonumber(ARGV[3])
local worker_id = ARGV[4]

local cap_key = 'budget:cap:' .. project_id
local settled_key = 'budget:settled:' .. project_id
local reserved_key = 'budget:reserved:' .. project_id
local reservations_key = 'budget:reservations:' .. project_id

-- Check if cap exists (cache miss -> return -1 for Postgres hydration)
local cap = redis.call('GET', cap_key)
if not cap then
  return cjson.encode({ ok = -1, error = 'cache_miss' })
end

cap = tonumber(cap)
local settled = tonumber(redis.call('GET', settled_key) or '0')
local reserved = tonumber(redis.call('GET', reserved_key) or '0')

local available = cap - settled - reserved
if available < amount then
  return cjson.encode({ ok = 0, error = 'budget_exceeded', available = available, requested = amount })
end

-- Reserve the amount
local new_reserved = reserved + amount
redis.call('SET', reserved_key, tostring(new_reserved))

-- Store reservation with TTL
local expires_at = tonumber(redis.call('TIME')[1]) + ttl_seconds
local reservation_data = cjson.encode({
  amount = amount,
  expires_at = expires_at,
  worker_id = worker_id
})
redis.call('HSET', reservations_key, reservation_id, reservation_data)
redis.call('EXPIRE', reservations_key, ttl_seconds + 60) -- buffer

-- Also set TTL on the reserved key to auto-cleanup if worker crashes
redis.call('EXPIRE', reserved_key, ttl_seconds + 60)

return cjson.encode({ ok = 1, reserved = tostring(amount), new_reserved = tostring(new_reserved) })