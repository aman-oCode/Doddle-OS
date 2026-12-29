-- budget_settle.lua
-- Atomic actual-cost settlement and reservation release
-- Returns: { ok: 1, settled: "amount", released: "amount" } or { ok: 0, error: "reason" } or { ok: -1, error: "cache_miss" }

local project_id = KEYS[1]
local actual_amount = tonumber(ARGV[1])
local reservation_id = ARGV[2]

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

-- Get the reservation
local reservation_data = redis.call('HGET', reservations_key, reservation_id)
if not reservation_data then
  return cjson.encode({ ok = 0, error = 'reservation_not_found' })
end

local reservation = cjson.decode(reservation_data)
local reserved_amount = tonumber(reservation.amount)

-- Calculate new values
local settled = tonumber(redis.call('GET', settled_key) or '0')
local reserved = tonumber(redis.call('GET', reserved_key) or '0')

local new_settled = settled + actual_amount
local new_reserved = reserved - reserved_amount

if new_reserved < 0 then
  new_reserved = 0
end

-- Validate BEFORE mutating Redis state
if new_settled > cap then
  return cjson.encode({ ok = 0, error = 'cap_exceeded_on_settle', settled = tostring(new_settled), cap = tostring(cap) })
end

-- Update settled and reserved (only after validation passes)
redis.call('SET', settled_key, tostring(new_settled))
redis.call('SET', reserved_key, tostring(new_reserved))

-- Remove reservation
redis.call('HDEL', reservations_key, reservation_id)

return cjson.encode({
  ok = 1,
  settled = tostring(actual_amount),
  released = tostring(reserved_amount),
  new_settled = tostring(new_settled),
  new_reserved = tostring(new_reserved)
})