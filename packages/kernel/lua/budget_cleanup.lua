-- budget_cleanup.lua
-- Clean up expired reservations (called periodically or on cache miss)
-- Returns: { ok: 1, cleaned: count }

local project_id = KEYS[1]

local reserved_key = 'budget:reserved:' .. project_id
local reservations_key = 'budget:reservations:' .. project_id

local now = tonumber(redis.call('TIME')[1])
local reservations = redis.call('HGETALL', reservations_key)

local cleaned = 0
local total_released = 0

for i = 1, #reservations, 2 do
  local reservation_id = reservations[i]
  local reservation_data = reservations[i + 1]
  local reservation = cjson.decode(reservation_data)
  
  if reservation.expires_at and reservation.expires_at < now then
    local amount = tonumber(reservation.amount)
    total_released = total_released + amount
    redis.call('HDEL', reservations_key, reservation_id)
    cleaned = cleaned + 1
  end
end

if total_released > 0 then
  local current_reserved = tonumber(redis.call('GET', reserved_key) or '0')
  local new_reserved = current_reserved - total_released
  if new_reserved < 0 then new_reserved = 0 end
  redis.call('SET', reserved_key, tostring(new_reserved))
end

return cjson.encode({ ok = 1, cleaned = cleaned, released = tostring(total_released) })