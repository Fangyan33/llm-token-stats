package redis

import (
	"strings"
)

// Atomic policy selection, lease accounting and lifecycle scripts.
const (
	acquireScript = `-- acquire_with_config.lua (ZSET model)
-- KEYS[1]: specific service-port config (empty when there is no API key)
-- KEYS[2]: specific service-port leases
-- KEYS[3]: lease pointer
-- KEYS[4]: service-port shared config (empty API key hash)
-- KEYS[5]: service-port shared leases
-- ARGV[1]: lease_ttl_ms
-- ARGV[2]: lease_id

-- ARGV[3]: minute of day in UTC+08:00 at HTTP request arrival

local function minute(value)
    if type(value) ~= 'string' or not string.match(value, '^%d%d:%d%d$') then
        return nil
    end
    local hour = tonumber(string.sub(value, 1, 2))
    local min = tonumber(string.sub(value, 4, 5))
    if hour < 24 and min < 60 then
        return hour * 60 + min
    end
end

local function valid_limit(limit)
    return type(limit) == 'string' and (limit == '0' or string.match(limit, '^[1-9][0-9]*$'))
        and (#limit < 19 or (#limit == 19 and limit <= '9223372036854775807'))
end

local function active_limit(config, now)
    if config[1] == 'false' or not config[1] then
        return nil
    end
    if config[1] ~= 'true' then
        return nil, 'invalid enabled'
    end
    if not config[2] then
        local raw = config[3] or ''
        if raw == '0' or not valid_limit(raw) then
            return nil, 'invalid max_concurrent'
        end
        return raw
    end

    local ok, periods = pcall(cjson.decode, config[2])
    if not ok or type(periods) ~= 'table' or #periods == 0 then
        return nil, 'invalid periods'
    end
    local windows = {}
    local function add_window(from, to, limit)
        table.insert(windows, {from, to, limit})
    end
    for _, period in ipairs(periods) do
        if type(period) ~= 'table' then
            return nil, 'invalid period'
        end
        local limit = period.max_concurrent
        if not valid_limit(limit) then
            return nil, 'invalid period limit'
        end
        for field, _ in pairs(period) do
            if field ~= 'start' and field ~= 'end' and field ~= 'max_concurrent' then
                return nil, 'invalid period field'
            end
        end
        if period.start == nil and period['end'] == nil then
            add_window(0, 1440, limit)
        else
            local from = minute(period.start)
            local to = minute(period['end'])
            if not from or not to or from == to then
                return nil, 'invalid period times'
            end
            if from > to then
                if to > 0 then
                    add_window(0, to, limit)
                end
                to = 1440
            end
            add_window(from, to, limit)
        end
    end
    table.sort(windows, function(a, b) return a[1] < b[1] end)
    local previous_end = 0
    local limit = nil
    for _, window in ipairs(windows) do
        if window[1] < previous_end then
            return nil, 'overlapping periods'
        end
        previous_end = window[2]
        if window[1] <= now and now < window[2] then
            limit = window[3]
        end
    end
    return limit
end

local function read_config(key)
    local fields = redis.call('HMGET', key, 'enabled', 'periods', 'max_concurrent')
    if not fields[1] and redis.call('EXISTS', key) == 1 then
        return nil, 'missing enabled'
    end
    return fields
end

local function invalid_config(message)
    return cjson.encode({allowed = false, reason = 'invalid_config', message = message})
end

-- A Redis retry with the same lease ID must never consume a second slot.
if redis.call('GET', KEYS[3]) then
    return cjson.encode({allowed = true, lease_id = ARGV[2]})
end

-- A missing shared rule makes all independent rules on this port inactive.
local shared, err = read_config(KEYS[4])
if err then
    return invalid_config(err)
end
if not shared[1] then
    return cjson.encode({allowed = true})
end
local policy_minute = tonumber(ARGV[3])
local shared_limit, shared_err = active_limit(shared, policy_minute)
if shared_err then
    return invalid_config(shared_err)
end
local independent_limit = nil
if KEYS[1] ~= "" then
    local independent, config_err = read_config(KEYS[1])
    if config_err then
        return invalid_config(config_err)
    end
    independent_limit, err = active_limit(independent, policy_minute)
    if err then
        return invalid_config(err)
    end
end
if not independent_limit and not shared_limit then
    return cjson.encode({allowed = true})
end

local redis_time = redis.call('TIME')
local now_ms = tonumber(redis_time[1]) * 1000 + math.floor(tonumber(redis_time[2]) / 1000)
local lease_ttl_ms = tonumber(ARGV[1])
local lease_id = ARGV[2]

local function acquire(leases_key, limit)
    redis.call('ZREMRANGEBYSCORE', leases_key, '-inf', now_ms)
    local current = redis.call('ZCARD', leases_key)
    if current >= tonumber(limit) then
        return {allowed = false, reason = 'limit_exceeded', max_concurrent = limit, current_count = current, message = 'Concurrent limit exceeded'}
    end
    redis.call('ZADD', leases_key, now_ms + lease_ttl_ms, lease_id)
    redis.call('SET', KEYS[3], leases_key, 'PX', lease_ttl_ms)
    return {allowed = true, lease_id = lease_id, max_concurrent = limit, current_count = current + 1}
end

local result = nil
if independent_limit then
    result = acquire(KEYS[2], independent_limit)
end
if shared_limit and (not result or not result.allowed) then
    result = acquire(KEYS[5], shared_limit)
end
return cjson.encode(result)
`

	releaseScript = `-- release_with_lease.lua (ZSET model)
-- KEYS[1]: lease_key  (rl:conn:v2:lease:<lease_id>)
-- ARGV[1]: lease_id

local leases_key = redis.call('GET', KEYS[1])
if not leases_key then
    return cjson.encode({released = false, reason = "lease_not_found", message = "Lease not found or already expired"})
end

redis.call('DEL', KEYS[1])
redis.call('ZREM', leases_key, ARGV[1])
local current = redis.call('ZCARD', leases_key)

return cjson.encode({released = true, current_count = current})
`

	renewScript = `-- renew_with_lease.lua (ZSET model)
-- KEYS[1]: lease_key (rl:conn:v2:lease:<lease_id>)
-- ARGV[1]: lease_id
-- ARGV[2]: lease_ttl_ms

local leases_key = redis.call('GET', KEYS[1])
if not leases_key then
    return cjson.encode({renewed = false, reason = "lease_not_found"})
end

local redis_time = redis.call('TIME')
local now_ms = tonumber(redis_time[1]) * 1000 + math.floor(tonumber(redis_time[2]) / 1000)
local score = redis.call('ZSCORE', leases_key, ARGV[1])
if not score or tonumber(score) <= now_ms then
    redis.call('DEL', KEYS[1])
    redis.call('ZREM', leases_key, ARGV[1])
    return cjson.encode({renewed = false, reason = "lease_not_found"})
end

-- A repeated renew must never shorten a lease that was already extended.
local expire_at = math.max(tonumber(score), now_ms + tonumber(ARGV[2]))
redis.call('ZADD', leases_key, 'XX', expire_at, ARGV[1])
redis.call('PEXPIRE', KEYS[1], expire_at - now_ms)
return cjson.encode({renewed = true})
`

	listConfigsScript = `-- list_configs.lua
-- KEYS[1]: pattern (rl:conn:v2:service:config:*)
-- ARGV[1]: cursor
-- ARGV[2]: count

local cursor = ARGV[1]
local count = tonumber(ARGV[2]) or 100

local result = redis.call('SCAN', cursor, 'MATCH', KEYS[1], 'COUNT', count)
local new_cursor = result[1]
local keys = result[2]

local configs = {}
for i, key in ipairs(keys) do
    local config = redis.call('HGETALL', key)
    if #config > 0 then
        local item = { key = key }
        for j = 1, #config, 2 do
            item[config[j]] = config[j + 1]
        end
        table.insert(configs, item)
    end
end

return cjson.encode({cursor = new_cursor, configs = configs})
`
)

// GetAcquireScript 返回 acquire 脚本内容
func GetAcquireScript() string {
	return strings.TrimSpace(acquireScript)
}

func GetReleaseScript() string {
	return strings.TrimSpace(releaseScript)
}

func GetRenewScript() string {
	return strings.TrimSpace(renewScript)
}

func GetListConfigsScript() string {
	return strings.TrimSpace(listConfigsScript)
}
