-- Token Bucket Rate Limiter Lua Script
-- Atomic execution using Redis server time (redis.call('TIME'))
-- KEYS[1]: Bucket key (e.g. rl:{tenant:user}:tb)
-- ARGV[1]: Bucket capacity (burst limit, number)
-- ARGV[2]: Refill rate per second (number)
-- ARGV[3]: Requested permits (number)

local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_per_sec = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])

if refill_per_sec <= 0 then
    refill_per_sec = 1.0
end

-- Get Redis server time in milliseconds
local time_res = redis.call('TIME')
local now_sec = tonumber(time_res[1])
local now_usec = tonumber(time_res[2])
local now_ms = (now_sec * 1000) + math.floor(now_usec / 1000)

-- Fetch current bucket state
local data = redis.call('HMGET', key, 'tokens', 'last_refill_ms')
local tokens
local last_refill_ms

if not data[1] or not data[2] then
    -- Initial state: bucket starts completely full
    tokens = capacity
    last_refill_ms = now_ms
else
    tokens = tonumber(data[1])
    last_refill_ms = tonumber(data[2])
    
    -- Calculate lazy refill from elapsed time
    local elapsed_ms = math.max(0, now_ms - last_refill_ms)
    local refill_tokens = (elapsed_ms * refill_per_sec) / 1000.0
    tokens = math.min(capacity, tokens + refill_tokens)
    last_refill_ms = now_ms
end

local allowed = 0
local retry_after_ms = 0

if requested > capacity then
    -- Request exceeds maximum bucket capacity, deny without dividing by zero
    allowed = 0
    tokens = tokens -- tokens unchanged
    retry_after_ms = math.ceil((capacity * 1000.0) / refill_per_sec)
elseif tokens >= requested then
    -- Sufficient tokens available
    tokens = tokens - requested
    allowed = 1
    retry_after_ms = 0
else
    -- Insufficient tokens
    allowed = 0
    local deficit = requested - tokens
    retry_after_ms = math.ceil((deficit * 1000.0) / refill_per_sec)
end

-- Save updated bucket state
redis.call('HSET', key, 'tokens', tostring(tokens), 'last_refill_ms', tostring(last_refill_ms))

-- Set TTL: 2x time required to fully refill the bucket, at least 1000 ms
local fill_time_ms = math.ceil((capacity / refill_per_sec) * 1000.0)
local ttl_ms = math.max(1000, fill_time_ms * 2)
redis.call('PEXPIRE', key, ttl_ms)

return { allowed, math.floor(tokens), retry_after_ms }
