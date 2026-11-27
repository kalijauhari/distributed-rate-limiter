-- Sliding Window Counter Rate Limiter Lua Script
-- O(1) Memory estimation using two consecutive fixed-window counters
-- KEYS[1]: Hash key (e.g. rl:{tenant:user}:sw)
-- ARGV[1]: Window size in milliseconds (number)
-- ARGV[2]: Limit per window (number)
-- ARGV[3]: Requested permits (number)

local key = KEYS[1]
local window_ms = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])

if window_ms <= 0 then
    window_ms = 1000
end

-- Get Redis server time in milliseconds
local time_res = redis.call('TIME')
local now_sec = tonumber(time_res[1])
local now_usec = tonumber(time_res[2])
local now_ms = (now_sec * 1000) + math.floor(now_usec / 1000)

local window_start = math.floor(now_ms / window_ms) * window_ms

-- Read current hash state: ws (window start), cur (current window count), prev (previous window count)
local data = redis.call('HMGET', key, 'ws', 'cur', 'prev')
local ws
local cur
local prev

if not data[1] then
    -- Brand new key
    ws = window_start
    cur = 0
    prev = 0
else
    ws = tonumber(data[1])
    cur = tonumber(data[2]) or 0
    prev = tonumber(data[3]) or 0

    -- Window rotation logic
    if now_ms < ws then
        -- Clock stepped backwards, protect against negative elapsed time by treating as same window
        ws = window_start
    elseif window_start == ws then
        -- Same window: no rotation required
    elseif window_start == (ws + window_ms) then
        -- Exactly the next window: rotate current into previous
        prev = cur
        cur = 0
        ws = window_start
    elseif window_start > (ws + window_ms) then
        -- Two or more windows have elapsed: clear both counters
        prev = 0
        cur = 0
        ws = window_start
    else
        ws = window_start
    end
end

-- Calculate elapsed fraction in the current window [0.0, 1.0)
local elapsed = math.max(0, now_ms - ws)
local f = math.min(1.0, math.max(0.0, elapsed / window_ms))

-- Weighted estimate: counts from previous window decay linearly as current window progresses
local estimate = (prev * (1.0 - f)) + cur

local allowed = 0
local retry_after_ms = 0
local estimate_after = estimate

if requested > limit then
    -- Single request exceeds window limit entirely
    allowed = 0
    retry_after_ms = window_ms
    estimate_after = estimate
else
    if (estimate + requested) <= limit then
        -- Request permitted: increment current window counter only
        allowed = 1
        cur = cur + requested
        retry_after_ms = 0
        estimate_after = estimate + requested
    else
        -- Request denied: do NOT increment current counter
        allowed = 0
        estimate_after = estimate

        -- Estimate retry_after_ms until enough previous window weight decays
        local time_to_next_window = (ws + window_ms) - now_ms
        if (cur + requested > limit) or (prev <= 0) then
            retry_after_ms = math.max(1, time_to_next_window)
        else
            local target_remaining_prev = limit - requested - cur
            if target_remaining_prev < 0 then
                retry_after_ms = math.max(1, time_to_next_window)
            else
                local target_f = 1.0 - (target_remaining_prev / prev)
                local target_elapsed = target_f * window_ms
                local wait_ms = math.ceil(target_elapsed - elapsed)
                if wait_ms <= 0 then
                    wait_ms = math.max(1, time_to_next_window)
                end
                retry_after_ms = math.min(window_ms, wait_ms)
            end
        end
        retry_after_ms = math.min(window_ms, math.max(1, retry_after_ms))
    end
end

-- Persist updated window state
redis.call('HSET', key, 'ws', tostring(ws), 'cur', tostring(cur), 'prev', tostring(prev))

-- Set TTL: 2x window size to ensure smooth rotation while reclaiming idle memory
redis.call('PEXPIRE', key, window_ms * 2)

local remaining = math.floor(math.max(0, limit - estimate_after))
return { allowed, remaining, math.ceil(retry_after_ms) }
