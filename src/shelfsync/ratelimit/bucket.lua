-- Token bucket shared by every process through one Redis hash.
-- KEYS[1] is the bucket key. ARGV: capacity, rate_per_sec, cost.
-- Returns 0 when the cost was taken, otherwise the wait in whole milliseconds.

local capacity = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])

-- The Redis server clock, not the caller's, so processes on different hosts agree.
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts_ms')
local tokens = tonumber(state[1])
local ts_ms = tonumber(state[2])
if tokens == nil or ts_ms == nil then
  tokens = capacity
  ts_ms = now_ms
end

local elapsed_ms = math.max(0, now_ms - ts_ms)
tokens = math.min(capacity, tokens + elapsed_ms * rate / 1000)

local wait_ms = 0
if tokens >= cost then
  tokens = tokens - cost
else
  -- Round up so that waiting the returned time always leaves enough tokens.
  wait_ms = math.max(1, math.ceil((cost - tokens) * 1000 / rate))
end

redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts_ms', now_ms)
-- An idle bucket is full again after capacity / rate seconds; keep its state for twice that.
redis.call('PEXPIRE', KEYS[1], math.ceil(2 * capacity * 1000 / rate))

return wait_ms
