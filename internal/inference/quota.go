package inference

import (
	"context"
	"time"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/redis/go-redis/v9"
)

// dualTokenBucketScript atomically enforces smooth continuous RPM and TPM token
// buckets using the Redis server clock, preventing fixed-window boundary spikes.
// Returns 0 when admitted, or the exact wait duration in milliseconds otherwise.
var dualTokenBucketScript = redis.NewScript(`
local t = redis.call('TIME')
local now_us = tonumber(t[1]) * 1000000 + tonumber(t[2])
local rpm = tonumber(ARGV[1])
local tpm = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])

-- Reserve one second of transit jitter without reducing steady refill rates.
local req_cap = rpm
if rpm > 60 then req_cap = math.max(1.0, rpm - (rpm / 60.0)) end
local tok_cap = tpm
if tpm > 60 then tok_cap = math.max(cost, tpm - (tpm / 60.0)) end

local row = redis.call('HMGET', KEYS[1], 'ts_us', 'req', 'tok')
local req_tokens = req_cap
local tok_tokens = tok_cap
if row[1] then
  local elapsed = (now_us - tonumber(row[1])) / 1000000.0
  if elapsed < 0 then elapsed = 0 end
  req_tokens = math.min(req_cap, tonumber(row[2]) + elapsed * (rpm / 60.0))
  tok_tokens = math.min(tok_cap, tonumber(row[3]) + elapsed * (tpm / 60.0))
end

if req_tokens < 1.0 or tok_tokens < cost then
  local wait_req = 0.0
  local wait_tok = 0.0
  if req_tokens < 1.0 then
    wait_req = (1.0 - req_tokens) / (rpm / 60.0)
  end
  if tok_tokens < cost then
    wait_tok = (cost - tok_tokens) / (tpm / 60.0)
  end
  return math.max(1, math.ceil(math.max(wait_req, wait_tok) * 1000.0))
end

redis.call('HSET', KEYS[1], 'ts_us', now_us, 'req', req_tokens - 1.0, 'tok', tok_tokens - cost)
redis.call('EXPIRE', KEYS[1], 120)
return 0
`)

// QuotaLimiter decides whether a model request may start immediately or must wait.
type QuotaLimiter interface {
	Reserve(ctx context.Context, provider, modelID string, limits model.Limits, tokens int) (time.Duration, error)
}

// RedisQuotaLimiter enforces distributed RPM + TPM token buckets via Lua.
type RedisQuotaLimiter struct {
	Client *redis.Client
}

func (r RedisQuotaLimiter) Reserve(ctx context.Context, provider, modelID string, limits model.Limits, tokens int) (time.Duration, error) {
	key := "inference:quota:" + provider + ":" + modelID
	waitMS, err := dualTokenBucketScript.Run(ctx, r.Client, []string{key}, limits.RPM, limits.TPM, tokens).Int64()
	return time.Duration(waitMS) * time.Millisecond, err
}
