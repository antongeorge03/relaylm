// Package ratelimit implements per-tenant token buckets.
//
// A bucket holds up to burst tokens and refills at rate tokens per second. Each
// request spends one token; with none left, the caller is told how long to wait.
package ratelimit

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

type Limit struct {
	Rate  float64
	Burst int
}

type Limiter interface {
	// Allow spends one token from key's bucket. When it returns false,
	// retryAfter is the time until a token is available.
	Allow(ctx context.Context, key string, l Limit) (ok bool, retryAfter time.Duration, err error)
}

// Memory keeps buckets in this process. Correct for a single gateway.
type Memory struct {
	mu      sync.Mutex
	buckets map[string]*bucket
	now     func() time.Time
}

type bucket struct {
	tokens float64
	last   time.Time
}

func NewMemory() *Memory { return &Memory{buckets: map[string]*bucket{}, now: time.Now} }

func (m *Memory) Allow(_ context.Context, key string, l Limit) (bool, time.Duration, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	b := m.buckets[key]
	if b == nil {
		b = &bucket{tokens: float64(l.Burst), last: now}
		m.buckets[key] = b
	}
	b.tokens = math.Min(float64(l.Burst), b.tokens+now.Sub(b.last).Seconds()*l.Rate)
	b.last = now
	if b.tokens >= 1 {
		b.tokens--
		return true, 0, nil
	}
	return false, time.Duration((1 - b.tokens) / l.Rate * float64(time.Second)), nil
}

// Redis shares buckets between several gateways.
type Redis struct{ client redis.UniversalClient }

func NewRedis(c redis.UniversalClient) *Redis { return &Redis{client: c} }

// The read-refill-spend sequence must be atomic, or two gateways could spend
// the same token. Redis runs a Lua script as one uninterrupted step. It also
// uses Redis's own clock, so gateways with skewed clocks still agree.
var script = redis.NewScript(`
local rate, burst = tonumber(ARGV[1]), tonumber(ARGV[2])
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + tonumber(t[2]) / 1000
local b = redis.call('HMGET', KEYS[1], 'tokens', 'last')
local tokens = tonumber(b[1]) or burst
local last = tonumber(b[2]) or now
tokens = math.min(burst, tokens + math.max(0, now - last) / 1000 * rate)
local ok, wait = 0, 0
if tokens >= 1 then
  tokens = tokens - 1
  ok = 1
else
  wait = math.ceil((1 - tokens) / rate * 1000)
end
redis.call('HSET', KEYS[1], 'tokens', string.format('%.6f', tokens), 'last', string.format('%.3f', now))
redis.call('PEXPIRE', KEYS[1], math.ceil(burst / rate * 1000) + 1000)
return {ok, wait}
`)

func (r *Redis) Allow(ctx context.Context, key string, l Limit) (bool, time.Duration, error) {
	v, err := script.Run(ctx, r.client, []string{"relaylm:bucket:" + key}, l.Rate, l.Burst).Int64Slice()
	if err != nil {
		return false, 0, err
	}
	return v[0] == 1, time.Duration(v[1]) * time.Millisecond, nil
}
