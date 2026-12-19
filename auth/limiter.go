package auth

import (
	"context"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Limiter counts events per key in fixed windows. The window starts at the
// first event and the counter vanishes when it ends.
type Limiter interface {
	// Count returns how many events the key has now and how long until it resets.
	Count(ctx context.Context, key string) (n int, ttl time.Duration, err error)
	// Incr records one event, starting the window if the key is new.
	Incr(ctx context.Context, key string, window time.Duration) error
	Reset(ctx context.Context, key string) error
}

// ---- memory ----------------------------------------------------------------

type memCounter struct {
	n       int
	expires time.Time
}

type MemoryLimiter struct {
	mu  sync.Mutex
	m   map[string]*memCounter
	now func() time.Time
}

func NewMemoryLimiter(now func() time.Time) *MemoryLimiter {
	if now == nil {
		now = time.Now
	}
	return &MemoryLimiter{m: map[string]*memCounter{}, now: now}
}

func (l *MemoryLimiter) Count(_ context.Context, key string) (int, time.Duration, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	c, ok := l.m[key]
	if !ok || !c.expires.After(l.now()) {
		delete(l.m, key)
		return 0, 0, nil
	}
	return c.n, c.expires.Sub(l.now()), nil
}

func (l *MemoryLimiter) Incr(_ context.Context, key string, window time.Duration) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	if len(l.m) > 50000 { // bound memory: drop expired counters
		for k, c := range l.m {
			if !c.expires.After(now) {
				delete(l.m, k)
			}
		}
	}
	c, ok := l.m[key]
	if !ok || !c.expires.After(now) {
		c = &memCounter{expires: now.Add(window)}
		l.m[key] = c
	}
	c.n++
	return nil
}

func (l *MemoryLimiter) Reset(_ context.Context, key string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.m, key)
	return nil
}

// ---- redis -----------------------------------------------------------------

type RedisLimiter struct{ rdb redis.Cmdable }

func NewRedisLimiter(rdb redis.Cmdable) *RedisLimiter { return &RedisLimiter{rdb: rdb} }

func (l *RedisLimiter) Count(ctx context.Context, key string) (int, time.Duration, error) {
	pipe := l.rdb.Pipeline()
	get := pipe.Get(ctx, key)
	ttl := pipe.PTTL(ctx, key)
	if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
		return 0, 0, err
	}
	n, err := get.Int()
	if err == redis.Nil {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	d := ttl.Val()
	if d < 0 { // key with no expiry cannot happen via Incr, but never report "forever"
		d = 0
	}
	return n, d, nil
}

// Incr is SET key 0 NX EX window + INCR inside MULTI/EXEC. The obvious
// INCR-then-EXPIRE has a gap: if the process dies between the two commands the
// counter has no TTL and the key is blocked forever.
func (l *RedisLimiter) Incr(ctx context.Context, key string, window time.Duration) error {
	_, err := l.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.SetNX(ctx, key, 0, window)
		p.Incr(ctx, key)
		return nil
	})
	return err
}

func (l *RedisLimiter) Reset(ctx context.Context, key string) error {
	return l.rdb.Del(ctx, key).Err()
}
