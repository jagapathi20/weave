package ownership

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisKV implements KV on Redis. The two scripts run atomically on the
// server, which is what makes "renew only if it is still mine" and "delete
// only if it is still mine" safe: without atomicity there is a window between
// checking the value and acting on it in which the key could expire and be
// taken by another instance.
type RedisKV struct{ rdb *redis.Client }

func NewRedisKV(rdb *redis.Client) *RedisKV { return &RedisKV{rdb: rdb} }

// renewAll: for each key whose current value equals its expected value, reset
// the TTL. ARGV is the expected values (one per key) followed by the TTL in ms.
var renewAllScript = redis.NewScript(`
local out = {}
local ttl = ARGV[#ARGV]
for i = 1, #KEYS do
  if redis.call('GET', KEYS[i]) == ARGV[i] then
    redis.call('PEXPIRE', KEYS[i], ttl)
    out[i] = 1
  else
    out[i] = 0
  end
end
return out
`)

var delIfEqualScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`)

func (k *RedisKV) SetNX(ctx context.Context, key, val string, ttl time.Duration) (bool, error) {
	return k.rdb.SetNX(ctx, key, val, ttl).Result()
}

func (k *RedisKV) Get(ctx context.Context, key string) (string, bool, error) {
	v, err := k.rdb.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return v, true, nil
}

func (k *RedisKV) RenewAll(ctx context.Context, keys, vals []string, ttl time.Duration) ([]bool, error) {
	args := make([]any, 0, len(vals)+1)
	for _, v := range vals {
		args = append(args, v)
	}
	args = append(args, ttl.Milliseconds())

	raw, err := renewAllScript.Run(ctx, k.rdb, keys, args...).Slice()
	if err != nil {
		return nil, err
	}
	if len(raw) != len(keys) {
		return nil, fmt.Errorf("renew script returned %d results for %d keys", len(raw), len(keys))
	}
	out := make([]bool, len(raw))
	for i, v := range raw {
		n, _ := v.(int64)
		out[i] = n == 1
	}
	return out, nil
}

func (k *RedisKV) DelIfEqual(ctx context.Context, key, val string) error {
	return delIfEqualScript.Run(ctx, k.rdb, []string{key}, val).Err()
}
