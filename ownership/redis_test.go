package ownership

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// REDIS_TEST_URL=redis://localhost:6379 go test ./ownership
func redisKV(t *testing.T) *RedisKV {
	t.Helper()
	url := os.Getenv("REDIS_TEST_URL")
	if url == "" {
		t.Skip("set REDIS_TEST_URL to run against a real Redis")
	}
	o, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(o)
	t.Cleanup(func() { rdb.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("REDIS_TEST_URL is set but Redis is unreachable: %v", err)
	}
	return NewRedisKV(rdb)
}

func uniq(s string) string { return fmt.Sprintf("%s-%d", s, time.Now().UnixNano()) }

func TestRedisKVPrimitives(t *testing.T) {
	kv := redisKV(t)
	ctx := context.Background()
	k1, k2 := "owner:doc:"+uniq("a"), "owner:doc:"+uniq("b")
	t.Cleanup(func() { kv.DelIfEqual(ctx, k1, "v1"); kv.DelIfEqual(ctx, k2, "v2") })

	if ok, err := kv.SetNX(ctx, k1, "v1", time.Minute); err != nil || !ok {
		t.Fatalf("first SetNX: %v %v", ok, err)
	}
	if ok, _ := kv.SetNX(ctx, k1, "other", time.Minute); ok {
		t.Fatal("second SetNX must fail while the key exists")
	}
	if v, found, _ := kv.Get(ctx, k1); !found || v != "v1" {
		t.Fatalf("Get = %q %v", v, found)
	}
	if _, found, err := kv.Get(ctx, "owner:doc:"+uniq("missing")); found || err != nil {
		t.Fatalf("missing key: found=%v err=%v", found, err)
	}

	kv.SetNX(ctx, k2, "v2", time.Minute)
	// k1 matches, k2 deliberately does not
	res, err := kv.RenewAll(ctx, []string{k1, k2}, []string{"v1", "WRONG"}, 5*time.Minute)
	if err != nil || len(res) != 2 || !res[0] || res[1] {
		t.Fatalf("RenewAll = %v, %v; want [true false]", res, err)
	}
	if ttl := kv.rdb.PTTL(ctx, k1).Val(); ttl < 4*time.Minute {
		t.Fatalf("matching key was not renewed (pttl %v)", ttl)
	}
	if ttl := kv.rdb.PTTL(ctx, k2).Val(); ttl > 90*time.Second {
		t.Fatalf("non-matching key must NOT be renewed (pttl %v)", ttl)
	}

	kv.DelIfEqual(ctx, k1, "NOT-MINE")
	if _, found, _ := kv.Get(ctx, k1); !found {
		t.Fatal("DelIfEqual deleted a key whose value did not match")
	}
	kv.DelIfEqual(ctx, k1, "v1")
	if _, found, _ := kv.Get(ctx, k1); found {
		t.Fatal("DelIfEqual did not delete a matching key")
	}
}

// The whole scenario against real Redis: owner, redirect info, crash, expiry, takeover.
func TestRedisRegistryEndToEnd(t *testing.T) {
	kv := redisKV(t)
	doc := uniq("e2e")
	a := New(kv, Info{ID: "A", URL: "wss://a"}, fast)
	b := New(kv, Info{ID: "B", URL: "wss://b"}, fast)
	t.Cleanup(func() { a.Close(context.Background()); b.Close(context.Background()) })
	ctx := context.Background()

	la, _, err := a.Acquire(ctx, doc)
	if err != nil || la == nil {
		t.Fatalf("A: %v", err)
	}
	if l, owner, _ := b.Acquire(ctx, doc); l != nil || owner == nil || owner.ID != "A" || owner.URL != "wss://a" {
		t.Fatalf("B should be told A owns it, got lease=%v owner=%v", l, owner)
	}

	time.Sleep(3 * fast.TTL) // heartbeat must keep it alive on real Redis too
	if isLost(la) {
		t.Fatal("healthy owner lost its lease on real Redis")
	}

	a.Abandon() // crash
	time.Sleep(fast.TTL + 200*time.Millisecond)
	lb, _, err := b.Acquire(ctx, doc)
	if err != nil || lb == nil {
		t.Fatalf("B could not take over after A's key expired: %v", err)
	}
	lb.Release(ctx)
}
