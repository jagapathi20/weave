package store

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// REDIS_TEST_URL=redis://localhost:6379 go test ./store
func TestRedisCache(t *testing.T) {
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
	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("REDIS_TEST_URL is set but Redis is unreachable: %v", err)
	}

	c := NewRedisCache(rdb)
	key := fmt.Sprintf("snap:test-%d", time.Now().UnixNano())
	t.Cleanup(func() { rdb.Del(ctx, key) })

	if _, hit, err := c.Get(ctx, key); hit || err != nil {
		t.Fatalf("missing key: hit=%v err=%v, want a clean miss", hit, err)
	}
	payload := []byte{0x1f, 0x8b, 0x00, 0xff, 'b', 'i', 'n'} // binary-safe
	if err := c.Set(ctx, key, payload, time.Minute); err != nil {
		t.Fatal(err)
	}
	got, hit, err := c.Get(ctx, key)
	if err != nil || !hit || string(got) != string(payload) {
		t.Fatalf("round trip: hit=%v err=%v got=%v", hit, err, got)
	}
	if ttl := rdb.TTL(ctx, key).Val(); ttl <= 0 || ttl > time.Minute {
		t.Fatalf("ttl = %v, want it to be set (<= 1m)", ttl)
	}

	// And a full Store over the real cache.
	s := New(NewMemoryBlob(), c)
	ops, del := sampleSnapshot(t)
	docID := fmt.Sprintf("test-%d", time.Now().UnixNano())
	t.Cleanup(func() { rdb.Del(ctx, cacheKey(docID)) })
	if err := s.Save(ctx, docID, ops, del); err != nil {
		t.Fatal(err)
	}
	if got, _, err := s.Load(ctx, docID); err != nil || len(got) != len(ops) {
		t.Fatalf("store over redis: got %d err=%v", len(got), err)
	}
}
