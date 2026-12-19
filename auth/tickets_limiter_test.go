package auth

import (
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func testRedis(t *testing.T) *redis.Client {
	t.Helper()
	url := os.Getenv("REDIS_TEST_URL")
	if url == "" {
		t.Skip("set REDIS_TEST_URL to run Redis tests")
	}
	o, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(o)
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("REDIS_TEST_URL is set but Redis is unreachable: %v", err)
	}
	t.Cleanup(func() { rdb.Close() })
	return rdb
}

// ticketCase gives a store plus a way to move its clock (memory: fake clock;
// Redis: real sleeping, so tests use short TTLs).
type ticketCase struct {
	name  string
	store TicketStore
	wait  func(d time.Duration)
}

func ticketCases(t *testing.T) []ticketCase {
	clock := &fakeClock{t: t0}
	cases := []ticketCase{{"memory", NewMemoryTicketStore(clock.Now), clock.Advance}}
	if os.Getenv("REDIS_TEST_URL") != "" {
		cases = append(cases, ticketCase{"redis", NewRedisTicketStore(testRedis(t)), time.Sleep})
	}
	return cases
}

func TestTicketStores(t *testing.T) {
	id := Identity{UserID: "user-1", ExpiresAt: time.UnixMilli(1790000000123)}
	for _, c := range ticketCases(t) {
		t.Run(c.name, func(t *testing.T) {
			tk := "ticket-" + randHex(8)
			if err := c.store.Put(ctx, tk, id, time.Minute); err != nil {
				t.Fatal(err)
			}
			got, ok, err := c.store.Take(ctx, tk)
			if err != nil || !ok || got.UserID != id.UserID || !got.ExpiresAt.Equal(id.ExpiresAt) {
				t.Fatalf("Take = %+v %v %v, want %+v (millisecond expiry preserved)", got, ok, err, id)
			}
			if _, ok, _ := c.store.Take(ctx, tk); ok {
				t.Fatal("a ticket was usable twice")
			}
			if _, ok, err := c.store.Take(ctx, "never-issued"); ok || err != nil {
				t.Fatalf("unknown ticket: ok=%v err=%v", ok, err)
			}
		})
	}
}

func TestTicketStoreExpiry(t *testing.T) {
	for _, c := range ticketCases(t) {
		t.Run(c.name, func(t *testing.T) {
			tk := "ticket-" + randHex(8)
			c.store.Put(ctx, tk, Identity{UserID: "u", ExpiresAt: time.Now().Add(time.Hour)}, 300*time.Millisecond)
			c.wait(500 * time.Millisecond)
			if _, ok, _ := c.store.Take(ctx, tk); ok {
				t.Fatal("expired ticket accepted")
			}
		})
	}
}

func TestTicketStoreConcurrentTakeExactlyOne(t *testing.T) {
	for _, c := range ticketCases(t) {
		t.Run(c.name, func(t *testing.T) {
			for round := 0; round < 25; round++ {
				tk := "ticket-" + randHex(8)
				c.store.Put(ctx, tk, Identity{UserID: "u", ExpiresAt: time.Now().Add(time.Hour)}, time.Minute)
				var wins atomic.Int32
				var wg sync.WaitGroup
				start := make(chan struct{})
				for i := 0; i < 40; i++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-start
						if _, ok, err := c.store.Take(ctx, tk); ok && err == nil {
							wins.Add(1)
						}
					}()
				}
				close(start)
				wg.Wait()
				if wins.Load() != 1 {
					t.Fatalf("round %d: %d Takes succeeded, want exactly 1", round, wins.Load())
				}
			}
		})
	}
}

// What a Redis dump or MONITOR would show must not be a usable ticket.
func TestRedisTicketIsNotStoredInPlaintext(t *testing.T) {
	rdb := testRedis(t)
	s := NewRedisTicketStore(rdb)
	tk := "ticket-secret-" + randHex(8)
	s.Put(ctx, tk, Identity{UserID: "u", ExpiresAt: time.Now().Add(time.Hour)}, time.Minute)
	key := ticketKey(tk)
	if strings.Contains(key, tk) {
		t.Fatal("the ticket appears in its Redis key")
	}
	if v, _ := rdb.Get(ctx, key).Result(); strings.Contains(v, tk) {
		t.Fatal("the ticket appears in its Redis value")
	}
	if ttl := rdb.PTTL(ctx, key).Val(); ttl <= 0 || ttl > time.Minute {
		t.Fatalf("ticket TTL = %v, want within (0, 1m]", ttl)
	}
	s.Take(ctx, tk)
}

func TestMemoryTicketStoreIsBounded(t *testing.T) {
	clock := &fakeClock{t: t0}
	s := NewMemoryTicketStore(clock.Now)
	s.max = 50
	id := Identity{UserID: "u", ExpiresAt: t0.Add(time.Hour)}
	for i := 0; i < 50; i++ {
		if err := s.Put(ctx, randHex(6), id, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Put(ctx, "overflow", id, time.Minute); err != ErrBusy {
		t.Fatalf("full store: %v, want ErrBusy", err)
	}
	clock.Advance(2 * time.Minute) // everything expired: the sweep frees room
	if err := s.Put(ctx, "after-sweep", id, time.Minute); err != nil {
		t.Fatalf("after expiry: %v", err)
	}
}

// ---- limiter ------------------------------------------------------------------------

type limiterCase struct {
	name string
	l    Limiter
	wait func(time.Duration)
	// window used by the expiry test (Redis needs real, short windows)
}

func limiterCases(t *testing.T) []limiterCase {
	clock := &fakeClock{t: t0}
	cases := []limiterCase{{"memory", NewMemoryLimiter(clock.Now), clock.Advance}}
	if os.Getenv("REDIS_TEST_URL") != "" {
		cases = append(cases, limiterCase{"redis", NewRedisLimiter(testRedis(t)), time.Sleep})
	}
	return cases
}

func TestLimiterCounting(t *testing.T) {
	for _, c := range limiterCases(t) {
		t.Run(c.name, func(t *testing.T) {
			key := "weave:rl:test:" + randHex(8)
			if n, ttl, err := c.l.Count(ctx, key); n != 0 || ttl != 0 || err != nil {
				t.Fatalf("new key: %d %v %v", n, ttl, err)
			}
			for i := 0; i < 3; i++ {
				if err := c.l.Incr(ctx, key, time.Minute); err != nil {
					t.Fatal(err)
				}
			}
			n, ttl, err := c.l.Count(ctx, key)
			if err != nil || n != 3 || ttl <= 0 || ttl > time.Minute {
				t.Fatalf("Count = %d %v %v, want 3 with 0 < ttl <= 1m", n, ttl, err)
			}
			c.l.Reset(ctx, key)
			if n, _, _ := c.l.Count(ctx, key); n != 0 {
				t.Fatalf("after Reset: %d", n)
			}
		})
	}
}

func TestLimiterWindowExpiresAndIsFixed(t *testing.T) {
	for _, c := range limiterCases(t) {
		t.Run(c.name, func(t *testing.T) {
			key := "weave:rl:test:" + randHex(8)
			c.l.Incr(ctx, key, 600*time.Millisecond)
			c.wait(300 * time.Millisecond)
			c.l.Incr(ctx, key, 600*time.Millisecond) // must NOT extend the window
			_, ttl, _ := c.l.Count(ctx, key)
			if ttl > 400*time.Millisecond {
				t.Fatalf("ttl = %v after a later Incr: the window was extended (want a FIXED window, ~300ms left)", ttl)
			}
			c.wait(400 * time.Millisecond)
			if n, _, _ := c.l.Count(ctx, key); n != 0 {
				t.Fatalf("count = %d after the window ended", n)
			}
			c.l.Incr(ctx, key, time.Minute) // a new window starts cleanly
			if n, _, _ := c.l.Count(ctx, key); n != 1 {
				t.Fatalf("new window count = %d, want 1", n)
			}
		})
	}
}

func TestLimiterConcurrentIncrIsExact(t *testing.T) {
	for _, c := range limiterCases(t) {
		t.Run(c.name, func(t *testing.T) {
			key := "weave:rl:test:" + randHex(8)
			var wg sync.WaitGroup
			for i := 0; i < 100; i++ {
				wg.Add(1)
				go func() { defer wg.Done(); c.l.Incr(ctx, key, time.Minute) }()
			}
			wg.Wait()
			if n, _, _ := c.l.Count(ctx, key); n != 100 {
				t.Fatalf("count = %d, want 100 (lost updates)", n)
			}
		})
	}
}

// The reason Incr is SET NX EX + INCR in one transaction: a counter must never
// exist without an expiry, or its key would block someone forever.
func TestRedisLimiterKeysAlwaysHaveATTL(t *testing.T) {
	rdb := testRedis(t)
	l := NewRedisLimiter(rdb)
	for i := 0; i < 50; i++ {
		key := "weave:rl:test:" + randHex(8)
		l.Incr(ctx, key, time.Minute)
		l.Incr(ctx, key, time.Minute)
		if ttl := rdb.PTTL(ctx, key).Val(); ttl <= 0 {
			t.Fatalf("key %s has PTTL %v (no expiry)", key, ttl)
		}
		rdb.Del(ctx, key)
	}
}
