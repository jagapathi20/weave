package bus

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// These tests need a real Redis:
//
//	REDIS_TEST_URL=redis://localhost:6379 go test ./bus
func redisForTest(t *testing.T) *redis.Client {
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
	t.Cleanup(func() { rdb.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("REDIS_TEST_URL is set but Redis is unreachable: %v\n"+
			"start one (e.g. `docker run -d -p 6379:6379 redis:7`) or unset REDIS_TEST_URL to skip these tests", err)
	}
	return rdb
}

func mustSubscribe(t *testing.T, b Bus, doc string) Subscription {
	t.Helper()
	sub, err := b.Subscribe(context.Background(), doc)
	if err != nil {
		t.Fatalf("subscribe %s: %v", doc, err)
	}
	t.Cleanup(func() { sub.Close() })
	return sub
}

func uniq(name string) string { return fmt.Sprintf("%s-%d", name, time.Now().UnixNano()) }

func recvWithin(t *testing.T, s Subscription, d time.Duration) ([]byte, bool) {
	t.Helper()
	select {
	case m, ok := <-s.C():
		return m.Payload, ok
	case <-time.After(d):
		return nil, false
	}
}

func TestRedis_DeliversToOthersNotSelf(t *testing.T) {
	rdb := redisForTest(t)
	ctx := context.Background()
	doc := uniq("self")
	a, b := NewRedisBus(rdb, "A"), NewRedisBus(rdb, "B")

	subA := mustSubscribe(t, a, doc)
	subB := mustSubscribe(t, b, doc)

	if err := a.Publish(ctx, doc, Message{Payload: []byte(`{"hello":1}`)}); err != nil {
		t.Fatal(err)
	}
	if m, ok := recvWithin(t, subB, 2*time.Second); !ok || string(m) != `{"hello":1}` {
		t.Fatalf("B got %q ok=%v", m, ok)
	}
	if m, ok := recvWithin(t, subA, 300*time.Millisecond); ok {
		t.Fatalf("A received its own message back: %q", m)
	}
}

// The trace id crosses Redis beside the payload, and the payload arrives
// unchanged (local clients get exactly these bytes, without the trace).
func TestRedis_CarriesTheTrace(t *testing.T) {
	rdb := redisForTest(t)
	doc := uniq("trace")
	a, b := NewRedisBus(rdb, "A"), NewRedisBus(rdb, "B")
	subB := mustSubscribe(t, b, doc)
	if err := a.Publish(context.Background(), doc, Message{Payload: []byte(`{"k":"v"}`), Trace: "t-9"}); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-subB.C():
		if m.Trace != "t-9" || string(m.Payload) != `{"k":"v"}` {
			t.Fatalf("got %+v", m)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("nothing received")
	}
}

func TestRedis_PerDocumentChannels(t *testing.T) {
	rdb := redisForTest(t)
	ctx := context.Background()
	docX, docY := uniq("x"), uniq("y")
	a, b := NewRedisBus(rdb, "A"), NewRedisBus(rdb, "B")

	subB := mustSubscribe(t, b, docX)
	if err := a.Publish(ctx, docY, Message{Payload: []byte(`"other doc"`)}); err != nil {
		t.Fatal(err)
	}
	if m, ok := recvWithin(t, subB, 300*time.Millisecond); ok {
		t.Fatalf("subscriber of docX received docY traffic: %q", m)
	}
}

func TestRedis_PreservesPublishOrder(t *testing.T) {
	rdb := redisForTest(t)
	ctx := context.Background()
	doc := uniq("order")
	a, b := NewRedisBus(rdb, "A"), NewRedisBus(rdb, "B")
	subB := mustSubscribe(t, b, doc)

	const n = 500
	for i := 0; i < n; i++ {
		if err := a.Publish(ctx, doc, Message{Payload: []byte(fmt.Sprintf(`%d`, i))}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < n; i++ {
		m, ok := recvWithin(t, subB, 2*time.Second)
		if !ok || string(m) != fmt.Sprint(i) {
			t.Fatalf("message %d: got %q ok=%v", i, m, ok)
		}
	}
}

// Subscribe must not return before Redis has registered the subscription:
// publish IMMEDIATELY after it returns, many times, and never miss one.
func TestRedis_SubscribeReturnsAfterConfirmation(t *testing.T) {
	rdb := redisForTest(t)
	ctx := context.Background()
	a, b := NewRedisBus(rdb, "A"), NewRedisBus(rdb, "B")

	for i := 0; i < 200; i++ {
		doc := uniq(fmt.Sprintf("ack%d", i))
		sub, err := b.Subscribe(ctx, doc)
		if err != nil {
			t.Fatal(err)
		}
		if err := a.Publish(ctx, doc, Message{Payload: []byte(`1`)}); err != nil {
			t.Fatal(err)
		}
		if _, ok := recvWithin(t, sub, 2*time.Second); !ok {
			t.Fatalf("iteration %d: message published right after Subscribe returned was lost", i)
		}
		sub.Close()
	}
}

// Documents the property the whole bootstrap design exists to handle.
func TestRedis_NoReplayForLateSubscribers(t *testing.T) {
	rdb := redisForTest(t)
	ctx := context.Background()
	doc := uniq("late")
	a, b := NewRedisBus(rdb, "A"), NewRedisBus(rdb, "B")

	if err := a.Publish(ctx, doc, Message{Payload: []byte(`"before"`)}); err != nil {
		t.Fatal(err)
	}
	sub := mustSubscribe(t, b, doc)
	if m, ok := recvWithin(t, sub, 300*time.Millisecond); ok {
		t.Fatalf("late subscriber was replayed %q; pub/sub is supposed to have no history", m)
	}
}
