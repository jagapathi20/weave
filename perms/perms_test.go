package perms

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func fired(w *Watch) bool {
	select {
	case <-w.C:
		return true
	default:
		return false
	}
}

func waitFire(t *testing.T, w *Watch, d time.Duration) bool {
	t.Helper()
	select {
	case <-w.C:
		return true
	case <-time.After(d):
		return false
	}
}

func TestDispatchRoutesByDocumentAndUser(t *testing.T) {
	r := NewRouter()
	aliceD1 := r.Watch("d1", "alice")
	aliceD1b := r.Watch("d1", "alice") // a second tab
	bobD1 := r.Watch("d1", "bob")
	aliceD2 := r.Watch("d2", "alice")

	r.Dispatch(Event{DocID: "d1", UserID: "alice"})
	if !fired(aliceD1) || !fired(aliceD1b) || fired(bobD1) || fired(aliceD2) {
		t.Fatal("a user-specific event must reach exactly that user's watches on that document")
	}

	r.Dispatch(Event{DocID: "d1", UserID: AllUsers})
	if !fired(aliceD1) || !fired(aliceD1b) || !fired(bobD1) || fired(aliceD2) {
		t.Fatal("an AllUsers event must reach everyone on that document and nobody on another")
	}

	r.Dispatch(Event{DocID: "nope", UserID: "alice"})
	r.Dispatch(Event{DocID: "d1", UserID: "carol"})
	if fired(aliceD1) || fired(bobD1) || fired(aliceD2) {
		t.Fatal("events for unknown documents or users must reach nobody")
	}
}

func TestResyncEventReachesEveryWatch(t *testing.T) {
	r := NewRouter()
	ws := []*Watch{r.Watch("d1", "a"), r.Watch("d2", "b"), r.Watch("d3", "c")}
	r.Dispatch(Event{})
	for i, w := range ws {
		if !fired(w) {
			t.Errorf("watch %d missed the resync", i)
		}
	}
}

// A burst collapses into ONE pending signal: the re-check reads current state,
// so one is enough, and the sender must never block on a slow reader.
func TestBurstsCoalesceAndNeverBlock(t *testing.T) {
	r := NewRouter()
	w := r.Watch("d", "u")
	done := make(chan struct{})
	go func() {
		for i := 0; i < 10000; i++ {
			r.Dispatch(Event{DocID: "d", UserID: "u"})
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Dispatch blocked on a reader that never reads")
	}
	n := 0
	for fired(w) {
		n++
	}
	if n != 1 {
		t.Fatalf("%d pending signals after a burst, want exactly 1", n)
	}
}

func TestStopRemovesTheWatch(t *testing.T) {
	r := NewRouter()
	w := r.Watch("d", "u")
	other := r.Watch("d", "v")
	if r.Watchers() != 2 {
		t.Fatalf("watchers = %d", r.Watchers())
	}
	w.Stop()
	w.Stop() // idempotent
	if r.Watchers() != 1 {
		t.Fatalf("watchers after Stop = %d, want 1", r.Watchers())
	}
	r.Dispatch(Event{DocID: "d", UserID: "u"})
	if fired(w) {
		t.Fatal("a stopped watch was signalled")
	}
	other.Stop()
	if r.Watchers() != 0 || len(r.byDoc) != 0 {
		t.Fatalf("empty documents must be forgotten (memory): watchers=%d docs=%d", r.Watchers(), len(r.byDoc))
	}
}

func TestRouterIsRaceFree(t *testing.T) {
	r := NewRouter()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				w := r.Watch(fmt.Sprint("d", i%5), fmt.Sprint("u", g))
				r.Dispatch(Event{DocID: fmt.Sprint("d", i%5), UserID: AllUsers})
				fired(w)
				w.Stop()
			}
		}(g)
	}
	wg.Wait()
	if r.Watchers() != 0 {
		t.Fatalf("leaked %d watches", r.Watchers())
	}
}

func TestParseChannel(t *testing.T) {
	good := map[string]Event{
		"perms:3f2b8c1e-aaaa-4bbb-8ccc-0123456789ab:my-doc_1": {DocID: "my-doc_1", UserID: "3f2b8c1e-aaaa-4bbb-8ccc-0123456789ab"},
		"perms:all:doc":                      {DocID: "doc", UserID: AllUsers},
		"perms:u:" + strings.Repeat("x", 64): {DocID: strings.Repeat("x", 64), UserID: "u"},
	}
	for ch, want := range good {
		if got, ok := parseChannel(ch); !ok || got != want {
			t.Errorf("parseChannel(%q) = %+v %v, want %+v", ch, got, ok, want)
		}
		if channelFor(want) != ch {
			t.Errorf("channelFor(%+v) = %q, want %q", want, channelFor(want), ch)
		}
	}
	for _, bad := range []string{"", "perms:", "perms:u", "perms:u:", "perms::doc", "doc:abc", "perms:u:d:extra", "xperms:u:d"} {
		if e, ok := parseChannel(bad); ok {
			t.Errorf("parseChannel(%q) accepted as %+v", bad, e)
		}
	}
}

// ---- Router.Run with each notifier ------------------------------------------------

// notifiers returns, per implementation, a constructor of a (publisher,
// subscriber) pair. For Redis they are two separate clients (two "instances"
// that only share the server); the in-memory notifier is one object by nature.
func notifiers(t *testing.T) map[string]func() (Notifier, Notifier) {
	m := map[string]func() (Notifier, Notifier){"memory": func() (Notifier, Notifier) {
		n := NewMemoryNotifier()
		return n, n
	}}
	if url := os.Getenv("REDIS_TEST_URL"); url != "" {
		m["redis"] = func() (Notifier, Notifier) {
			o, err := redis.ParseURL(url)
			if err != nil {
				t.Fatal(err)
			}
			a, b := redis.NewClient(o), redis.NewClient(o)
			t.Cleanup(func() { a.Close(); b.Close() })
			return NewRedisNotifier(a), NewRedisNotifier(b)
		}
	}
	return m
}

func startRouter(t *testing.T, n Notifier) *Router {
	t.Helper()
	r := NewRouter()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ready := make(chan struct{})
	// Subscribe happens inside Run; poll a probe so we know it is active before the test publishes.
	go func() { r.Run(ctx, n) }()
	probe := r.Watch("probe-doc", "probe")
	defer probe.Stop()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		n.Notify(ctx, Event{DocID: "probe-doc", UserID: "probe"})
		if waitFire(t, probe, 100*time.Millisecond) {
			close(ready)
			break
		}
	}
	select {
	case <-ready:
	default:
		t.Fatal("router never became active")
	}
	return r
}

func TestRouterRunDeliversNotifications(t *testing.T) {
	for name, mk := range notifiers(t) {
		t.Run(name, func(t *testing.T) {
			pub, sub := mk()
			r := startRouter(t, sub)
			doc := fmt.Sprintf("doc-%d", time.Now().UnixNano())
			w := r.Watch(doc, "alice")
			bystander := r.Watch(doc, "bob")
			other := r.Watch(doc+"x", "alice")

			if err := pub.Notify(context.Background(), Event{DocID: doc, UserID: "alice"}); err != nil {
				t.Fatal(err)
			}
			if !waitFire(t, w, 2*time.Second) {
				t.Fatal("alice was not notified")
			}
			if fired(bystander) || fired(other) {
				t.Fatal("an event leaked to a watch it was not for")
			}
			pub.Notify(context.Background(), Event{DocID: doc, UserID: AllUsers})
			if !waitFire(t, w, 2*time.Second) || !waitFire(t, bystander, 2*time.Second) {
				t.Fatal("an AllUsers event missed someone")
			}
		})
	}
}

// ONE subscription per instance no matter how many sockets are open.
func TestRedisUsesOneSubscriptionPerInstance(t *testing.T) {
	url := os.Getenv("REDIS_TEST_URL")
	if url == "" {
		t.Skip("set REDIS_TEST_URL")
	}
	o, _ := redis.ParseURL(url)
	c := redis.NewClient(o)
	defer c.Close()
	admin := redis.NewClient(o)
	defer admin.Close()

	countPsub := func() int {
		list, err := admin.ClientList(context.Background()).Result()
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, line := range strings.Split(list, "\n") {
			if strings.Contains(line, " psub=1 ") {
				n++
			}
		}
		return n
	}
	before := countPsub()
	r := startRouter(t, NewRedisNotifier(c))
	for i := 0; i < 200; i++ {
		defer r.Watch(fmt.Sprint("d", i), fmt.Sprint("u", i)).Stop()
	}
	if got := countPsub() - before; got != 1 {
		t.Fatalf("%d pattern subscriptions for 200 watches, want 1", got)
	}
}

// Redis pub/sub is at-most-once: a dropped connection loses events. The
// notifier must tell the router to re-check everything after it reconnects,
// and delivery must work again afterwards.
func TestRedisReconnectTriggersResyncAndDeliveryResumes(t *testing.T) {
	url := os.Getenv("REDIS_TEST_URL")
	if url == "" {
		t.Skip("set REDIS_TEST_URL")
	}
	o, _ := redis.ParseURL(url)
	subClient, admin := redis.NewClient(o), redis.NewClient(o)
	defer subClient.Close()
	defer admin.Close()

	n := NewRedisNotifier(subClient)
	r := startRouter(t, n)
	doc := fmt.Sprintf("resync-%d", time.Now().UnixNano())
	w := r.Watch(doc, "alice")

	// Cut every pub/sub connection from the server side.
	if err := admin.Do(context.Background(), "CLIENT", "KILL", "TYPE", "pubsub").Err(); err != nil {
		t.Fatal(err)
	}
	if !waitFire(t, w, 5*time.Second) {
		t.Fatal("no resync signal after the subscription was re-established")
	}
	// Delivery works again (allow the resubscribe to settle).
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		n.Notify(context.Background(), Event{DocID: doc, UserID: "alice"})
		if waitFire(t, w, 200*time.Millisecond) {
			return
		}
	}
	t.Fatal("events were not delivered after the reconnect")
}

// ---- Router.Serve: resubscribe and resync -------------------------------------------

// flaky fails its first n Subscribe calls, then behaves like a MemoryNotifier.
type flaky struct {
	*MemoryNotifier
	mu       sync.Mutex
	failures int
	attempts int
}

func (f *flaky) Subscribe(ctx context.Context) (<-chan Event, error) {
	f.mu.Lock()
	f.attempts++
	fail := f.failures > 0
	if fail {
		f.failures--
	}
	f.mu.Unlock()
	if fail {
		return nil, fmt.Errorf("redis: connection refused")
	}
	return f.MemoryNotifier.Subscribe(ctx)
}

func (f *flaky) attemptCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.attempts
}

func TestServeRetriesAndResyncsAfterFailures(t *testing.T) {
	n := &flaky{MemoryNotifier: NewMemoryNotifier(), failures: 2}
	r := NewRouter()
	r.retry = 20 * time.Millisecond
	w := r.Watch("doc", "alice")

	var mu sync.Mutex
	var logs []string
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		r.Serve(ctx, n, func(f string, a ...any) { mu.Lock(); logs = append(logs, fmt.Sprintf(f, a...)); mu.Unlock() })
		close(done)
	}()

	// Events were lost while the subscription was down, so the watch must be
	// told to re-check even though no event named it.
	if !waitFire(t, w, 3*time.Second) {
		t.Fatal("no resync after the subscription failed and recovered")
	}
	// And real events flow once it is up. Wait for the third (successful)
	// subscription attempt first: Serve dispatches a resync after EACH failure,
	// before the next attempt, so the second failure's resync may still be
	// pending on w.C. Counting it as "an event arrived" made this test flaky.
	deadline := time.Now().Add(3 * time.Second)
	for n.attemptCount() < 3 {
		if time.Now().After(deadline) {
			t.Fatalf("only %d subscription attempts", n.attemptCount())
		}
		time.Sleep(5 * time.Millisecond)
	}
	select {
	case <-w.C: // the second failure's resync: not an event
	default:
	}
	got := false
	for time.Now().Before(deadline) && !got {
		n.Notify(ctx, Event{DocID: "doc", UserID: "alice"})
		got = waitFire(t, w, 100*time.Millisecond)
	}
	if !got {
		t.Fatal("events were not delivered after recovery")
	}
	n.mu.Lock()
	attempts := n.attempts
	n.mu.Unlock()
	mu.Lock()
	nlogs := len(logs)
	mu.Unlock()
	if attempts != 3 || nlogs != 2 {
		t.Fatalf("attempts=%d logs=%d, want 3 attempts and 2 logged failures", attempts, nlogs)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not stop when its context ended")
	}
}

// A subscription that ENDS (channel closed) is resubscribed too.
type closing struct {
	mu   sync.Mutex
	subs int
}

func (c *closing) Notify(context.Context, Event) error { return nil }
func (c *closing) Subscribe(ctx context.Context) (<-chan Event, error) {
	c.mu.Lock()
	c.subs++
	first := c.subs == 1
	c.mu.Unlock()
	ch := make(chan Event)
	if first {
		close(ch) // the first subscription dies immediately
	}
	return ch, nil
}

func TestServeResubscribesWhenTheChannelCloses(t *testing.T) {
	n := &closing{}
	r := NewRouter()
	r.retry = 10 * time.Millisecond
	w := r.Watch("d", "u")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.Serve(ctx, n, func(string, ...any) {})
	if !waitFire(t, w, 2*time.Second) {
		t.Fatal("no resync after the subscription channel closed")
	}
	// Serve dispatches the resync BEFORE it subscribes again, so the second
	// attempt may not have happened yet at this point: wait for it rather
	// than checking once (checking once made this test flaky).
	subs := func() int { n.mu.Lock(); defer n.mu.Unlock(); return n.subs }
	deadline := time.Now().Add(2 * time.Second)
	for subs() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("subscribed %d times, want a second attempt", subs())
		}
		time.Sleep(5 * time.Millisecond)
	}
}
