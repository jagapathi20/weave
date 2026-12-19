package ownership

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Short timings so expiry and heartbeat behaviour can be tested in real time.
var fast = Options{TTL: 400 * time.Millisecond, RenewEvery: 100 * time.Millisecond, Margin: 100 * time.Millisecond}

func newReg(t *testing.T, kv KV, id string) *Registry {
	t.Helper()
	r := New(kv, Info{ID: id, URL: "wss://" + id + ".example"}, fast)
	t.Cleanup(func() { r.Close(context.Background()) })
	return r
}

func mustAcquire(t *testing.T, r *Registry, doc string) *Lease {
	t.Helper()
	l, owner, err := r.Acquire(context.Background(), doc)
	if err != nil || l == nil {
		t.Fatalf("Acquire(%s): lease=%v owner=%v err=%v", doc, l, owner, err)
	}
	return l
}

func isLost(l *Lease) bool {
	select {
	case <-l.Lost():
		return true
	default:
		return false
	}
}

func waitLost(t *testing.T, l *Lease, within time.Duration) time.Duration {
	t.Helper()
	start := time.Now()
	select {
	case <-l.Lost():
		return time.Since(start)
	case <-time.After(within):
		t.Fatalf("lease was not reported lost within %v", within)
		return 0
	}
}

func TestSecondInstanceSeesTheOwner(t *testing.T) {
	kv := NewMemoryKV()
	a, b := newReg(t, kv, "A"), newReg(t, kv, "B")
	mustAcquire(t, a, "doc")

	l, owner, err := b.Acquire(context.Background(), "doc")
	if err != nil || l != nil || owner == nil {
		t.Fatalf("B: lease=%v owner=%v err=%v, want owner info only", l, owner, err)
	}
	if owner.ID != "A" || owner.URL != "wss://A.example" {
		t.Fatalf("owner = %+v, want A with its URL", owner)
	}
	// A different document is independent.
	mustAcquire(t, b, "other-doc")
}

func TestAcquireTwiceInOneInstanceIsRejected(t *testing.T) {
	a := newReg(t, NewMemoryKV(), "A")
	mustAcquire(t, a, "doc")
	if _, _, err := a.Acquire(context.Background(), "doc"); !errors.Is(err, ErrAlreadyHeld) {
		t.Fatalf("err = %v, want ErrAlreadyHeld", err)
	}
}

func TestReleaseFreesTheDocumentImmediately(t *testing.T) {
	kv := NewMemoryKV()
	a, b := newReg(t, kv, "A"), newReg(t, kv, "B")
	l := mustAcquire(t, a, "doc")

	if err := l.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	// No waiting for the TTL: B can take over at once.
	mustAcquire(t, b, "doc")
}

func TestReleaseNeverDeletesSomeoneElsesKey(t *testing.T) {
	kv := NewMemoryKV()
	a := newReg(t, kv, "A")
	l := mustAcquire(t, a, "doc")

	other := `{"id":"B"}`
	kv.ForceSet(KeyFor("doc"), other, time.Minute) // B took over
	if err := l.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	if v, found, _ := kv.Get(context.Background(), KeyFor("doc")); !found || v != other {
		t.Fatalf("Release removed or changed B's key: %q found=%v", v, found)
	}
}

func TestHeartbeatKeepsTheLeaseAliveBeyondTheTTL(t *testing.T) {
	kv := NewMemoryKV()
	a, b := newReg(t, kv, "A"), newReg(t, kv, "B")
	l := mustAcquire(t, a, "doc")

	time.Sleep(4 * fast.TTL) // four TTLs: would be long gone without renewal
	if isLost(l) {
		t.Fatal("a healthy owner lost its lease")
	}
	if got, owner, _ := b.Acquire(context.Background(), "doc"); got != nil || owner == nil || owner.ID != "A" {
		t.Fatalf("B could take a healthy owner's document: lease=%v owner=%v", got, owner)
	}
}

// The crash case: no release, no renewal. The key simply expires and the
// next instance takes over. No cleanup code runs anywhere.
func TestCrashedOwnerExpiresAndIsReplaced(t *testing.T) {
	kv := NewMemoryKV()
	a, b := newReg(t, kv, "A"), newReg(t, kv, "B")
	mustAcquire(t, a, "doc")
	a.Abandon()

	if _, owner, _ := b.Acquire(context.Background(), "doc"); owner == nil || owner.ID != "A" {
		t.Fatal("before the TTL passes, B must still be told A owns it")
	}
	time.Sleep(fast.TTL + 100*time.Millisecond)
	mustAcquire(t, b, "doc")
}

func TestLeaseIsLostWhenAnotherInstanceTookTheKey(t *testing.T) {
	kv := NewMemoryKV()
	a := newReg(t, kv, "A")
	l := mustAcquire(t, a, "doc")

	kv.ForceSet(KeyFor("doc"), `{"id":"B"}`, time.Minute)
	waitLost(t, l, 5*fast.RenewEvery)
}

func TestLeaseIsLostWhenTheKeyDisappears(t *testing.T) {
	kv := NewMemoryKV()
	a := newReg(t, kv, "A")
	l := mustAcquire(t, a, "doc")

	kv.Expire(KeyFor("doc"))
	waitLost(t, l, 5*fast.RenewEvery)
}

// The dangerous case: the owner is alive but cannot reach the registry. It
// must declare the lease lost BEFORE the key can expire, so that it has
// stopped serving by the time another instance could take over.
func TestOutageMakesTheOwnerStandDownBeforeTheTTLRunsOut(t *testing.T) {
	kv := NewMemoryKV()
	a := newReg(t, kv, "A")
	l := mustAcquire(t, a, "doc")
	time.Sleep(2 * fast.RenewEvery) // a couple of healthy renewals first

	kv.SetFailing(true)
	elapsed := waitLost(t, l, 3*fast.TTL)

	// The last good renewal was at most one heartbeat before the outage began,
	// and the key lives TTL after it. The owner must have stood down with room
	// to spare, otherwise a new owner could already exist.
	if limit := fast.TTL - fast.Margin/2; elapsed >= limit {
		t.Fatalf("owner stood down after %v; must be well before the TTL (%v) (limit %v)", elapsed, fast.TTL, limit)
	}
}

func TestShortOutageIsTolerated(t *testing.T) {
	kv := NewMemoryKV()
	a := newReg(t, kv, "A")
	l := mustAcquire(t, a, "doc")
	time.Sleep(2 * fast.RenewEvery)

	// Fail exactly one heartbeat: wait until a renewal attempt was made
	// while failing, then recover.
	before := kv.RenewCalls()
	kv.SetFailing(true)
	for kv.RenewCalls() == before {
		time.Sleep(time.Millisecond)
	}
	kv.SetFailing(false)

	time.Sleep(4 * fast.RenewEvery)
	if isLost(l) {
		t.Fatal("a one-tick blip must not cost the lease")
	}
}

func TestExactlyOneWinnerUnderContention(t *testing.T) {
	kv := NewMemoryKV()
	regs := make([]*Registry, 5)
	for i := range regs {
		regs[i] = newReg(t, kv, fmt.Sprintf("inst-%d", i))
	}

	var winners atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			l, owner, err := regs[i%len(regs)].Acquire(context.Background(), "contended")
			if errors.Is(err, ErrAlreadyHeld) {
				return // another goroutine of the winning instance got there first: not a second winner
			}
			if err != nil {
				t.Errorf("Acquire: %v", err)
				return
			}
			if l != nil {
				winners.Add(1)
			} else if owner == nil {
				t.Error("neither lease nor owner")
			}
		}(i)
	}
	wg.Wait()
	if n := winners.Load(); n != 1 {
		t.Fatalf("%d winners, want exactly 1", n)
	}
}

func TestAcquireFailsClosedWhenTheRegistryIsDown(t *testing.T) {
	kv := NewMemoryKV()
	a := newReg(t, kv, "A")
	kv.SetFailing(true)
	if _, _, err := a.Acquire(context.Background(), "doc"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("err = %v, want ErrUnavailable", err)
	}
}

// Cost: one registry call per heartbeat tick, however many documents are owned.
func TestHeartbeatIsOneCallPerTickNotPerLease(t *testing.T) {
	kv := NewMemoryKV()
	a := newReg(t, kv, "A")
	for i := 0; i < 25; i++ {
		mustAcquire(t, a, fmt.Sprintf("doc-%d", i))
	}
	before := kv.RenewCalls()
	time.Sleep(10 * fast.RenewEvery)
	calls := kv.RenewCalls() - before
	if calls < 5 || calls > 12 {
		t.Fatalf("%d renew calls in ~10 ticks for 25 leases; want about 10 (one per tick), not 250", calls)
	}
}

func TestIdleRegistryMakesNoCalls(t *testing.T) {
	kv := NewMemoryKV()
	newReg(t, kv, "A")
	time.Sleep(5 * fast.RenewEvery)
	if n := kv.RenewCalls(); n != 0 {
		t.Fatalf("%d renew calls with no leases; want 0", n)
	}
}

func TestCloseReleasesEveryLease(t *testing.T) {
	kv := NewMemoryKV()
	a, b := newReg(t, kv, "A"), newReg(t, kv, "B")
	mustAcquire(t, a, "d1")
	mustAcquire(t, a, "d2")
	if err := a.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	mustAcquire(t, b, "d1")
	mustAcquire(t, b, "d2")
}

// gatedKV holds the FIRST SetNX call until gate is closed, so a test can keep
// one Acquire "inside Redis" while another starts.
type gatedKV struct {
	*MemoryKV
	once    sync.Once
	entered chan struct{}
	gate    chan struct{}
}

func (g *gatedKV) SetNX(ctx context.Context, key, val string, ttl time.Duration) (bool, error) {
	first := false
	g.once.Do(func() { first = true })
	if first {
		close(g.entered)
		<-g.gate
	}
	return g.MemoryKV.SetNX(ctx, key, val, ttl)
}

// Deterministic version of the race TestExactlyOneWinnerUnderContention hits
// only sometimes: while one goroutine of an instance is acquiring a document,
// a second goroutine of the SAME instance must get ErrAlreadyHeld, not a
// second Lease (which it used to get by "re-adopting" its own key).
func TestConcurrentAcquireOnOneInstanceYieldsOneLease(t *testing.T) {
	kv := &gatedKV{MemoryKV: NewMemoryKV(), entered: make(chan struct{}), gate: make(chan struct{})}
	r := newReg(t, kv, "A")

	type result struct {
		l   *Lease
		err error
	}
	first := make(chan result, 1)
	go func() {
		l, _, err := r.Acquire(context.Background(), "doc")
		first <- result{l, err}
	}()
	<-kv.entered // the first Acquire is now inside SetNX

	l2, owner2, err2 := r.Acquire(context.Background(), "doc")
	close(kv.gate)
	got := <-first

	if got.err != nil || got.l == nil {
		t.Fatalf("first Acquire: lease=%v err=%v", got.l, got.err)
	}
	if !errors.Is(err2, ErrAlreadyHeld) {
		t.Fatalf("second Acquire on the same instance: lease=%v owner=%v err=%v, want ErrAlreadyHeld", l2, owner2, err2)
	}
}
