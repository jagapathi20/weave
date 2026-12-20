// Package ownership decides WHICH server instance serves a document.
//
// Two hubs for one document, on two instances, are two divergent copies of it
// (and two writers racing to overwrite the same snapshot). So before an
// instance creates a hub it must become the document's owner:
//
//	owner:doc:<id> = {"id": "<instance>", "url": "<public url>"}   with a short TTL
//
// The owner keeps the key alive with a heartbeat. If the owner dies, nothing
// renews the key, Redis expires it, and the next instance that is asked for
// the document becomes the owner. No cleanup code is needed for a crash.
//
// A key with a TTL is a LEASE: the right to serve the document for a limited
// time, renewed continuously. The hard part of any lease is the owner that is
// alive but cannot renew (network trouble, a long pause): it must stop acting
// as owner BEFORE its lease can expire and someone else takes over. That is
// what Lease.Lost is for.
package ownership

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

var (
	// ErrUnavailable: the registry (Redis) could not be reached, so ownership cannot be verified.
	ErrUnavailable = errors.New("ownership: registry unavailable")
	// ErrAlreadyHeld: this instance already holds a live lease for that
	// document, or another goroutine of this instance is acquiring it now.
	ErrAlreadyHeld = errors.New("ownership: lease already held by this instance")
)

// Info identifies an instance: enough for a client to find it again.
type Info struct {
	ID  string `json:"id"`
	URL string `json:"url,omitempty"` // public base URL of this instance, if it has one
}

// KeyFor is the registry key for a document (the key named in the design).
func KeyFor(docID string) string { return "owner:doc:" + docID }

// KV is the small slice of a key-value store the registry needs. Redis
// implements it for production, MemoryKV for tests.
type KV interface {
	// SetNX sets key=val with a TTL only if the key does not exist.
	SetNX(ctx context.Context, key, val string, ttl time.Duration) (bool, error)
	Get(ctx context.Context, key string) (val string, found bool, err error)
	// RenewAll extends the TTL of every key that STILL holds the given
	// value, in ONE round trip. The result says, per key, whether it was renewed.
	RenewAll(ctx context.Context, keys, vals []string, ttl time.Duration) ([]bool, error)
	// DelIfEqual deletes key only if it still holds val (never someone else's lease).
	DelIfEqual(ctx context.Context, key, val string) error
}

type Options struct {
	TTL        time.Duration // how long a lease lives without renewal (default 10s)
	RenewEvery time.Duration // heartbeat period (default 3s)
	// Margin: if renewals keep failing, the lease is declared lost no later
	// than this long BEFORE its TTL could run out (default TTL/5), so the
	// old owner has stopped before a new owner can possibly exist.
	Margin time.Duration
}

func (o Options) withDefaults() Options {
	if o.TTL <= 0 {
		o.TTL = 10 * time.Second
	}
	if o.RenewEvery <= 0 {
		o.RenewEvery = 3 * time.Second
	}
	if o.Margin <= 0 {
		o.Margin = o.TTL / 5
	}
	return o
}

// Registry hands out leases for one instance.
type Registry struct {
	kv      KV
	self    Info
	selfVal string // exact string stored in the key; compared byte for byte
	opts    Options

	mu        sync.Mutex
	leases    map[string]*Lease   // by key
	acquiring map[string]struct{} // keys an Acquire call is working on right now

	stopHB   chan struct{}
	hbDone   chan struct{}
	stopOnce sync.Once
}

// New creates a registry and starts its heartbeat.
func New(kv KV, self Info, opts Options) *Registry {
	val, _ := json.Marshal(self)
	r := &Registry{
		kv:        kv,
		self:      self,
		selfVal:   string(val),
		opts:      opts.withDefaults(),
		leases:    make(map[string]*Lease),
		acquiring: make(map[string]struct{}),
		stopHB:    make(chan struct{}),
		hbDone:    make(chan struct{}),
	}
	go r.heartbeat()
	return r
}

func (r *Registry) Self() Info { return r.self }

// Lease is the right to serve one document. Lost is closed when the lease can
// no longer be trusted; the holder must then stop serving the document.
type Lease struct {
	reg  *Registry
	key  string
	lost chan struct{}

	mu       sync.Mutex
	lastOK   time.Time // START time of the last successful renewal (conservative)
	lostOnce sync.Once
}

func (l *Lease) Lost() <-chan struct{} { return l.lost }

func (l *Lease) touch(t time.Time) {
	l.mu.Lock()
	l.lastOK = t
	l.mu.Unlock()
}

func (l *Lease) lastRenewed() time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.lastOK
}

// Acquire tries to become the owner of docID.
//
//	(lease, nil, nil)  this instance is now (or already was) the owner
//	(nil, info, nil)   another instance owns it: send the client there
//	(nil, nil, err)    ownership cannot be determined (ErrUnavailable)
func (r *Registry) Acquire(ctx context.Context, docID string) (*Lease, *Info, error) {
	key := KeyFor(docID)

	// Check AND reserve under one lock. Checking alone (then unlocking and
	// talking to the KV) was check-then-act: two goroutines of this instance
	// could both pass the check, one win SetNX, and the other see its own
	// value in the key, "re-adopt" it, and create a second Lease for the same
	// document. The reservation makes the second one get ErrAlreadyHeld.
	r.mu.Lock()
	_, held := r.leases[key]
	_, busy := r.acquiring[key]
	if held || busy {
		r.mu.Unlock()
		return nil, nil, ErrAlreadyHeld
	}
	r.acquiring[key] = struct{}{}
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		delete(r.acquiring, key)
		r.mu.Unlock()
	}()

	for attempt := 0; attempt < 3; attempt++ {
		started := time.Now()
		ok, err := r.kv.SetNX(ctx, key, r.selfVal, r.opts.TTL)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
		}
		if ok {
			return r.newLease(key, started), nil, nil
		}

		val, found, err := r.kv.Get(ctx, key)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
		}
		if !found {
			continue // it expired between the two calls: try to take it again
		}
		if val == r.selfVal {
			// The key is ours but we hold no lease object (it was lost or
			// dropped). Re-adopt it if it is still valid.
			started = time.Now()
			res, err := r.kv.RenewAll(ctx, []string{key}, []string{r.selfVal}, r.opts.TTL)
			if err != nil {
				return nil, nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
			}
			if len(res) == 1 && res[0] {
				return r.newLease(key, started), nil, nil
			}
			continue
		}

		var info Info
		if json.Unmarshal([]byte(val), &info) != nil || info.ID == "" {
			info = Info{ID: val} // tolerate a value written by something else
		}
		return nil, &info, nil
	}
	return nil, nil, fmt.Errorf("%w: ownership of %q keeps changing", ErrUnavailable, docID)
}

func (r *Registry) newLease(key string, started time.Time) *Lease {
	l := &Lease{reg: r, key: key, lost: make(chan struct{}), lastOK: started}
	r.mu.Lock()
	r.leases[key] = l
	r.mu.Unlock()
	return l
}

// Release gives the document up: the key is deleted (only if it is still
// ours), so another instance can take over immediately instead of waiting for
// the TTL. Call it AFTER the final snapshot has been saved.
func (l *Lease) Release(ctx context.Context) error {
	r := l.reg
	r.mu.Lock()
	if cur, ok := r.leases[l.key]; ok && cur == l {
		delete(r.leases, l.key)
	}
	r.mu.Unlock()
	return r.kv.DelIfEqual(ctx, l.key, r.selfVal)
}

// heartbeat renews ALL of this instance's leases with ONE kv call per tick,
// so the cost is one Redis command per interval per instance, however many
// documents it owns (not one per document).
func (r *Registry) heartbeat() {
	defer close(r.hbDone)
	t := time.NewTicker(r.opts.RenewEvery)
	defer t.Stop()
	for {
		select {
		case <-r.stopHB:
			return
		case <-t.C:
			r.renewOnce()
		}
	}
}

func (r *Registry) renewOnce() {
	r.mu.Lock()
	leases := make([]*Lease, 0, len(r.leases))
	for _, l := range r.leases {
		leases = append(leases, l)
	}
	r.mu.Unlock()
	if len(leases) == 0 {
		return // nothing owned: no Redis traffic at all
	}

	keys := make([]string, len(leases))
	vals := make([]string, len(leases))
	for i, l := range leases {
		keys[i], vals[i] = l.key, r.selfVal
	}

	ctx, cancel := context.WithTimeout(context.Background(), r.opts.RenewEvery)
	defer cancel()
	started := time.Now() // the TTL restarts on the server some time AFTER this instant
	res, err := r.kv.RenewAll(ctx, keys, vals, r.opts.TTL)

	for i, l := range leases {
		switch {
		case err == nil && i < len(res) && res[i]:
			l.touch(started)
		case err == nil:
			r.markLost(l, "the ownership key is gone or belongs to another instance")
		// Renewal failed. Heartbeats only happen every RenewEvery, so waiting for
		// the NEXT one could be too late: stand down now if the next tick
		// would land after the deadline (last good renewal + TTL - Margin).
		// Without the "+ RenewEvery" the check itself can run up to one
		// interval late and the owner would stop only AT expiry.
		case time.Since(l.lastRenewed())+r.opts.RenewEvery > r.opts.TTL-r.opts.Margin:
			r.markLost(l, fmt.Sprintf("could not renew before the lease would expire (%v)", err))
		default:
			slog.Warn("ownership: renewal failed, will retry", "err", err)
		}
	}
}

func (r *Registry) markLost(l *Lease, why string) {
	r.mu.Lock()
	if cur, ok := r.leases[l.key]; ok && cur == l {
		delete(r.leases, l.key)
	}
	r.mu.Unlock()
	l.lostOnce.Do(func() {
		slog.Error("ownership: LEASE LOST", "key", l.key, "why", why)
		close(l.lost)
	})
}

// Close stops the heartbeat and releases every lease still held.
func (r *Registry) Close(ctx context.Context) error {
	r.stopOnce.Do(func() { close(r.stopHB) })
	<-r.hbDone

	r.mu.Lock()
	held := make([]*Lease, 0, len(r.leases))
	for _, l := range r.leases {
		held = append(held, l)
	}
	r.leases = make(map[string]*Lease)
	r.mu.Unlock()

	var first error
	for _, l := range held {
		if err := r.kv.DelIfEqual(ctx, l.key, r.selfVal); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// Abandon simulates this process vanishing: the heartbeat stops and nothing
// is released, so the keys can only expire. For tests only.
func (r *Registry) Abandon() {
	r.stopOnce.Do(func() { close(r.stopHB) })
	<-r.hbDone
	r.mu.Lock()
	r.leases = make(map[string]*Lease)
	r.mu.Unlock()
}
