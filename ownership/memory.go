package ownership

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// MemoryKV is an in-process KV with real TTL expiry, shared by several
// Registries in tests to stand in for one Redis. It also has switches to
// simulate trouble: an outage, a takeover, an expiry.
type MemoryKV struct {
	mu   sync.Mutex
	data map[string]memEntry

	failing    atomic.Bool
	renewCalls atomic.Int64
}

type memEntry struct {
	val string
	exp time.Time
}

func NewMemoryKV() *MemoryKV { return &MemoryKV{data: make(map[string]memEntry)} }

var errOutage = errors.New("memory kv: simulated outage")

// SetFailing makes every call fail (true) or work again (false).
func (m *MemoryKV) SetFailing(v bool) { m.failing.Store(v) }

// RenewCalls is how many RenewAll calls were made (one per heartbeat tick, not per lease).
func (m *MemoryKV) RenewCalls() int64 { return m.renewCalls.Load() }

// ForceSet overwrites a key as if another instance had taken it over.
func (m *MemoryKV) ForceSet(key, val string, ttl time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = memEntry{val: val, exp: time.Now().Add(ttl)}
}

// Expire removes a key as if its TTL had just run out.
func (m *MemoryKV) Expire(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.data, key)
}

func (m *MemoryKV) live(key string) (memEntry, bool) {
	e, ok := m.data[key]
	if ok && !time.Now().Before(e.exp) {
		delete(m.data, key)
		return memEntry{}, false
	}
	return e, ok
}

func (m *MemoryKV) SetNX(ctx context.Context, key, val string, ttl time.Duration) (bool, error) {
	if m.failing.Load() {
		return false, errOutage
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.live(key); ok {
		return false, nil
	}
	m.data[key] = memEntry{val: val, exp: time.Now().Add(ttl)}
	return true, nil
}

func (m *MemoryKV) Get(ctx context.Context, key string) (string, bool, error) {
	if m.failing.Load() {
		return "", false, errOutage
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.live(key)
	return e.val, ok, nil
}

func (m *MemoryKV) RenewAll(ctx context.Context, keys, vals []string, ttl time.Duration) ([]bool, error) {
	m.renewCalls.Add(1)
	if m.failing.Load() {
		return nil, errOutage
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]bool, len(keys))
	for i, k := range keys {
		if e, ok := m.live(k); ok && e.val == vals[i] {
			m.data[k] = memEntry{val: e.val, exp: time.Now().Add(ttl)}
			out[i] = true
		}
	}
	return out, nil
}

func (m *MemoryKV) DelIfEqual(ctx context.Context, key, val string) error {
	if m.failing.Load() {
		return errOutage
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if e, ok := m.live(key); ok && e.val == val {
		delete(m.data, key)
	}
	return nil
}
