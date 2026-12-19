package bus

import (
	"context"
	"sync"
)

// MemoryBroker is an in-process stand-in for Redis, used by tests so that
// "several instances" can run inside one test binary with no Redis server.
// It reproduces the properties the hub depends on:
//   - fire-and-forget: a subscriber only sees messages published AFTER it
//     subscribed (no replay for late subscribers);
//   - one global order: Publish delivers under a lock, so every subscriber
//     sees messages in the same order (Redis is single-threaded, same effect);
//   - the publisher's own subscriptions are filtered out by origin.
type MemoryBroker struct {
	mu   sync.Mutex
	subs map[string][]*memSub // by docID
}

func NewMemoryBroker() *MemoryBroker {
	return &MemoryBroker{subs: make(map[string][]*memSub)}
}

// NewBus returns a Bus acting as one named "instance" on this broker.
func (b *MemoryBroker) NewBus(instanceID string) Bus {
	return &memBus{broker: b, instanceID: instanceID}
}

type memBus struct {
	broker     *MemoryBroker
	instanceID string
}

type memSub struct {
	origin string
	ch     chan []byte
	broker *MemoryBroker
	docID  string
	once   sync.Once
}

func (m *memBus) Publish(ctx context.Context, docID string, payload []byte) error {
	b := m.broker
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, s := range b.subs[docID] {
		if s.origin == m.instanceID {
			continue
		}
		select {
		case s.ch <- payload:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (m *memBus) Subscribe(ctx context.Context, docID string) (Subscription, error) {
	b := m.broker
	s := &memSub{origin: m.instanceID, ch: make(chan []byte, 4096), broker: b, docID: docID}
	b.mu.Lock()
	b.subs[docID] = append(b.subs[docID], s)
	b.mu.Unlock()
	return s, nil
}

func (s *memSub) C() <-chan []byte { return s.ch }

func (s *memSub) Close() error {
	s.once.Do(func() {
		b := s.broker
		b.mu.Lock()
		defer b.mu.Unlock()
		list := b.subs[s.docID]
		for i, x := range list {
			if x == s {
				b.subs[s.docID] = append(list[:i], list[i+1:]...)
				break
			}
		}
		close(s.ch)
	})
	return nil
}
