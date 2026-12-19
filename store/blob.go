package store

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

// ErrNotFound means "no object under that key": the normal answer for a
// document that has never been saved. Anything else is a real failure.
var ErrNotFound = errors.New("store: not found")

// BlobStore is the DURABLE copy of snapshots (Cloudflare R2 in production).
type BlobStore interface {
	Put(ctx context.Context, key string, data []byte) error
	// Get returns ErrNotFound if the key does not exist.
	Get(ctx context.Context, key string) ([]byte, error)
}

// MemoryBlob is an in-process BlobStore for tests.
type MemoryBlob struct {
	mu   sync.Mutex
	data map[string][]byte

	Puts atomic.Int64 // number of Put calls (observable by tests)
	Gets atomic.Int64 // number of Get calls
}

func NewMemoryBlob() *MemoryBlob { return &MemoryBlob{data: make(map[string][]byte)} }

func (m *MemoryBlob) Put(ctx context.Context, key string, data []byte) error {
	m.Puts.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = append([]byte(nil), data...)
	return nil
}

func (m *MemoryBlob) Get(ctx context.Context, key string) ([]byte, error) {
	m.Gets.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.data[key]
	if !ok {
		return nil, ErrNotFound
	}
	return append([]byte(nil), d...), nil
}
