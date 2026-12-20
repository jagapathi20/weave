package store

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jagapathi20/weave/crdt"
)

// cacheTTL bounds how long a snapshot lingers in Redis. Safe to expire: the
// durable copy is in the BlobStore, so a miss just costs one slower read.
const cacheTTL = 6 * time.Hour

// Store combines the durable BlobStore with an optional Cache.
//
//	Save: write the durable copy FIRST; only if that succeeds, refresh the cache.
//	Load: cache, then blob (read-through: a blob hit repopulates the cache).
type Store struct {
	blob  BlobStore
	cache Cache // may be nil: then everything goes to the blob store
}

func New(blob BlobStore, cache Cache) *Store {
	return &Store{blob: blob, cache: cache}
}

func blobKey(docID string) string  { return "docs/" + docID + "/snapshot.json.gz" }
func cacheKey(docID string) string { return "snap:" + docID }

// Save persists a snapshot. It encodes (CPU-bound) and does network I/O, so
// it must run off the hub goroutine; the hub only copies the state.
//
// A cache failure is logged but does NOT fail the save: the durable write
// already succeeded, and a stale/missing cache entry is harmless.
func (s *Store) Save(ctx context.Context, docID string, ops []crdt.InsertOp, deleted []crdt.ID) error {
	data, err := Encode(ops, deleted)
	if err != nil {
		return err
	}
	if err := s.blob.Put(ctx, blobKey(docID), data); err != nil {
		return err
	}
	if s.cache != nil {
		if err := s.cache.Set(ctx, cacheKey(docID), data, cacheTTL); err != nil {
			slog.Warn("store: cache update failed (ignored)", "doc", docID, "err", err)
		}
	}
	return nil
}

// Load returns the last saved snapshot. A document that was never saved is
// NOT an error: it returns an empty snapshot.
//
// Failure policy:
//   - cache error or corrupt cache entry: log, fall through to the blob store;
//   - blob error (not "not found") or a corrupt durable snapshot: return the
//     error. The hub then refuses to persist for this document, so a failed
//     read can never be followed by an overwrite of good data with a partial state.
func (s *Store) Load(ctx context.Context, docID string) ([]crdt.InsertOp, []crdt.ID, error) {
	if s.cache != nil {
		data, hit, err := s.cache.Get(ctx, cacheKey(docID))
		switch {
		case err != nil:
			slog.Warn("store: cache read failed, using durable copy", "doc", docID, "err", err)
		case hit:
			ops, deleted, derr := Decode(data)
			if derr == nil {
				return ops, deleted, nil
			}
			slog.Warn("store: corrupt cache entry, using durable copy", "doc", docID, "err", derr)
		}
	}

	data, err := s.blob.Get(ctx, blobKey(docID))
	if err == ErrNotFound {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	ops, deleted, err := Decode(data)
	if err != nil {
		return nil, nil, fmt.Errorf("durable snapshot for %q is unreadable: %w", docID, err)
	}

	if s.cache != nil { // read-through: repopulate for the next reader
		if err := s.cache.Set(ctx, cacheKey(docID), data, cacheTTL); err != nil {
			slog.Warn("store: cache populate failed (ignored)", "doc", docID, "err", err)
		}
	}
	return ops, deleted, nil
}
