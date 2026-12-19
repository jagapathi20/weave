package store

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jagapathi20/weave/crdt"
)

// ---- codec ---------------------------------------------------------------

func randomDoc(t *testing.T, seed int64, n int) *crdt.Document {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	d := crdt.NewDocument("s1")
	var ids []crdt.ID
	for i := 0; i < n; i++ {
		anchor := crdt.StartOfDocument()
		if len(ids) > 0 && rng.Intn(4) != 0 {
			anchor = ids[rng.Intn(len(ids))]
		}
		op, err := d.LocalInsert(anchor, rune('a'+rng.Intn(26)))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, op.ID)
		if rng.Intn(4) == 0 {
			d.LocalDelete(ids[rng.Intn(len(ids))])
		}
	}
	return d
}

func TestCodecRoundTrip(t *testing.T) {
	for seed := int64(0); seed < 20; seed++ {
		src := randomDoc(t, seed, 300)
		ops, deleted := src.Snapshot()

		data, err := Encode(ops, deleted)
		if err != nil {
			t.Fatal(err)
		}
		gotOps, gotDel, err := Decode(data)
		if err != nil {
			t.Fatal(err)
		}

		// Rebuild a document from the decoded snapshot and compare everything.
		dst := crdt.NewDocument("s2")
		for _, op := range gotOps {
			if err := dst.ApplyRemoteInsert(op); err != nil {
				t.Fatalf("seed %d: %v", seed, err)
			}
		}
		for _, id := range gotDel {
			dst.ApplyRemoteDelete(crdt.DeleteOp{ID: id})
		}
		a, ad := src.Snapshot()
		b, bd := dst.Snapshot()
		if fmt.Sprint(a, ad) != fmt.Sprint(b, bd) || src.String() != dst.String() {
			t.Fatalf("seed %d: round trip changed the document", seed)
		}
	}
}

func TestCodecEmptyAndUnicode(t *testing.T) {
	data, err := Encode(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ops, del, err := Decode(data)
	if err != nil || len(ops) != 0 || len(del) != 0 {
		t.Fatalf("empty snapshot: ops=%d del=%d err=%v", len(ops), len(del), err)
	}

	d := crdt.NewDocument("u")
	a, _ := d.LocalInsert(crdt.StartOfDocument(), '世')
	d.LocalInsert(a.ID, '😀')
	ops, del = d.Snapshot()
	data, _ = Encode(ops, del)
	gotOps, _, _ := Decode(data)
	if gotOps[0].Value != '世' || gotOps[1].Value != '😀' {
		t.Fatalf("unicode lost: %q %q", gotOps[0].Value, gotOps[1].Value)
	}
}

func TestDecodeRejectsGarbage(t *testing.T) {
	for name, data := range map[string][]byte{
		"empty":     {},
		"not gzip":  []byte("hello"),
		"truncated": func() []byte { d, _ := Encode(nil, nil); return d[:len(d)/2] }(),
	} {
		if _, _, err := Decode(data); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

// ---- Store (read-through, write order, failure policy) ---------------------

type failingBlob struct {
	BlobStore
	putErr, getErr error
}

func (f *failingBlob) Put(ctx context.Context, k string, d []byte) error {
	if f.putErr != nil {
		return f.putErr
	}
	return f.BlobStore.Put(ctx, k, d)
}
func (f *failingBlob) Get(ctx context.Context, k string) ([]byte, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.BlobStore.Get(ctx, k)
}

type failingCache struct{ Cache }

func (failingCache) Get(context.Context, string) ([]byte, bool, error) {
	return nil, false, errors.New("redis down")
}
func (failingCache) Set(context.Context, string, []byte, time.Duration) error {
	return errors.New("redis down")
}

func sampleSnapshot(t *testing.T) ([]crdt.InsertOp, []crdt.ID) {
	d := randomDoc(t, 1, 50)
	return d.Snapshot()
}

func TestLoadOfUnknownDocIsEmptyNotError(t *testing.T) {
	s := New(NewMemoryBlob(), NewMemoryCache())
	ops, del, err := s.Load(context.Background(), "never-saved")
	if err != nil || len(ops) != 0 || len(del) != 0 {
		t.Fatalf("ops=%d del=%d err=%v", len(ops), len(del), err)
	}
}

func TestSaveThenLoadServedFromCache(t *testing.T) {
	blob := NewMemoryBlob()
	s := New(blob, NewMemoryCache())
	ctx := context.Background()
	ops, del := sampleSnapshot(t)

	if err := s.Save(ctx, "d", ops, del); err != nil {
		t.Fatal(err)
	}
	got, _, err := s.Load(ctx, "d")
	if err != nil || len(got) != len(ops) {
		t.Fatalf("got %d ops err=%v, want %d", len(got), err, len(ops))
	}
	if blob.Gets.Load() != 0 {
		t.Fatalf("blob was read %d times; Save refreshed the cache, so Load must not touch it", blob.Gets.Load())
	}
}

func TestCacheMissReadsBlobAndRepopulatesCache(t *testing.T) {
	blob, cache := NewMemoryBlob(), NewMemoryCache()
	ops, del := sampleSnapshot(t)
	New(blob, nil).Save(context.Background(), "d", ops, del) // durable copy only

	s := New(blob, cache)
	if _, _, err := s.Load(context.Background(), "d"); err != nil {
		t.Fatal(err)
	}
	if blob.Gets.Load() != 1 {
		t.Fatalf("first load should read the blob once, got %d", blob.Gets.Load())
	}
	if _, _, err := s.Load(context.Background(), "d"); err != nil {
		t.Fatal(err)
	}
	if blob.Gets.Load() != 1 {
		t.Fatalf("second load must come from the cache (blob reads: %d)", blob.Gets.Load())
	}
}

func TestCacheFailureNeverBreaksSaveOrLoad(t *testing.T) {
	s := New(NewMemoryBlob(), failingCache{})
	ctx := context.Background()
	ops, del := sampleSnapshot(t)
	if err := s.Save(ctx, "d", ops, del); err != nil {
		t.Fatalf("Save must succeed when only the cache fails: %v", err)
	}
	got, _, err := s.Load(ctx, "d")
	if err != nil || len(got) != len(ops) {
		t.Fatalf("Load must fall back to the blob: got %d err=%v", len(got), err)
	}
}

func TestCorruptCacheEntryFallsBackToBlob(t *testing.T) {
	blob, cache := NewMemoryBlob(), NewMemoryCache()
	s := New(blob, cache)
	ops, del := sampleSnapshot(t)
	s.Save(context.Background(), "d", ops, del)
	cache.Set(context.Background(), cacheKey("d"), []byte("garbage"), time.Hour)

	got, _, err := s.Load(context.Background(), "d")
	if err != nil || len(got) != len(ops) {
		t.Fatalf("got %d err=%v", len(got), err)
	}
}

// The durable write must come first: if it fails, the cache must NOT be
// updated (otherwise the cache would hold state that was never made durable).
func TestBlobFailureFailsSaveAndLeavesCacheUntouched(t *testing.T) {
	cache := NewMemoryCache()
	s := New(&failingBlob{BlobStore: NewMemoryBlob(), putErr: errors.New("r2 down")}, cache)
	ops, del := sampleSnapshot(t)

	if err := s.Save(context.Background(), "d", ops, del); err == nil {
		t.Fatal("Save must report the durable-write failure")
	}
	if _, hit, _ := cache.Get(context.Background(), cacheKey("d")); hit {
		t.Fatal("cache was updated although the durable write failed")
	}
}

func TestBlobReadFailureAndCorruptDurableCopyAreErrors(t *testing.T) {
	s := New(&failingBlob{BlobStore: NewMemoryBlob(), getErr: errors.New("r2 down")}, nil)
	if _, _, err := s.Load(context.Background(), "d"); err == nil {
		t.Fatal("a failing blob read must surface as an error, not as an empty document")
	}

	blob := NewMemoryBlob()
	blob.Put(context.Background(), blobKey("d"), []byte("garbage"))
	if _, _, err := New(blob, nil).Load(context.Background(), "d"); err == nil {
		t.Fatal("a corrupt durable snapshot must be an error, not an empty document")
	}
}

var _ atomic.Int64 // keep import used if tests are trimmed
