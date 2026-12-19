package ws

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestAfterSaveHook(t *testing.T) {
	spy := newSpy()
	var mu sync.Mutex
	var seen []string
	hookErr := error(nil)
	st := WithAfterSave(spy, func(ctx context.Context, id string) error {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, id)
		return hookErr
	})
	ctx := context.Background()
	ops := chain("w", 2)

	// success: the hook runs once, with the document id
	if err := st.Save(ctx, "doc-a", ops, nil); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 1 || seen[0] != "doc-a" {
		t.Fatalf("hook calls = %v, want [doc-a]", seen)
	}

	// a failing hook must not fail the save
	hookErr = errors.New("metadata db down")
	if err := st.Save(ctx, "doc-b", ops, nil); err != nil {
		t.Fatalf("a hook failure must not fail the save: %v", err)
	}

	// a failing save must NOT call the hook
	spy.failFirst.Store(1)
	before := len(seen)
	if err := st.Save(ctx, "doc-c", ops, nil); err == nil {
		t.Fatal("expected the save error to be returned")
	}
	if len(seen) != before {
		t.Fatalf("hook ran although the save failed: %v", seen)
	}

	// Load passes straight through
	if got, _, err := st.Load(ctx, "doc-a"); err != nil || len(got) != 2 {
		t.Fatalf("Load through the decorator: %d ops, %v", len(got), err)
	}
}

// End to end through a hub: after a flush, the hook sees the document id.
func TestHubFlushTriggersAfterSaveHook(t *testing.T) {
	spy := newSpy()
	got := make(chan string, 4)
	st := WithAfterSave(spy, func(ctx context.Context, id string) error { got <- id; return nil })
	mgr := NewHubManager(10, WithPersistence(st, 20*time.Millisecond))
	h, w := hubWithWriter(t, mgr, "hooked")
	feed(h, w, chain("w", 2))

	select {
	case id := <-got:
		if id != "hooked" {
			t.Fatalf("hook got %q", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the hook was never called after a flush")
	}
}
