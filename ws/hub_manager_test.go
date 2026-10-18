package ws

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
)

func TestValidDocID(t *testing.T) {
	valid := []string{"a", "doc-1", "My_Doc", "0123456789", strings.Repeat("x", 64)}
	invalid := []string{"", "has space", "a/b", "a:b", "doc?x=1", "héllo", "a\nb", strings.Repeat("x", 65)}
	for _, id := range valid {
		if !ValidDocID(id) {
			t.Errorf("ValidDocID(%q) = false, want true", id)
		}
	}
	for _, id := range invalid {
		if ValidDocID(id) {
			t.Errorf("ValidDocID(%q) = true, want false", id)
		}
	}
}

func TestGetReturnsSameHubForSameID(t *testing.T) {
	m := NewHubManager(10)
	a1, err := m.Get("a")
	if err != nil {
		t.Fatal(err)
	}
	a2, _ := m.Get("a")
	b, _ := m.Get("b")
	if a1 != a2 {
		t.Fatal("same id must return the same hub")
	}
	if a1 == b {
		t.Fatal("different ids must return different hubs")
	}
	if a1.doc == b.doc {
		t.Fatal("different documents must not share a *crdt.Document")
	}
	if m.Len() != 2 {
		t.Fatalf("Len = %d, want 2", m.Len())
	}
}

// 200 goroutines race to create the same document: exactly one hub may result.
func TestGetConcurrentCreatesOneHub(t *testing.T) {
	m := NewHubManager(10)
	const n = 200
	hubs := make([]*Hub, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			h, err := m.Get("shared")
			if err != nil {
				t.Error(err)
				return
			}
			hubs[i] = h
		}(i)
	}
	wg.Wait()
	for i := 1; i < n; i++ {
		if hubs[i] != hubs[0] {
			t.Fatalf("goroutine %d got a different hub", i)
		}
	}
	if m.Len() != 1 {
		t.Fatalf("Len = %d, want 1", m.Len())
	}
}

func TestGetRejectsInvalidAndEnforcesCap(t *testing.T) {
	m := NewHubManager(3)
	if _, err := m.Get("bad id"); !errors.Is(err, ErrInvalidDocID) {
		t.Fatalf("err = %v, want ErrInvalidDocID", err)
	}
	for i := 0; i < 3; i++ {
		if _, err := m.Get(fmt.Sprintf("d%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := m.Get("d3"); !errors.Is(err, ErrTooManyDocuments) {
		t.Fatalf("err = %v, want ErrTooManyDocuments", err)
	}
	if _, err := m.Get("d1"); err != nil { // existing docs still reachable at the cap
		t.Fatalf("existing doc should still be returned at the cap: %v", err)
	}
}
