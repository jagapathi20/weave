package obs

import (
	"testing"
	"time"
)

func TestLimiterAllowsOnePerIntervalPerCauseAndCountsTheRest(t *testing.T) {
	l := NewLimiter(time.Second)
	now := time.Unix(1000, 0)
	l.now = func() time.Time { return now }

	if ok, n := l.Allow("a"); !ok || n != 0 {
		t.Fatalf("first a: ok=%v suppressed=%d", ok, n)
	}
	for i := 0; i < 5; i++ {
		if ok, _ := l.Allow("a"); ok {
			t.Fatal("a allowed twice within the interval")
		}
	}
	if ok, _ := l.Allow("b"); !ok {
		t.Fatal("causes must be limited independently")
	}

	now = now.Add(999 * time.Millisecond)
	if ok, _ := l.Allow("a"); ok {
		t.Fatal("a allowed before the interval ended")
	}
	now = now.Add(time.Millisecond)
	if ok, n := l.Allow("a"); !ok || n != 6 {
		t.Fatalf("a after the interval: ok=%v suppressed=%d, want true, 6", ok, n)
	}
	now = now.Add(time.Second)
	if ok, n := l.Allow("a"); !ok || n != 0 {
		t.Fatalf("the suppressed count must reset: ok=%v suppressed=%d", ok, n)
	}
}
