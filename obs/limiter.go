package obs

import (
	"sync"
	"time"
)

// Limiter rate-limits LOG LINES (not work) per cause: at most one line per
// interval for each cause, and the next allowed line reports how many were
// suppressed in between.
//
// Why: failures come in bursts. When Redis goes down, every op of every
// document fails to publish; logging each one turns one incident into tens of
// thousands of lines, which hides the first useful line, fills disks and slows
// the process that is already in trouble. The counters in Metrics still count
// every event; the logs only need to say "this is happening, N times".
//
// Causes must come from a fixed set (like metric labels), so the maps stay
// small. Safe for concurrent use.
type Limiter struct {
	every time.Duration
	now   func() time.Time // replaceable in tests

	mu         sync.Mutex
	last       map[string]time.Time
	suppressed map[string]int
}

func NewLimiter(every time.Duration) *Limiter {
	return &Limiter{
		every:      every,
		now:        time.Now,
		last:       make(map[string]time.Time),
		suppressed: make(map[string]int),
	}
}

// Allow reports whether a line for cause may be logged now, and if so how
// many lines for that cause were suppressed since the previous one.
func (l *Limiter) Allow(cause string) (ok bool, suppressed int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	if last, seen := l.last[cause]; seen && now.Sub(last) < l.every {
		l.suppressed[cause]++
		return false, 0
	}
	l.last[cause] = now
	n := l.suppressed[cause]
	l.suppressed[cause] = 0
	return true, n
}

// Reset forgets every cause, so the next line for each is allowed. For tests
// that assert on log lines (the limiter is process-wide, so one test's lines
// would otherwise suppress the next test's).
func (l *Limiter) Reset() {
	l.mu.Lock()
	defer l.mu.Unlock()
	clear(l.last)
	clear(l.suppressed)
}
