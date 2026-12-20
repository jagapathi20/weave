package ws

import (
	"crypto/rand"
	"log/slog"
	"time"

	"github.com/jagapathi20/weave/obs"
)

// newTraceID returns a fresh id for one client message: 128 random bits as
// 26 base32 characters.
//
// A trace id follows ONE message through readPump, the hub, Redis and the hub
// of every other instance, so its log lines can be found together. It is
// deliberately NOT the CRDT id {Counter, SiteID}: that is the permanent
// identity of a CHARACTER, and different messages share it (an undo is a
// delete that targets an existing character's id). One message, one trace.
func newTraceID() string { return rand.Text() }

// failLog limits failure log lines to one per second per cause, process-wide
// (see obs.Limiter). Every event is still counted in the metrics.
var failLog = obs.NewLimiter(time.Second)

// warnLimited logs a warning for cause unless one was logged in the last
// second; the next line that gets through says how many were skipped.
// cause must come from a fixed set of strings.
func warnLimited(l *slog.Logger, cause, msg string, args ...any) {
	ok, suppressed := failLog.Allow(cause)
	if !ok {
		return
	}
	if suppressed > 0 {
		args = append(args, "suppressed", suppressed)
	}
	l.Warn(msg, args...)
}
