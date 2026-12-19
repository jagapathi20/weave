// Package perms carries "a permission may have changed" signals from whoever
// changed it to every open WebSocket it could affect, across instances.
//
// An event is only a TRIGGER. It carries no access level: a receiver must
// re-ask the database ("what may this user do now?") and act on THAT answer.
// A forged, duplicated or stale event can therefore at worst cause one extra
// query, never grant or revoke anything by itself.
package perms

import (
	"context"
	"strings"
	"sync"
	"time"
)

// AllUsers as an Event's UserID means "everyone connected to this document":
// used when the document itself changed (link sharing toggled, document deleted).
const AllUsers = "all"

// Event says access to DocID may have changed for UserID (or for AllUsers).
// The zero Event is a RESYNC marker: "you may have missed events, re-check
// everything".
type Event struct {
	DocID  string
	UserID string
}

func (e Event) resync() bool { return e.DocID == "" && e.UserID == "" }

// Notifier moves events between processes.
type Notifier interface {
	// Notify publishes e to every instance, this one included.
	Notify(ctx context.Context, e Event) error
	// Subscribe returns a channel of events. It returns only once the
	// subscription is ACTIVE, so anything published after it returns is
	// delivered (this is what makes "watch first, then check" safe).
	Subscribe(ctx context.Context) (<-chan Event, error)
}

// ---- Router: in-process fan-out -------------------------------------------------

// Watch is one connection's interest in one (document, user). C receives a
// value when the connection should re-check its access. C has room for ONE
// pending signal: a burst of events collapses into a single re-check, which is
// correct because the re-check reads the CURRENT state.
type Watch struct {
	C <-chan struct{}

	c    chan struct{}
	r    *Router
	doc  string
	user string
	once sync.Once
}

// Stop ends the watch. Safe to call more than once.
func (w *Watch) Stop() {
	w.once.Do(func() {
		w.r.mu.Lock()
		defer w.r.mu.Unlock()
		set := w.r.byDoc[w.doc]
		delete(set, w)
		if len(set) == 0 {
			delete(w.r.byDoc, w.doc)
		}
	})
}

// Router holds every open connection's Watch on THIS instance and routes
// incoming events to the right ones. One Router (and so ONE Redis
// subscription) per instance, however many sockets are open: a subscription
// per socket would cost one Redis connection-side subscription per browser tab.
type Router struct {
	mu    sync.Mutex
	byDoc map[string]map[*Watch]struct{}
	retry time.Duration // pause between resubscribe attempts in Serve
}

func NewRouter() *Router {
	return &Router{byDoc: map[string]map[*Watch]struct{}{}, retry: 2 * time.Second}
}

// Watch registers interest. Call it BEFORE reading the permission you act on:
// a change that lands after registration produces an event, a change before it
// is seen by the read. Either order of the two steps loses changes.
func (r *Router) Watch(docID, userID string) *Watch {
	c := make(chan struct{}, 1)
	w := &Watch{C: c, c: c, r: r, doc: docID, user: userID}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.byDoc[docID] == nil {
		r.byDoc[docID] = map[*Watch]struct{}{}
	}
	r.byDoc[docID][w] = struct{}{}
	return w
}

// Watchers returns how many watches are registered (for tests and metrics).
func (r *Router) Watchers() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, s := range r.byDoc {
		n += len(s)
	}
	return n
}

func poke(w *Watch) {
	select {
	case w.c <- struct{}{}:
	default: // a signal is already pending; it will cover this one
	}
}

// Dispatch delivers e to the matching watches. It never blocks.
func (r *Router) Dispatch(e Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e.resync() {
		for _, set := range r.byDoc {
			for w := range set {
				poke(w)
			}
		}
		return
	}
	for w := range r.byDoc[e.DocID] {
		if e.UserID == AllUsers || w.user == e.UserID {
			poke(w)
		}
	}
}

// Run subscribes to n and dispatches until ctx ends or the subscription closes.
func (r *Router) Run(ctx context.Context, n Notifier) error {
	ch, err := n.Subscribe(ctx)
	if err != nil {
		return err
	}
	for {
		select {
		case e, ok := <-ch:
			if !ok {
				return ctx.Err()
			}
			r.Dispatch(e)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Serve runs the router until ctx ends, resubscribing after any failure.
// After every failure it dispatches a RESYNC: events published while the
// subscription was down are gone (pub/sub is at-most-once), so every open
// connection re-checks its access once.
func (r *Router) Serve(ctx context.Context, n Notifier, logf func(format string, args ...any)) {
	for ctx.Err() == nil {
		err := r.Run(ctx, n)
		if ctx.Err() != nil {
			return
		}
		logf("perms: subscription ended (%v); retrying in %v", err, r.retry)
		select {
		case <-time.After(r.retry):
		case <-ctx.Done():
			return
		}
		r.Dispatch(Event{})
	}
}

// ---- memory notifier (single instance, tests) -------------------------------------

type MemoryNotifier struct {
	mu   sync.Mutex
	subs []*memSub
}

type memSub struct {
	ch  chan Event
	ctx context.Context
}

func NewMemoryNotifier() *MemoryNotifier { return &MemoryNotifier{} }

func (m *MemoryNotifier) Notify(ctx context.Context, e Event) error {
	m.mu.Lock()
	subs := append([]*memSub(nil), m.subs...)
	m.mu.Unlock()
	for _, s := range subs {
		select {
		case s.ch <- e:
		case <-s.ctx.Done():
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (m *MemoryNotifier) Subscribe(ctx context.Context) (<-chan Event, error) {
	s := &memSub{ch: make(chan Event, 256), ctx: ctx}
	m.mu.Lock()
	m.subs = append(m.subs, s)
	m.mu.Unlock()
	return s.ch, nil
}

// ---- helpers shared with the Redis notifier -----------------------------------

const channelPrefix = "perms:"

func channelFor(e Event) string { return channelPrefix + e.UserID + ":" + e.DocID }

// parseChannel reverses channelFor. User ids are UUIDs (or "all") and document
// ids are [A-Za-z0-9_-], so neither contains ':' and the split is unambiguous.
func parseChannel(ch string) (Event, bool) {
	rest, ok := strings.CutPrefix(ch, channelPrefix)
	if !ok {
		return Event{}, false
	}
	user, doc, ok := strings.Cut(rest, ":")
	if !ok || user == "" || doc == "" || strings.Contains(doc, ":") {
		return Event{}, false
	}
	return Event{DocID: doc, UserID: user}, true
}
