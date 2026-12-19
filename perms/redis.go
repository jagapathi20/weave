package perms

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisNotifier publishes to "perms:<userID>:<docID>" and listens with ONE
// pattern subscription ("perms:*") for the whole instance.
//
// Redis pub/sub is at-most-once: a message published while a subscriber is
// disconnected is gone. The notifier therefore emits a RESYNC event whenever
// the subscription is re-established, so the Router makes every open
// connection re-check once. (Events lost WITHOUT a reconnect are not
// possible on a healthy connection; the periodic backstop in ws, a re-check on
// every re-auth, bounds anything else.)
type RedisNotifier struct{ rdb redis.UniversalClient }

func NewRedisNotifier(rdb redis.UniversalClient) *RedisNotifier { return &RedisNotifier{rdb: rdb} }

func (n *RedisNotifier) Notify(ctx context.Context, e Event) error {
	return n.rdb.Publish(ctx, channelFor(e), "1").Err()
}

func (n *RedisNotifier) Subscribe(ctx context.Context) (<-chan Event, error) {
	ps := n.rdb.PSubscribe(ctx, channelPrefix+"*")
	// Block until Redis confirms the subscription: from here on nothing
	// published is missed.
	if _, err := ps.Receive(ctx); err != nil {
		ps.Close()
		return nil, err
	}
	out := make(chan Event, 1024)
	go func() {
		defer close(out)
		defer ps.Close()
		send := func(e Event) bool {
			select {
			case out <- e:
				return true
			case <-ctx.Done():
				return false
			}
		}
		for {
			msg, err := ps.Receive(ctx)
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				// go-redis re-dials and re-subscribes on the NEXT Receive.
				select {
				case <-time.After(250 * time.Millisecond):
				case <-ctx.Done():
					return
				}
				continue
			}
			switch m := msg.(type) {
			case *redis.Message:
				if e, ok := parseChannel(m.Channel); ok {
					if !send(e) {
						return
					}
				}
			case *redis.Subscription:
				// The first confirmation was consumed above, so any later one
				// means the connection was re-established: we may have missed events.
				if m.Kind == "psubscribe" && !send(Event{}) {
					return
				}
			}
		}
	}()
	return out, nil
}
