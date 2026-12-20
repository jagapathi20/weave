package bus

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/redis/go-redis/v9"
)

// wire is what actually travels through Redis: the payload plus the id of
// the instance that published it, so receivers can drop their own echoes,
// and the trace id of the client message behind it.
type wire struct {
	Origin  string          `json:"o"`
	Trace   string          `json:"t,omitempty"`
	Payload json.RawMessage `json:"p"`
}

// RedisBus implements Bus on top of Redis PUBLISH/SUBSCRIBE.
//
// Redis pub/sub is fire-and-forget: a message goes to the subscribers that
// exist at that instant, and nothing is stored or replayed. That is exactly
// why Subscribe waits for the server's confirmation (see Bus.Subscribe), and
// why a dropped connection can lose messages(documented limitation).
type RedisBus struct {
	rdb        *redis.Client
	instanceID string
}

func NewRedisBus(rdb *redis.Client, instanceID string) *RedisBus {
	return &RedisBus{rdb: rdb, instanceID: instanceID}
}

func (b *RedisBus) Publish(ctx context.Context, docID string, msg Message) error {
	data, err := json.Marshal(wire{Origin: b.instanceID, Trace: msg.Trace, Payload: msg.Payload})
	if err != nil {
		return err
	}
	return b.rdb.Publish(ctx, ChannelName(docID), data).Err()
}

const subscriptionBuffer = 1024

func (b *RedisBus) Subscribe(ctx context.Context, docID string) (Subscription, error) {
	ps := b.rdb.Subscribe(ctx, ChannelName(docID))

	// Receive blocks until Redis answers the SUBSCRIBE with its confirmation.
	// Without this wait, Subscribe could return before Redis has registered
	// us and a message published in that window would be lost
	if _, err := ps.Receive(ctx); err != nil {
		ps.Close()
		return nil, err
	}

	out := make(chan Message, subscriptionBuffer)
	go func() {
		defer close(out)
		for msg := range ps.Channel(redis.WithChannelSize(subscriptionBuffer)) {
			var w wire
			if err := json.Unmarshal([]byte(msg.Payload), &w); err != nil {
				slog.Warn("bus: dropping malformed message", "channel", msg.Channel, "err", err)
				continue
			}
			if w.Origin == b.instanceID {
				continue // our own publish echoed back by redis
			}
			out <- Message{Payload: w.Payload, Trace: w.Trace}
		}
	}()
	return &redisSub{ps: ps, out: out}, nil
}

type redisSub struct {
	ps  *redis.PubSub
	out chan Message
}

func (s *redisSub) C() <-chan Message { return s.out }
func (s *redisSub) Close() error      { return s.ps.Close() }
