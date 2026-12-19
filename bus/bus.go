// Package bus carries document operations between server Instances.
//
// Within one instance, A Hub talks to its clients through Go channels.
// Across instances there is no shared memory, so each instance publishes
// the ops it applies to a per-document channel ("doc:<id>") and subscribes
// to the same channel to receive everyone else's ops.
//
// The package is payload-agnostic: it moves opaque []byte and knows nothing
// about CRDTs or WebSocket messages.
package bus

import "context"

// Bus is the cross-instance transport. Two implementations exist: RedisBus
// (production) and MemoryBroker/MemoryBus (tests, single process).
type Bus interface {
	// Publish delivers payload to every OTHER instance currently
	// subscribed to docID. The publishing instance never receives its own
	// message back (filtered by origin, so the hub cannot create an infinite
	// apply-and-republish loop).
	Publish(ctx context.Context, docID string, payload []byte) error

	// Subscribe starts receiving messages for docID. It returns only AFTER
	// the subscription is active (the server has confirmed it), so a caller
	// can safely do "subscribe, then load a snapshot" knowing nothing
	// published from now on can be missed.
	Subscribe(ctx context.Context, docID string) (Subscription, error)
}

// Subscription is an active subscription to one document's channel.
type Subscription interface {
	// C yields payloads from other instances, in the order the broker
	// delivered them. It is closed when the subscription ends.
	C() <-chan []byte
	Close() error
}

// ChannelName is the pub/sub channel for a document: one channel per
// document, so an instance only receives traffic for rooms it serves
func ChannelName(docID string) string { return "doc:" + docID }
