package bus

import (
	"context"
	"testing"
)

// The in-memory broker must mimic the properties the hub relies on.
func TestMemory_SemanticsMatchRedis(t *testing.T) {
	ctx := context.Background()
	br := NewMemoryBroker()
	a, b := br.NewBus("A"), br.NewBus("B")

	a.Publish(ctx, "d", Message{Payload: []byte("early")}) // nobody subscribed: dropped, no replay

	subA, _ := a.Subscribe(ctx, "d")
	subB, _ := b.Subscribe(ctx, "d")

	a.Publish(ctx, "d", Message{Payload: []byte("1")})
	a.Publish(ctx, "d", Message{Payload: []byte("2")})

	if len(subA.C()) != 0 {
		t.Fatal("publisher received its own message")
	}
	if len(subB.C()) != 2 || string((<-subB.C()).Payload) != "1" || string((<-subB.C()).Payload) != "2" {
		t.Fatal("subscriber must see exactly 1, 2 in order, and not the early message")
	}

	subB.Close()
	a.Publish(ctx, "d", Message{Payload: []byte("3")}) // closed subscription must not panic or receive
}

// The trace id travels beside the payload, which arrives byte for byte.
func TestMemoryBusCarriesTheTrace(t *testing.T) {
	ctx := context.Background()
	broker := NewMemoryBroker()
	a, b := broker.NewBus("A"), broker.NewBus("B")
	sub, _ := b.Subscribe(ctx, "d")
	defer sub.Close()
	a.Publish(ctx, "d", Message{Payload: []byte(`{"x":1}`), Trace: "t-123"})
	got := <-sub.C()
	if got.Trace != "t-123" || string(got.Payload) != `{"x":1}` {
		t.Fatalf("got %+v", got)
	}
}
