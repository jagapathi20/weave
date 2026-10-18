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

	a.Publish(ctx, "d", []byte("early")) // nobody subscribed: dropped, no replay

	subA, _ := a.Subscribe(ctx, "d")
	subB, _ := b.Subscribe(ctx, "d")

	a.Publish(ctx, "d", []byte("1"))
	a.Publish(ctx, "d", []byte("2"))

	if len(subA.C()) != 0 {
		t.Fatal("publisher received its own message")
	}
	if len(subB.C()) != 2 || string(<-subB.C()) != "1" || string(<-subB.C()) != "2" {
		t.Fatal("subscriber must see exactly 1, 2 in order, and not the early message")
	}

	subB.Close()
	a.Publish(ctx, "d", []byte("3")) // closed subscription must not panic or receive
}
