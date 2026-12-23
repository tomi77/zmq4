package zmq4

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"
)

func filterEntries(f *topicFilter) int {
	if f == nil {
		return 0
	}
	var count func(*topicNode) int
	count = func(n *topicNode) (c int) {
		if n.end {
			c = 1
		}
		for _, k := range n.kids {
			c += count(k)
		}
		return c
	}
	return count(f.root.Load())
}

// restartSUB binds a new subscriber to topic at ep and returns it once the
// publisher reaches it.
func restartSUB(t *testing.T, ctx context.Context, pub *PUB, ep, topic string) *SUB {
	t.Helper()
	sub := NewSUB()
	t.Cleanup(func() { sub.Close() })
	if err := sub.Subscribe(topic); err != nil {
		t.Fatal(err)
	}
	for sub.Bind(ctx, ep) != nil {
		time.Sleep(time.Millisecond)
	}
	for ctx.Err() == nil {
		pub.Send(ctx, NewStringMsg(topic)) //nolint:errcheck // PUB drops
		c, cancel := context.WithTimeout(ctx, 5*time.Millisecond)
		_, err := sub.Recv(c)
		cancel()
		if err == nil {
			return sub
		}
	}
	t.Fatalf("%q never arrived", topic)
	return nil
}

// A connecting publisher keeps the subscriptions of a lost peer for the next
// connection, but not those of all the connections before it.
func TestPublisherFilterDoesNotPileUp(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ep := "tcp://" + ln.Addr().String()
	ln.Close()
	first := NewSUB()
	if err := first.Bind(ctx, ep); err != nil {
		t.Fatal(err)
	}
	pub := NewPUB(WithReconnect(time.Millisecond, 5*time.Millisecond))
	defer pub.Close()
	if err := pub.Connect(ctx, ep); err != nil {
		t.Fatal(err)
	}
	first.Close()

	var sub *SUB
	for i := range 6 {
		if sub != nil {
			sub.Close()
		}
		sub = restartSUB(t, ctx, pub, ep, fmt.Sprintf("session-%d", i))
		pp := pub.pubPipes.all()[0]
		if n := filterEntries(pp.topicFilter) + filterEntries(pp.inherited); n > 2 {
			t.Fatalf("after %d restarts the publisher holds %d topics", i, n)
		}
	}

	// A topic kept from the connection before ends with one cancel.
	for range 2 {
		sub.Close()
		sub = restartSUB(t, ctx, pub, ep, "same")
	}
	if err := sub.Unsubscribe("same"); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(time.Second); pub.pubPipes.all()[0].matches([]byte("same")); {
		if time.Now().After(deadline) {
			t.Fatal("still sent after the cancel")
		}
		time.Sleep(time.Millisecond)
	}
}
