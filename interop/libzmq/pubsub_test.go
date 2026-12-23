//go:build libzmq

package libzmq

import (
	"context"
	"fmt"
	"testing"
	"time"

	pz "github.com/pebbe/zmq4"
	"github.com/tomi77/zmq4"
)

// A PUB that connects loses nothing in the middle of a stream while its
// subscriber comes back: the subscriptions are in force from the first message.
func TestPUBStreamAcrossReconnect(t *testing.T) {
	ep := freeEndpoint(t)
	subscriber := func() *pz.Socket {
		s := peer(t, pz.SUB)
		check(t, s.SetRcvhwm(0))
		check(t, s.SetSubscribe(""))
		rebind(t, s, ep)
		return s
	}
	first := subscriber()
	check(t, first.SetRcvtimeo(50*time.Millisecond))
	pub := zmq4.NewPUB(zmq4.WithSndHWM(1000000), zmq4.WithReconnect(20*time.Millisecond, 20*time.Millisecond))
	t.Cleanup(func() { pub.Close() })
	check(t, pub.Connect(ctx(t), ep))
	deliver(t,
		func() error { return pub.Send(ctx(t), zmq4.NewStringMsg("-1")) },
		func() error { _, err := first.Recv(0); return err })
	check(t, first.Close())
	time.Sleep(100 * time.Millisecond)

	second := subscriber()
	n := 0
	for end := time.Now().Add(200 * time.Millisecond); time.Now().Before(end); n++ {
		pub.Send(context.Background(), zmq4.NewStringMsg(fmt.Sprint(n)))
		for t0 := time.Now(); time.Since(t0) < 5*time.Microsecond; {
		}
	}
	for want := range n {
		got, err := second.Recv(0)
		check(t, err)
		if got != fmt.Sprint(want) {
			t.Fatalf("received %s, want %d of %d", got, want, n)
		}
	}
}

// Cancelling what was never subscribed does not end the subscription of another
// subscriber behind the same libzmq proxy.
func TestUnmatchedCancelThroughLibzmqProxy(t *testing.T) {
	front, back := freeEndpoint(t), freeEndpoint(t)
	xsub, xpub := peer(t, pz.XSUB), peer(t, pz.XPUB)
	check(t, xsub.Bind(front))
	check(t, xpub.Bind(back))
	check(t, xsub.SetRcvtimeo(5*time.Millisecond))
	check(t, xpub.SetRcvtimeo(5*time.Millisecond))
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if m, err := xsub.RecvMessage(0); err == nil {
				xpub.SendMessage(m)
			}
			if m, err := xpub.RecvMessage(0); err == nil {
				xsub.SendMessage(m)
			}
		}
	}()
	defer func() { close(stop); <-stopped }()

	pub, other := peer(t, pz.PUB), peer(t, pz.SUB)
	check(t, pub.Connect(front))
	check(t, other.SetSubscribe("x"))
	check(t, other.Connect(back))
	time.Sleep(300 * time.Millisecond)
	for name, s := range map[string]interface {
		Connect(context.Context, string) error
		Unsubscribe(string) error
		Close() error
	}{"SUB": zmq4.NewSUB(), "XSUB": zmq4.NewXSUB()} {
		defer s.Close()
		check(t, s.Connect(ctx(t), back))
		check(t, s.Unsubscribe("x"))
		time.Sleep(200 * time.Millisecond)
		pub.Send("x", 0)
		if _, err := other.Recv(0); err != nil {
			t.Fatalf("after %s.Unsubscribe the other subscriber receives nothing: %v", name, err)
		}
	}
}

// Both drop what is queued for a topic that is unsubscribed.
func TestQueuedAfterUnsubscribeLikeLibzmq(t *testing.T) {
	ep := freeEndpoint(t)
	pub := peer(t, pz.PUB)
	check(t, pub.Bind(ep))
	lib, ours := peer(t, pz.SUB), zmq4.NewSUB()
	t.Cleanup(func() { ours.Close() })
	for _, topic := range []string{"a", "b"} {
		check(t, lib.SetSubscribe(topic))
		check(t, ours.Subscribe(topic))
	}
	check(t, lib.Connect(ep))
	check(t, ours.Connect(ctx(t), ep))
	time.Sleep(200 * time.Millisecond)
	for _, m := range []string{"a1", "a2", "b", "a3"} {
		pub.Send(m, 0)
	}
	time.Sleep(200 * time.Millisecond)
	check(t, lib.SetUnsubscribe("a"))
	check(t, ours.Unsubscribe("a"))
	if got, err := lib.Recv(0); err != nil || got != "b" {
		t.Fatalf("libzmq: %q, %v", got, err)
	}
	if got, err := ours.Recv(ctx(t)); err != nil || got.String() != "b" {
		t.Fatalf("ours: %q, %v", got, err)
	}
}
