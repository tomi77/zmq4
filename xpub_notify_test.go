package zmq4_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

func notifyCtx(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

// notifications returns what XPUB.Recv reports until it has been quiet for a
// while.
func notifications(x *zmq4.XPUB) []string {
	var got []string
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		msg, err := x.Recv(ctx)
		cancel()
		if err != nil {
			return got
		}
		got = append(got, msg.String())
	}
}

func boundXPUB(t *testing.T, ep string, opts ...zmq4.Option) *zmq4.XPUB {
	t.Helper()
	x := zmq4.NewXPUB(opts...)
	t.Cleanup(func() { x.Close() })
	if err := x.Bind(notifyCtx(t, 5*time.Second), ep); err != nil {
		t.Fatal(err)
	}
	return x
}

func connectedSUB(t *testing.T, ep string, topics ...string) *zmq4.SUB {
	t.Helper()
	s := zmq4.NewSUB()
	t.Cleanup(func() { s.Close() })
	for _, topic := range topics {
		if err := s.Subscribe(topic); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Connect(notifyCtx(t, 5*time.Second), ep); err != nil {
		t.Fatal(err)
	}
	return s
}

// The queue holds RcvHWM notifications for an application that reads late.
func TestXPUBKeepsNotificationsUpToRcvHWM(t *testing.T) {
	for name, c := range map[string]struct {
		opts       []zmq4.Option
		sent, want int
	}{
		"default": {nil, 800, 800},
		"raised":  {[]zmq4.Option{zmq4.WithRcvHWM(3000)}, 2500, 2500},
		"lowered": {[]zmq4.Option{zmq4.WithRcvHWM(10)}, 50, 10},
	} {
		t.Run(name, func(t *testing.T) {
			ep := freeEndpoint(t)
			x := boundXPUB(t, ep, c.opts...)
			topics := make([]string, c.sent)
			for i := range topics {
				topics[i] = fmt.Sprint("topic-", i)
			}
			connectedSUB(t, ep, topics...)
			time.Sleep(500 * time.Millisecond)
			if got := len(notifications(x)); got != c.want {
				t.Fatalf("got %d notifications, want %d", got, c.want)
			}
		})
	}
}

// A subscriber that goes away takes its subscriptions with it.
func TestXPUBReportsCancelOnDisconnect(t *testing.T) {
	for _, transport := range []string{"tcp", "inproc"} {
		t.Run(transport, func(t *testing.T) {
			ep := freeEndpoint(t)
			if transport == "inproc" {
				ep = "inproc://xpub-gone"
			}
			x := boundXPUB(t, ep)
			s := connectedSUB(t, ep, "a", "b")
			if got := notifications(x); fmt.Sprintf("%q", got) != `["\x01a" "\x01b"]` && fmt.Sprintf("%q", got) != `["\x01b" "\x01a"]` {
				t.Fatalf("subscribe: %q", got)
			}
			s.Close()
			got := notifications(x)
			if fmt.Sprintf("%q", got) != `["\x00a" "\x00b"]` && fmt.Sprintf("%q", got) != `["\x00b" "\x00a"]` {
				t.Fatalf("on disconnect: %q", got)
			}
		})
	}
}

// XPUB reports changes: not a subscription the peer already has, and not the
// cancelling of one it does not have.
func TestXPUBReportsOnlyChanges(t *testing.T) {
	ep := freeEndpoint(t)
	x := boundXPUB(t, ep)
	s := zmq4.NewXSUB()
	defer s.Close()
	ctx := notifyCtx(t, 5*time.Second)
	if err := s.Connect(ctx, ep); err != nil {
		t.Fatal(err)
	}
	for _, frame := range []string{"\x00never", "\x01a", "\x01a", "\x00other"} {
		if err := s.Send(ctx, zmq4.NewStringMsg(frame)); err != nil {
			t.Fatal(err)
		}
	}
	if got := fmt.Sprintf("%q", notifications(x)); got != `["\x01a"]` {
		t.Fatalf("got %s", got)
	}
}

// Through a proxy the publisher stays subscribed while any subscriber wants the
// topic, and no longer.
func TestProxyUnsubscribesWhenSubscribersLeave(t *testing.T) {
	back, front := freeEndpoint(t), freeEndpoint(t)
	publisher := boundXPUB(t, back)
	xsub := zmq4.NewXSUB()
	defer xsub.Close()
	if err := xsub.Connect(notifyCtx(t, 5*time.Second), back); err != nil {
		t.Fatal(err)
	}
	xpub := boundXPUB(t, front)
	go func() {
		for {
			msg, err := xpub.Recv(context.Background())
			if err != nil {
				return
			}
			if xsub.Send(context.Background(), msg) != nil {
				return
			}
		}
	}()

	first := connectedSUB(t, front, "a")
	second := connectedSUB(t, front, "a")
	if got := fmt.Sprintf("%q", notifications(publisher)); got != `["\x01a" "\x01a"]` && got != `["\x01a"]` {
		t.Fatalf("subscribe: %s", got)
	}
	first.Close()
	if got := notifications(publisher); len(got) != 0 {
		t.Fatalf("after the first left: %q", got)
	}
	second.Close()
	if got := fmt.Sprintf("%q", notifications(publisher)); got != `["\x00a"]` {
		t.Fatalf("after the last left: %s", got)
	}
}

// An XPUB that connects reports the cancel when the peer goes, and the
// subscription again when it is back.
func TestXPUBReportsAcrossReconnect(t *testing.T) {
	ep := freeEndpoint(t)
	ctx := notifyCtx(t, 5*time.Second)
	bind := func() *zmq4.SUB {
		s := zmq4.NewSUB()
		t.Cleanup(func() { s.Close() })
		if err := s.Subscribe("a"); err != nil {
			t.Fatal(err)
		}
		if err := s.Bind(ctx, ep); err != nil {
			t.Fatal(err)
		}
		return s
	}
	first := bind()
	x := zmq4.NewXPUB(zmq4.WithReconnect(10*time.Millisecond, 50*time.Millisecond))
	defer x.Close()
	if err := x.Connect(ctx, ep); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprintf("%q", notifications(x)); got != `["\x01a"]` {
		t.Fatalf("first connection: %s", got)
	}
	first.Close()
	if got := fmt.Sprintf("%q", notifications(x)); got != `["\x00a"]` {
		t.Fatalf("after the peer left: %s", got)
	}
	bind()
	if got := fmt.Sprintf("%q", notifications(x)); got != `["\x01a"]` {
		t.Fatalf("after it came back: %s", got)
	}
}

// A subscribe lost to a full queue must not be followed by its cancel: a proxy
// would take that cancel out of another subscriber's count.
func TestXPUBDoesNotCancelWhatItDidNotReport(t *testing.T) {
	ep := freeEndpoint(t)
	x := boundXPUB(t, ep, zmq4.WithRcvHWM(1))
	connectedSUB(t, ep, "a")
	time.Sleep(200 * time.Millisecond) // fills the queue
	second := connectedSUB(t, ep, "b")
	time.Sleep(200 * time.Millisecond)
	if got := fmt.Sprintf("%q", notifications(x)); got != `["\x01a"]` {
		t.Fatalf("got %s", got)
	}
	second.Close()
	if got := notifications(x); len(got) != 0 {
		t.Fatalf("after the unreported subscriber left: %q", got)
	}
}

// A cancel from a peer that never subscribed does not reach the publisher, where
// it would end somebody else's subscription.
func TestProxyIgnoresCancelWithoutSubscribe(t *testing.T) {
	back, front := freeEndpoint(t), freeEndpoint(t)
	publisher := boundXPUB(t, back)
	xsub := zmq4.NewXSUB()
	defer xsub.Close()
	if err := xsub.Connect(notifyCtx(t, 5*time.Second), back); err != nil {
		t.Fatal(err)
	}
	xpub := boundXPUB(t, front)
	go func() {
		for {
			msg, err := xpub.Recv(context.Background())
			if err != nil {
				return
			}
			if xsub.Send(context.Background(), msg) != nil {
				return
			}
		}
	}()

	connectedSUB(t, front, "a")
	if got := fmt.Sprintf("%q", notifications(publisher)); got != `["\x01a"]` {
		t.Fatalf("subscribe: %s", got)
	}
	stray := zmq4.NewXSUB()
	defer stray.Close()
	if err := stray.Connect(notifyCtx(t, 5*time.Second), front); err != nil {
		t.Fatal(err)
	}
	if err := stray.Send(notifyCtx(t, time.Second), zmq4.Message{[]byte("\x00a")}); err != nil {
		t.Fatal(err)
	}
	if got := notifications(publisher); len(got) != 0 {
		t.Fatalf("after the stray cancel: %q", got)
	}
}
