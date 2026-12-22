//go:build knownbugs

// Regression tests for bugs that are confirmed but not fixed yet. They are
// expected to FAIL and are therefore excluded from the default test run:
//
//	go test -tags knownbugs -run KnownBug .
//
// When a bug is fixed, move its test into the regular test files.
package zmq4_test

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/transport"
	"github.com/tomi77/zmq4/internal/wire"
)

func within(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

type binder interface {
	Bind(context.Context, string) error
	Close() error
}

type connecter interface {
	Connect(context.Context, string) error
	Close() error
}

// connectPair binds srv, connects cli to it and returns the endpoint.
func connectPair(t *testing.T, srv binder, cli connecter) string {
	t.Helper()
	ep := freeEndpoint(t)
	t.Cleanup(func() { srv.Close(); cli.Close() })
	if err := srv.Bind(psCtx(t), ep); err != nil {
		t.Fatalf("bind: %v", err)
	}
	if err := cli.Connect(psCtx(t), ep); err != nil {
		t.Fatalf("connect: %v", err)
	}
	return ep
}

func countReceived(t *testing.T, pull *zmq4.PULL, want int) int {
	t.Helper()
	n := 0
	for n < want {
		if _, err := pull.Recv(within(t, 300*time.Millisecond)); err != nil {
			break
		}
		n++
	}
	return n
}

func TestKnownBugREQDeliversStaleReply(t *testing.T) {
	rep, req := zmq4.NewREP(), zmq4.NewREQ()
	connectPair(t, rep, req)
	ctx := psCtx(t)

	if err := req.Send(ctx, zmq4.NewStringMsg("one")); err != nil {
		t.Fatal(err)
	}
	if _, err := req.Recv(within(t, 100*time.Millisecond)); err == nil {
		t.Fatal("expected a timeout")
	}
	m, err := rep.Recv(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := rep.Send(ctx, zmq4.NewStringMsg("reply-to-"+m.String())); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if err := req.Send(ctx, zmq4.NewStringMsg("two")); err != nil {
		t.Fatal(err)
	}
	r, err := req.Recv(within(t, 500*time.Millisecond))
	if err == nil && r.String() != "reply-to-two" {
		t.Fatalf("request two got %q", r.String())
	}
}

func TestKnownBugQueuedMessagesLostWhenPeerLeaves(t *testing.T) {
	pull, push := zmq4.NewPULL(), zmq4.NewPUSH()
	connectPair(t, pull, push)
	for range 100 {
		if err := push.Send(psCtx(t), zmq4.NewStringMsg("m")); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(500 * time.Millisecond) // everything is queued on the PULL side
	push.Close()
	time.Sleep(200 * time.Millisecond)
	if n := countReceived(t, pull, 100); n != 100 {
		t.Fatalf("received %d/100", n)
	}
}

func TestKnownBugCloseDropsPendingSends(t *testing.T) {
	pull, push := zmq4.NewPULL(), zmq4.NewPUSH()
	connectPair(t, pull, push)
	for range 1000 {
		if err := push.Send(psCtx(t), zmq4.NewMsg(make([]byte, 1024))); err != nil {
			t.Fatal(err)
		}
	}
	push.Close()
	if n := countReceived(t, pull, 1000); n != 1000 {
		t.Fatalf("received %d/1000", n)
	}
}

func TestKnownBugROUTERLosesRouteOnDuplicateIdentity(t *testing.T) {
	router := zmq4.NewROUTER()
	a := zmq4.NewDEALER(zmq4.WithIdentity([]byte("x")))
	b := zmq4.NewDEALER(zmq4.WithIdentity([]byte("x")))
	ep := connectPair(t, router, a)
	t.Cleanup(func() { b.Close() })
	time.Sleep(50 * time.Millisecond)
	if err := b.Connect(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	a.Close()
	time.Sleep(100 * time.Millisecond)
	if err := router.Send(psCtx(t), zmq4.Message{[]byte("x"), []byte("hi")}); err != nil {
		t.Fatalf("b is still connected: %v", err)
	}
}

func TestKnownBugDisconnectedPeerLeaks(t *testing.T) {
	for _, tc := range []struct {
		name string
		srv  binder
		cli  func() connecter
	}{
		{"PULL", zmq4.NewPULL(), func() connecter { return zmq4.NewPUSH() }},
		{"PUB", zmq4.NewPUB(), func() connecter { return zmq4.NewSUB() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ep := freeEndpoint(t)
			t.Cleanup(func() { tc.srv.Close() })
			if err := tc.srv.Bind(psCtx(t), ep); err != nil {
				t.Fatal(err)
			}
			before := runtime.NumGoroutine()
			for range 50 {
				c := tc.cli()
				if err := c.Connect(psCtx(t), ep); err != nil {
					t.Fatal(err)
				}
				time.Sleep(2 * time.Millisecond)
				c.Close()
			}
			time.Sleep(time.Second)
			if extra := runtime.NumGoroutine() - before; extra > 5 {
				t.Fatalf("%d goroutines left after 50 disconnects", extra)
			}
		})
	}
}

func TestKnownBugSendIgnoresContext(t *testing.T) {
	pull := zmq4.NewPULL(zmq4.WithRcvHWM(1))
	push := zmq4.NewPUSH(zmq4.WithSndHWM(1))
	connectPair(t, pull, push)
	ctx := within(t, 500*time.Millisecond)
	done := make(chan error, 1)
	go func() {
		for {
			if err := push.Send(ctx, zmq4.NewMsg(make([]byte, 64<<10))); err != nil {
				done <- err
				return
			}
		}
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Send is still blocked 3s after it started with a 500ms context")
	}
}

func TestKnownBugCloseWithFullReceiveQueueKeepsConnection(t *testing.T) {
	events := make(chan zmq4.SocketEvent, 100)
	pull := zmq4.NewPULL(zmq4.WithRcvHWM(1))
	push := zmq4.NewPUSH(zmq4.WithMonitor(events))
	connectPair(t, pull, push)
	for range 10 {
		if err := push.Send(psCtx(t), zmq4.NewStringMsg("m")); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(200 * time.Millisecond)
	pull.Close()
	timeout := time.After(time.Second)
	for {
		select {
		case e := <-events:
			if e.Type == zmq4.EventDisconnected {
				return
			}
		case <-timeout:
			t.Fatal("peer never saw the connection close")
		}
	}
}

func TestKnownBugPINGDeliveredAsMessage(t *testing.T) {
	ctx := psCtx(t)
	ep := freeEndpoint(t)
	router := zmq4.NewROUTER()
	t.Cleanup(func() { router.Close() })
	if err := router.Bind(ctx, ep); err != nil {
		t.Fatal(err)
	}
	raw, err := transport.Dial(ctx, ep)
	if err != nil {
		t.Fatal(err)
	}
	c, err := conn.ClientHandshake(ctx, raw, null.New(wire.Metadata{
		{Name: []byte("Socket-Type"), Value: []byte("DEALER")},
	}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	writeCommand(t, c, "PING", "\x00\x00")
	if err := c.WriteFrame(wire.Frame{Kind: wire.FrameMessage, Body: []byte("real")}); err != nil {
		t.Fatal(err)
	}
	m, err := router.Recv(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(m[1]); got != "real" {
		t.Fatalf("first message is %q", got)
	}
}
