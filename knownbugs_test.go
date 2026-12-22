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
