package zmq4_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

// cancelSoon returns a context cancelled while a handshake is likely under way.
func cancelSoon() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(time.Duration(rand.IntN(120))*time.Microsecond, cancel)
	return ctx, cancel
}

// A peer that closes as soon as it has connected must not take the process down.
func TestInprocPeerClosingRightAfterConnect(t *testing.T) {
	srv := zmq4.NewDEALER(zmq4.WithSndHWMPolicy(zmq4.Drop))
	defer srv.Close()
	if err := srv.Bind(psCtx(t), "inproc://link-close"); err != nil {
		t.Fatal(err)
	}
	// With no peer, Send waits: the context has to be able to end it.
	sending, stopSending := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		for sending.Err() == nil {
			srv.Send(sending, zmq4.NewStringMsg("x")) //nolint:errcheck
			time.Sleep(20 * time.Microsecond)
		}
	}()
	defer func() { stopSending(); <-stopped }()
	// The window is narrow: keep trying for a while.
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); {
		c := zmq4.NewDEALER()
		if err := c.Connect(context.Background(), "inproc://link-close"); err != nil {
			t.Fatal(err)
		}
		for range rand.IntN(300) {
		}
		c.Close()
	}
}

// A handshake that only one side gives up on must not leave the other with a
// dead peer: a PAIR server would stay taken for ever.
func TestInprocAbandonedConnectFreesPAIR(t *testing.T) {
	for i := range 3000 {
		name := fmt.Sprintf("inproc://link-pair-%d", i)
		srv := zmq4.NewPAIR()
		if err := srv.Bind(psCtx(t), name); err != nil {
			t.Fatal(err)
		}
		a := zmq4.NewPAIR()
		ctx, cancel := cancelSoon()
		err := a.Connect(ctx, name)
		a.Close()
		cancel()
		if err != nil {
			exchangeWithFreshPAIR(t, srv, name, i)
		}
		srv.Close()
	}
}

func exchangeWithFreshPAIR(t *testing.T, srv *zmq4.PAIR, name string, round int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	// The slot is freed by the server's own goroutines: give them a moment.
	for {
		b := zmq4.NewPAIR()
		defer b.Close()
		if err := b.Connect(ctx, name); err == nil {
			sctx, done := context.WithTimeout(ctx, 100*time.Millisecond)
			err = b.Send(sctx, zmq4.NewStringMsg("hi"))
			if err == nil {
				_, err = srv.Recv(sctx)
			}
			done()
			if err == nil {
				return
			}
		}
		if ctx.Err() != nil {
			t.Fatalf("round %d: the server still holds the abandoned peer", round)
		}
		time.Sleep(time.Millisecond)
	}
}

// Nothing was sent, so there is nothing to linger for.
func TestInprocAbandonedConnectDoesNotHoldClose(t *testing.T) {
	for i := range 3000 {
		name := fmt.Sprintf("inproc://link-linger-%d", i)
		srv := zmq4.NewPUSH(zmq4.WithLinger(-1))
		if err := srv.Bind(psCtx(t), name); err != nil {
			t.Fatal(err)
		}
		c := zmq4.NewPULL()
		ctx, cancel := cancelSoon()
		c.Connect(ctx, name) //nolint:errcheck
		c.Close()
		cancel()
		closesQuickly(t, srv)
	}
}
