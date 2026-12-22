package zmq4_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
)

type sendFunc func(context.Context, zmq4.Message) error

// sendUntilBlocked sends until the queue towards a peer that does not read is
// full and the context of the blocked Send expires.
func sendUntilBlocked(t *testing.T, send sendFunc, msg zmq4.Message) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		for {
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			err := send(ctx, msg)
			cancel()
			if err != nil {
				done <- err
				return
			}
		}
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Send = %v, want DeadlineExceeded", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Send ignores its context")
	}
}

func bindConnect(t *testing.T, transport string, srv, cli socket) {
	t.Helper()
	t.Cleanup(func() { cli.Close(); srv.Close() })
	ep := testEndpoint(t, transport)
	if err := srv.Bind(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	if err := cli.Connect(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
}

var big = make([]byte, 256<<10)

func TestBlockedSendHonoursContext(t *testing.T) {
	small := []zmq4.Option{zmq4.WithSndHWM(1), zmq4.WithRcvHWM(1)}
	for _, transport := range []string{"tcp", "inproc"} {
		t.Run(transport+"/PUSH", func(t *testing.T) {
			push := zmq4.NewPUSH(small...)
			bindConnect(t, transport, zmq4.NewPULL(small...), push)
			sendUntilBlocked(t, push.Send, zmq4.NewMsg(big))
		})
		t.Run(transport+"/DEALER", func(t *testing.T) {
			dealer := zmq4.NewDEALER(small...)
			bindConnect(t, transport, zmq4.NewROUTER(small...), dealer)
			sendUntilBlocked(t, dealer.Send, zmq4.NewMsg(big))
		})
		t.Run(transport+"/PAIR", func(t *testing.T) {
			pair := zmq4.NewPAIR(small...)
			bindConnect(t, transport, zmq4.NewPAIR(small...), pair)
			sendUntilBlocked(t, pair.Send, zmq4.NewMsg(big))
		})
		t.Run(transport+"/ROUTER", func(t *testing.T) {
			router := zmq4.NewROUTER(small...)
			dealer := zmq4.NewDEALER(append(small, zmq4.WithIdentity([]byte("d")))...)
			bindConnect(t, transport, router, dealer)
			sendUntilBlocked(t, router.Send, zmq4.Message{[]byte("d"), big})
		})
	}
}

// A reply that could not be queued in time can be sent again.
func TestREPSendCanBeRetriedAfterTimeout(t *testing.T) {
	rep := zmq4.NewREP(zmq4.WithSndHWM(1))
	dealer := zmq4.NewDEALER(zmq4.WithRcvHWM(1))
	bindConnect(t, "tcp", rep, dealer)

	const requests = 100
	for range requests {
		if err := dealer.Send(psCtx(t), zmq4.Message{nil, []byte("q")}); err != nil {
			t.Fatal(err)
		}
	}
	var replied int
	for ; replied < requests; replied++ {
		if _, err := rep.Recv(psCtx(t)); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		err := rep.Send(ctx, zmq4.NewMsg(big))
		cancel()
		if errors.Is(err, context.DeadlineExceeded) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if replied == requests {
		t.Fatal("REP.Send never blocked")
	}
	if _, err := rep.Recv(psCtx(t)); !errors.Is(err, zmq4.ErrState) {
		t.Fatalf("Recv with an unsent reply = %v, want ErrState", err)
	}

	got := make(chan error, 1)
	ctx := psCtx(t)
	go func() {
		for range replied + 1 {
			if _, err := dealer.Recv(ctx); err != nil {
				got <- err
				return
			}
		}
		got <- nil
	}()
	if err := rep.Send(ctx, zmq4.NewMsg(big)); err != nil {
		t.Fatalf("retried Send: %v", err)
	}
	if err := <-got; err != nil {
		t.Fatalf("dealer: %v", err)
	}
}

func TestREPSendWhileRecvBlocked(t *testing.T) {
	rep := zmq4.NewREP()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	t.Cleanup(func() { cancel(); <-done; rep.Close() })
	go func() {
		defer close(done)
		rep.Recv(ctx) //nolint:errcheck
	}()
	time.Sleep(50 * time.Millisecond)
	if err := rep.Send(psCtx(t), zmq4.NewStringMsg("x")); !errors.Is(err, zmq4.ErrState) {
		t.Fatalf("Send = %v, want ErrState", err)
	}
}
