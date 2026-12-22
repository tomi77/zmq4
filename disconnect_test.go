package zmq4_test

import (
	"context"
	"errors"
	"io"
	"net"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/wire"
)

type socket interface {
	Bind(context.Context, string) error
	Connect(context.Context, string) error
	Close() error
}

var noReconnect = zmq4.WithReconnect(0, 0)

// waitForGoroutines polls until at most limit goroutines are running.
func waitForGoroutines(t *testing.T, limit int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for runtime.NumGoroutine() > limit {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines running, want at most %d", runtime.NumGoroutine(), limit)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestDisconnectedPeerGoroutinesExit(t *testing.T) {
	const rounds = 30
	for _, tc := range []struct {
		name string
		srv  func() socket
		cli  func() socket
	}{
		// The client gives up on a lost server, so that nothing is left of it.
		{"PUSH-PULL", func() socket { return zmq4.NewPULL() }, func() socket { return zmq4.NewPUSH(noReconnect) }},
		{"PUB-SUB", func() socket { return zmq4.NewPUB() }, func() socket { return zmq4.NewSUB(noReconnect) }},
		{"XPUB-XSUB", func() socket { return zmq4.NewXPUB() }, func() socket { return zmq4.NewXSUB(noReconnect) }},
		{"PAIR", func() socket { return zmq4.NewPAIR() }, func() socket { return zmq4.NewPAIR(noReconnect) }},
	} {
		for _, transport := range []string{"tcp", "inproc"} {
			t.Run(tc.name+"/"+transport+"/connecting side leaves", func(t *testing.T) {
				ep := testEndpoint(t, transport)
				srv := tc.srv()
				t.Cleanup(func() { srv.Close() })
				if err := srv.Bind(psCtx(t), ep); err != nil {
					t.Fatal(err)
				}
				before := runtime.NumGoroutine()
				for range rounds {
					c := tc.cli()
					if err := c.Connect(psCtx(t), ep); err != nil {
						t.Fatal(err)
					}
					time.Sleep(2 * time.Millisecond)
					c.Close()
				}
				waitForGoroutines(t, before+5)
			})

			t.Run(tc.name+"/"+transport+"/bound side leaves", func(t *testing.T) {
				cli := tc.cli()
				t.Cleanup(func() { cli.Close() })
				before := runtime.NumGoroutine()
				// PAIR takes one peer at a time, so each must be gone before the next.
				for i := range rounds {
					ep := testEndpoint(t, transport) + "-" + strings.Repeat("x", i)
					if transport == "tcp" {
						ep = freeEndpoint(t)
					}
					srv := tc.srv()
					if err := srv.Bind(psCtx(t), ep); err != nil {
						t.Fatal(err)
					}
					if err := cli.Connect(psCtx(t), ep); err != nil {
						t.Fatal(err)
					}
					time.Sleep(2 * time.Millisecond)
					srv.Close()
					time.Sleep(2 * time.Millisecond)
				}
				waitForGoroutines(t, before+5)
			})
		}
	}
}

func testEndpoint(t *testing.T, transport string) string {
	t.Helper()
	if transport == "tcp" {
		return freeEndpoint(t)
	}
	return "inproc://" + t.Name()
}

// The peer half-closes and keeps reading, so EOF here proves the socket closed
// its end of the connection, not just its goroutines.
func TestConnectionClosedAfterPeerStopsSending(t *testing.T) {
	for _, tc := range []struct {
		name, peerType string
		srv            func() socket
	}{
		{"PULL", "PUSH", func() socket { return zmq4.NewPULL() }},
		{"PUB", "SUB", func() socket { return zmq4.NewPUB() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := tc.srv()
			t.Cleanup(func() { srv.Close() })
			ep := freeEndpoint(t)
			if err := srv.Bind(psCtx(t), ep); err != nil {
				t.Fatal(err)
			}
			raw, err := net.Dial("tcp", strings.TrimPrefix(ep, "tcp://"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { raw.Close() })
			if _, err := conn.ClientHandshake(psCtx(t), raw, null.New(wire.Metadata{
				{Name: []byte("Socket-Type"), Value: []byte(tc.peerType)},
			})); err != nil {
				t.Fatal(err)
			}
			time.Sleep(50 * time.Millisecond) // let the socket register the peer
			if err := raw.(*net.TCPConn).CloseWrite(); err != nil {
				t.Fatal(err)
			}
			if err := raw.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
				t.Fatal(err)
			}
			if _, err := io.Copy(io.Discard, raw); err != nil {
				t.Fatalf("connection still open: %v", err)
			}
		})
	}
}

// A Send blocked on a full queue moves to another peer when its peer leaves.
func TestBlockedSendMovesToAnotherPeer(t *testing.T) {
	push := zmq4.NewPUSH(zmq4.WithSndHWM(1))
	slow := zmq4.NewPULL(zmq4.WithRcvHWM(1))
	next := zmq4.NewPULL()
	t.Cleanup(func() { push.Close(); slow.Close(); next.Close() })
	ep := freeEndpoint(t)
	if err := push.Bind(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	if err := slow.Connect(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	sent := make(chan error)
	go func() {
		for ctx.Err() == nil {
			err := push.Send(ctx, zmq4.NewMsg(make([]byte, 1<<20)))
			select {
			case sent <- err:
			case <-ctx.Done():
			}
		}
	}()
	// drain until Send stops returning: it is now blocked on the full queue.
	for blocked := false; !blocked; {
		select {
		case err := <-sent:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(300 * time.Millisecond):
			blocked = true
		}
	}

	slow.Close()
	if err := next.Connect(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-sent:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("Send: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Send still blocked after its peer left")
	}
	if _, err := next.Recv(psCtx(t)); err != nil {
		t.Fatalf("new peer got nothing: %v", err)
	}
}

func TestCloseWithFullReceiveQueueClosesConnection(t *testing.T) {
	events := make(chan zmq4.SocketEvent, 100)
	pull := zmq4.NewPULL(zmq4.WithRcvHWM(1))
	push := zmq4.NewPUSH(zmq4.WithMonitor(events))
	t.Cleanup(func() { push.Close(); pull.Close() })
	ep := freeEndpoint(t)
	if err := pull.Bind(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
	if err := push.Connect(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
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
