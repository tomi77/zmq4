package zmq4_test

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/wire"
)

type duplex interface {
	msgSocket
	Recv(context.Context) (zmq4.Message, error)
}

// A Recv waiting while the server goes away must not take the queue with it.
func TestReconnectWhileReceiving(t *testing.T) {
	for name, tc := range map[string]struct {
		client, server func() duplex
	}{
		"DEALER": {
			func() duplex { return zmq4.NewDEALER(fastReconnect) },
			func() duplex { return zmq4.NewDEALER() },
		},
		"PAIR": {
			func() duplex { return zmq4.NewPAIR(fastReconnect) },
			func() duplex { return zmq4.NewPAIR() },
		},
		"ROUTER": {
			func() duplex { return zmq4.NewROUTER(fastReconnect) },
			func() duplex { return zmq4.NewDEALER(zmq4.WithIdentity([]byte("s"))) },
		},
	} {
		t.Run(name, func(t *testing.T) {
			ep := freeEndpoint(t)
			first := tc.server()
			bindAt(t, first, ep)
			client := tc.client()
			connectTo(t, client, ep)
			msg := zmq4.NewStringMsg("queued")
			if name == "ROUTER" {
				msg = zmq4.Message{[]byte("s"), []byte("queued")}
			}

			ctx, cancel := context.WithCancel(context.Background())
			received := make(chan struct{})
			go func() {
				defer close(received)
				client.Recv(ctx)
			}()
			t.Cleanup(func() { cancel(); <-received })
			time.Sleep(50 * time.Millisecond)
			stop(first)

			sendCtx, sendCancel := context.WithTimeout(context.Background(), time.Second)
			defer sendCancel()
			if err := client.Send(sendCtx, msg); err != nil {
				t.Fatalf("Send while down: %v", err)
			}

			second := tc.server()
			bindAt(t, second, ep)
			recvString(t, second.Recv)
		})
	}
}

// Only ROUTER routes by identity: the others keep their queue whoever returns.
func TestReconnectKeepsQueueForNewIdentity(t *testing.T) {
	ep := freeEndpoint(t)
	first := zmq4.NewPULL(zmq4.WithIdentity([]byte("a")))
	bindAt(t, first, ep)
	push := zmq4.NewPUSH(fastReconnect)
	connectTo(t, push, ep)
	stop(first)
	numbered(t, push.Send, 0, 3)
	second := zmq4.NewPULL(zmq4.WithIdentity([]byte("b")))
	bindAt(t, second, ep)
	recvN(t, second.Recv, 3)
}

// A connection that only stopped taking data still has its queue to fill.
func TestQueueAfterFailedWrite(t *testing.T) {
	dir, err := os.MkdirTemp("", "zmq")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "s")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	gone := make(chan struct{})
	go func() {
		raw, err := ln.Accept()
		if err != nil {
			return
		}
		ln.Close() // no reconnect can succeed
		raw.(*net.UnixConn).SetWriteBuffer(1 << 20)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		mech := null.New(wire.Metadata{{Name: []byte("Socket-Type"), Value: []byte("DEALER")}})
		c, err := conn.ServerHandshake(ctx, raw, mech)
		if err != nil {
			return
		}
		for range 200 {
			c.WriteFrame(wire.Frame{Kind: wire.FrameMessage, Body: make([]byte, 64)})
		}
		c.Close()
		close(gone)
	}()

	dealer := zmq4.NewDEALER(fastReconnect, zmq4.WithRcvHWM(1))
	connectTo(t, dealer, "ipc://"+strings.TrimPrefix(path, "ipc://"))
	select {
	case <-gone:
	case <-time.After(2 * time.Second):
		t.Fatal("the server did not finish")
	}

	numbered(t, dealer.Send, 0, 1) // the write fails
	time.Sleep(50 * time.Millisecond)
	poller := zmq4.NewPoller()
	if err := poller.Add(dealer, zmq4.POLLOUT); err != nil {
		t.Fatal(err)
	}
	if events, err := poller.Poll(0); err != nil || len(events) != 1 {
		t.Fatalf("Poll = %v, %v; want POLLOUT", events, err)
	}
	numbered(t, dealer.Send, 1, 3)
}
