package zmq4_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/wire"
)

var fastReconnect = zmq4.WithReconnect(10*time.Millisecond, 100*time.Millisecond)

type msgSocket interface {
	socket
	Send(context.Context, zmq4.Message) error
}

func bindAt(t *testing.T, s socket, ep string) {
	t.Helper()
	// The port of a socket that has just closed can take a moment to free up.
	deadline := time.Now().Add(2 * time.Second)
	for {
		err := s.Bind(psCtx(t), ep)
		if err == nil {
			t.Cleanup(func() { s.Close() })
			return
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func connectTo(t *testing.T, s socket, ep string) {
	t.Helper()
	t.Cleanup(func() { s.Close() })
	if err := s.Connect(psCtx(t), ep); err != nil {
		t.Fatal(err)
	}
}

func stop(s socket) {
	s.Close()
	time.Sleep(50 * time.Millisecond) // let the other side notice
}

func recvString(t *testing.T, recv func(context.Context) (zmq4.Message, error)) string {
	t.Helper()
	msg, err := recv(psCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	return string(msg[len(msg)-1])
}

func numbered(t *testing.T, send func(context.Context, zmq4.Message) error, from, to int) {
	t.Helper()
	for i := from; i < to; i++ {
		if err := send(psCtx(t), zmq4.NewStringMsg(fmt.Sprint(i))); err != nil {
			t.Fatalf("Send %d: %v", i, err)
		}
	}
}

// What is sent while the server is down arrives, in order, once it is back.
func TestReconnectDeliversQueuedMessages(t *testing.T) {
	type pair struct {
		client func() msgSocket
		server func() (socket, func(context.Context) (zmq4.Message, error))
	}
	for name, p := range map[string]pair{
		"PUSH": {
			func() msgSocket { return zmq4.NewPUSH(fastReconnect) },
			func() (socket, func(context.Context) (zmq4.Message, error)) { s := zmq4.NewPULL(); return s, s.Recv },
		},
		"DEALER": {
			func() msgSocket { return zmq4.NewDEALER(fastReconnect) },
			func() (socket, func(context.Context) (zmq4.Message, error)) { s := zmq4.NewROUTER(); return s, s.Recv },
		},
		"PAIR": {
			func() msgSocket { return zmq4.NewPAIR(fastReconnect) },
			func() (socket, func(context.Context) (zmq4.Message, error)) { s := zmq4.NewPAIR(); return s, s.Recv },
		},
	} {
		t.Run(name, func(t *testing.T) {
			ep := freeEndpoint(t)
			first, recv := p.server()
			bindAt(t, first, ep)
			client := p.client()
			connectTo(t, client, ep)
			numbered(t, client.Send, 0, 1)
			recvString(t, recv)
			stop(first)

			numbered(t, client.Send, 1, 6)

			second, recv := p.server()
			bindAt(t, second, ep)
			for i := 1; i < 6; i++ {
				if got := recvString(t, recv); got != fmt.Sprint(i) {
					t.Fatalf("message %q, want %d", got, i)
				}
			}
		})
	}
}

func TestReconnectDisabled(t *testing.T) {
	ep := freeEndpoint(t)
	first := zmq4.NewPULL()
	bindAt(t, first, ep)
	push := zmq4.NewPUSH(zmq4.WithReconnect(0, 0))
	connectTo(t, push, ep)
	stop(first)

	second := zmq4.NewPULL()
	bindAt(t, second, ep)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := push.Send(ctx, zmq4.NewStringMsg("m")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Send = %v, want DeadlineExceeded", err)
	}
}

func TestReconnectREQ(t *testing.T) {
	ep := freeEndpoint(t)
	first := zmq4.NewREP()
	bindAt(t, first, ep)
	req := zmq4.NewREQ(fastReconnect)
	connectTo(t, req, ep)
	stop(first)

	second := zmq4.NewREP()
	bindAt(t, second, ep)
	if err := req.Send(psCtx(t), zmq4.NewStringMsg("q")); err != nil {
		t.Fatal(err)
	}
	recvString(t, second.Recv)
	if err := second.Send(psCtx(t), zmq4.NewStringMsg("a")); err != nil {
		t.Fatal(err)
	}
	recvString(t, req.Recv)
}

func TestReconnectROUTER(t *testing.T) {
	for name, tc := range map[string]struct {
		first, second []byte
		delivered     bool
	}{
		"anonymous":        {nil, nil, true},
		"same identity":    {[]byte("a"), []byte("a"), true},
		"another identity": {[]byte("a"), []byte("b"), false},
	} {
		t.Run(name, func(t *testing.T) {
			ep := freeEndpoint(t)
			dealer := func(id []byte) *zmq4.DEALER {
				if id == nil {
					return zmq4.NewDEALER()
				}
				return zmq4.NewDEALER(zmq4.WithIdentity(id))
			}
			first := dealer(tc.first)
			bindAt(t, first, ep)
			router := zmq4.NewROUTER(fastReconnect)
			connectTo(t, router, ep)
			numbered(t, first.Send, 0, 1)
			msg, err := router.Recv(psCtx(t))
			if err != nil {
				t.Fatal(err)
			}
			id := msg[0]
			stop(first)

			if err := router.Send(psCtx(t), zmq4.Message{id, []byte("queued")}); err != nil {
				t.Fatalf("Send while down: %v", err)
			}

			second := dealer(tc.second)
			bindAt(t, second, ep)
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			got, err := second.Recv(ctx)
			if delivered := err == nil; delivered != tc.delivered {
				t.Fatalf("Recv = %v, %v; want delivered=%v", got, err, tc.delivered)
			}
		})
	}
}

func TestReconnectSubscribers(t *testing.T) {
	for name, subscribe := range map[string]func(t *testing.T, ep string) func(context.Context) (zmq4.Message, error){
		"SUB": func(t *testing.T, ep string) func(context.Context) (zmq4.Message, error) {
			s := zmq4.NewSUB(fastReconnect)
			connectTo(t, s, ep)
			s.Subscribe("t")
			return s.Recv
		},
		"XSUB": func(t *testing.T, ep string) func(context.Context) (zmq4.Message, error) {
			s := zmq4.NewXSUB(fastReconnect)
			connectTo(t, s, ep)
			s.Subscribe("t")
			return s.Recv
		},
		"XSUB.Send": func(t *testing.T, ep string) func(context.Context) (zmq4.Message, error) {
			s := zmq4.NewXSUB(fastReconnect)
			connectTo(t, s, ep)
			if err := s.Send(psCtx(t), zmq4.NewStringMsg("\x01t")); err != nil {
				t.Fatal(err)
			}
			return s.Recv
		},
	} {
		t.Run(name, func(t *testing.T) {
			ep := freeEndpoint(t)
			first := zmq4.NewXPUB()
			bindAt(t, first, ep)
			recv := subscribe(t, ep)
			recvString(t, first.Recv)
			stop(first)

			second := zmq4.NewXPUB()
			bindAt(t, second, ep)
			if got := recvString(t, second.Recv); got != "\x01t" {
				t.Fatalf("subscription %q", got)
			}
			if err := second.Send(psCtx(t), zmq4.NewStringMsg("t")); err != nil {
				t.Fatal(err)
			}
			recvString(t, recv)
		})
	}
}

func TestReconnectPublisher(t *testing.T) {
	ep := freeEndpoint(t)
	first := zmq4.NewSUB()
	bindAt(t, first, ep)
	first.Subscribe("old")
	pub := zmq4.NewPUB(fastReconnect)
	connectTo(t, pub, ep)
	time.Sleep(50 * time.Millisecond)
	stop(first)

	// Queued under the old subscription, for a peer that may not want it.
	if err := pub.Send(psCtx(t), zmq4.NewStringMsg("old")); err != nil {
		t.Fatal(err)
	}

	second := zmq4.NewSUB()
	bindAt(t, second, ep)
	second.Subscribe("new")
	deadline := time.Now().Add(2 * time.Second)
	for {
		if err := pub.Send(psCtx(t), zmq4.NewStringMsg("new")); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		msg, err := second.Recv(ctx)
		cancel()
		if err == nil {
			if string(msg[0]) != "new" {
				t.Fatalf("received %q, which was not subscribed to", msg[0])
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("nothing arrived after the reconnect")
		}
	}
}

// downClient returns a PUSH whose server has gone away.
func downClient(t *testing.T, opts ...zmq4.Option) (*zmq4.PUSH, string) {
	t.Helper()
	ep := freeEndpoint(t)
	pull := zmq4.NewPULL()
	bindAt(t, pull, ep)
	push := zmq4.NewPUSH(append([]zmq4.Option{fastReconnect}, opts...)...)
	connectTo(t, push, ep)
	stop(pull)
	return push, ep
}

func TestSendBlockedOnDownPeer(t *testing.T) {
	blocked := func(t *testing.T) (*zmq4.PUSH, chan error, context.CancelFunc) {
		t.Helper()
		push, _ := downClient(t, zmq4.WithSndHWM(1))
		numbered(t, push.Send, 0, 1)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		done := make(chan error, 1)
		go func() { done <- push.Send(ctx, zmq4.NewStringMsg("m")) }()
		select {
		case err := <-done:
			t.Fatalf("Send did not wait: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
		return push, done, cancel
	}
	expect := func(t *testing.T, done chan error, want error) {
		t.Helper()
		select {
		case err := <-done:
			if !errors.Is(err, want) {
				t.Fatalf("Send = %v, want %v", err, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Send is still blocked")
		}
	}
	t.Run("context", func(t *testing.T) {
		_, done, cancel := blocked(t)
		cancel()
		expect(t, done, context.Canceled)
	})
	t.Run("close", func(t *testing.T) {
		push, done, _ := blocked(t)
		push.Close()
		expect(t, done, zmq4.ErrClosed)
	})
	t.Run("another peer", func(t *testing.T) {
		push, done, _ := blocked(t)
		ep := freeEndpoint(t)
		bindAt(t, zmq4.NewPULL(), ep)
		connectTo(t, push, ep)
		expect(t, done, nil)
	})
}

func TestSendPrefersConnectedPeer(t *testing.T) {
	push, _ := downClient(t)
	ep := freeEndpoint(t)
	pull := zmq4.NewPULL()
	bindAt(t, pull, ep)
	connectTo(t, push, ep)
	numbered(t, push.Send, 0, 10)
	recvN(t, pull.Recv, 10)
}

func TestSendDropPolicyOnFullQueue(t *testing.T) {
	push, _ := downClient(t, zmq4.WithSndHWM(1), zmq4.WithSndHWMPolicy(zmq4.Drop))
	numbered(t, push.Send, 0, 3)
}

func TestPollOutWhileDown(t *testing.T) {
	push, _ := downClient(t, zmq4.WithSndHWM(1))
	poller := zmq4.NewPoller()
	if err := poller.Add(push, zmq4.POLLOUT); err != nil {
		t.Fatal(err)
	}
	if events, err := poller.Poll(0); err != nil || len(events) != 1 {
		t.Fatalf("Poll = %v, %v; want POLLOUT", events, err)
	}
	numbered(t, push.Send, 0, 1)
	if events, err := poller.Poll(0); err != nil || len(events) != 0 {
		t.Fatalf("Poll = %v, %v; want nothing", events, err)
	}
}

func TestCloseWhileDown(t *testing.T) {
	// within runs Close and fails unless it takes between min and max.
	within := func(t *testing.T, s socket, min, max time.Duration) {
		t.Helper()
		start := time.Now()
		s.Close()
		if d := time.Since(start); d < min || d > max {
			t.Fatalf("Close took %v, want %v to %v", d, min, max)
		}
	}
	t.Run("no linger", func(t *testing.T) {
		before := runtime.NumGoroutine()
		push, _ := downClient(t)
		numbered(t, push.Send, 0, 3)
		within(t, push, 0, 500*time.Millisecond)
		waitForGoroutines(t, before)
	})
	t.Run("linger expires", func(t *testing.T) {
		push, _ := downClient(t, zmq4.WithLinger(300*time.Millisecond))
		numbered(t, push.Send, 0, 3)
		within(t, push, 250*time.Millisecond, time.Second)
	})
	t.Run("linger with nothing queued", func(t *testing.T) {
		push, _ := downClient(t, zmq4.WithLinger(5*time.Second))
		within(t, push, 0, 500*time.Millisecond)
	})
	t.Run("server returns while lingering", func(t *testing.T) {
		push, ep := downClient(t, zmq4.WithLinger(3*time.Second))
		numbered(t, push.Send, 0, 3)
		closed := make(chan struct{})
		go func() { push.Close(); close(closed) }()
		time.Sleep(100 * time.Millisecond)
		pull := zmq4.NewPULL()
		bindAt(t, pull, ep)
		recvN(t, pull.Recv, 3)
		select {
		case <-closed:
		case <-time.After(2 * time.Second):
			t.Fatal("Close did not return after flushing")
		}
	})
}

// A server that drops every client right after the handshake is not retried at
// the initial rate for ever.
func TestReconnectBacksOff(t *testing.T) {
	ep := freeEndpoint(t)
	server := zmq4.NewPAIR()
	bindAt(t, server, ep)
	first := zmq4.NewPAIR()
	connectTo(t, first, ep)
	time.Sleep(50 * time.Millisecond)

	events := make(chan zmq4.SocketEvent, 1000)
	second := zmq4.NewPAIR(zmq4.WithReconnect(10*time.Millisecond, time.Second), zmq4.WithMonitor(events))
	connectTo(t, second, ep)
	time.Sleep(time.Second)
	var attempts int
	for len(events) > 0 {
		if ev := <-events; ev.Type == zmq4.EventConnected {
			attempts++
		}
	}
	if attempts < 2 || attempts > 12 {
		t.Fatalf("%d attempts in a second", attempts)
	}
}

// A server that stops answering is dropped by the heartbeat and dialled again.
func TestReconnectAfterHeartbeatTimeout(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	accepted := make(chan struct{}, 10)
	go func() {
		for {
			raw, err := ln.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { raw.Close() })
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			mech := null.New(wire.Metadata{{Name: []byte("Socket-Type"), Value: []byte("PULL")}})
			if _, err := conn.ServerHandshake(ctx, raw, mech); err == nil {
				accepted <- struct{}{} // and never read or write again
			}
			cancel()
		}
	}()

	push := zmq4.NewPUSH(fastReconnect, zmq4.WithHeartbeat(50*time.Millisecond, 100*time.Millisecond))
	connectTo(t, push, "tcp://"+ln.Addr().String())
	for range 2 {
		select {
		case <-accepted:
		case <-time.After(2 * time.Second):
			t.Fatal("no reconnect after the heartbeat timed out")
		}
	}
}
