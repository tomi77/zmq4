package zmq4_test

import (
	"bytes"
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/tomi77/zmq4"
	"github.com/tomi77/zmq4/internal/conn"
	"github.com/tomi77/zmq4/internal/security/null"
	"github.com/tomi77/zmq4/internal/wire"
)

type immSocket interface {
	msgSocket
	Recv(context.Context) (zmq4.Message, error)
}

// lossSeen is how long a closed loopback connection gets to be noticed.
const lossSeen = 300 * time.Millisecond

func recvBody(t *testing.T, s immSocket) string {
	t.Helper()
	msg, err := s.Recv(psCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	return string(msg[len(msg)-1])
}

func sendWithin(s msgSocket, d time.Duration, body []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	return s.Send(ctx, zmq4.NewMsg(body))
}

// Without a connection Send takes nothing, so nothing arrives later, and the
// socket still reconnects by itself.
func TestImmediateSendWaitsWhileDisconnected(t *testing.T) {
	for _, tc := range []struct {
		name           string
		client, server func(...zmq4.Option) immSocket
	}{
		{"DEALER",
			func(o ...zmq4.Option) immSocket { return zmq4.NewDEALER(o...) },
			func(o ...zmq4.Option) immSocket { return zmq4.NewROUTER(o...) }},
		{"PUSH",
			func(o ...zmq4.Option) immSocket { return pushOnly{zmq4.NewPUSH(o...)} },
			func(o ...zmq4.Option) immSocket { return pullOnly{zmq4.NewPULL(o...)} }},
		{"PAIR",
			func(o ...zmq4.Option) immSocket { return zmq4.NewPAIR(o...) },
			func(o ...zmq4.Option) immSocket { return zmq4.NewPAIR(o...) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ep := freeEndpoint(t)
			server := tc.server()
			bindAt(t, server, ep)
			client := tc.client(quickReconnect, zmq4.WithImmediate())
			connectTo(t, client, ep)
			if err := sendWithin(client, time.Second, []byte("first")); err != nil {
				t.Fatal(err)
			}
			if got := recvBody(t, server); got != "first" {
				t.Fatalf("got %q", got)
			}

			server.Close()
			time.Sleep(lossSeen)
			if err := sendWithin(client, lossSeen, []byte("stale")); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Send without a connection: %v, want deadline exceeded", err)
			}

			// A Send that waits through the outage goes out after it.
			waited := make(chan error, 1)
			go func() { waited <- sendWithin(client, 5*time.Second, []byte("waited")) }()
			select {
			case err := <-waited:
				t.Fatalf("Send returned without a connection: %v", err)
			case <-time.After(lossSeen):
			}
			server = tc.server()
			defer server.Close()
			bindAt(t, server, ep)
			if err := <-waited; err != nil {
				t.Fatal(err)
			}
			if got := recvBody(t, server); got != "waited" {
				t.Errorf("got %q after the reconnect, want %q", got, "waited")
			}
		})
	}
}

type pushOnly struct{ *zmq4.PUSH }

func (pushOnly) Recv(context.Context) (zmq4.Message, error) { panic("PUSH does not receive") }

type pullOnly struct{ *zmq4.PULL }

func (pullOnly) Send(context.Context, zmq4.Message) error { panic("PULL does not send") }

// With another peer connected, Send uses it.
func TestImmediateSendUsesTheOtherPeer(t *testing.T) {
	lost, kept := zmq4.NewROUTER(), zmq4.NewROUTER()
	defer kept.Close()
	lostEP, keptEP := freeEndpoint(t), freeEndpoint(t)
	bindAt(t, lost, lostEP)
	bindAt(t, kept, keptEP)
	client := zmq4.NewDEALER(quickReconnect, zmq4.WithImmediate())
	connectTo(t, client, lostEP)
	if err := client.Connect(psCtx(t), keptEP); err != nil {
		t.Fatal(err)
	}
	lost.Close()
	time.Sleep(lossSeen)
	sendNumbered(t, client, 20)
	for range 20 {
		recvBody(t, kept)
	}
}

// What was queued and not written to the lost connection is dropped, and a Send
// that was waiting for room in that queue waits for the next connection.
func TestImmediateDropsWhatWasQueued(t *testing.T) {
	ep := freeEndpoint(t)
	server := zmq4.NewPULL(zmq4.WithRcvHWM(1))
	bindAt(t, server, ep)
	client := zmq4.NewPUSH(quickReconnect, zmq4.WithImmediate(), zmq4.WithSndHWM(4))
	connectTo(t, client, ep)

	// The server reads nothing, so this fills the kernel's buffers and then the
	// queue.
	old := bytes.Repeat([]byte("o"), 1<<20)
	for sendWithin(client, lossSeen, old) == nil {
	}
	waited := make(chan error, 1)
	go func() { waited <- sendWithin(client, 5*time.Second, []byte("new")) }()
	time.Sleep(50 * time.Millisecond)

	server.Close()
	select {
	case err := <-waited:
		t.Fatalf("the waiting Send returned on the loss: %v", err)
	case <-time.After(lossSeen):
	}
	server = zmq4.NewPULL()
	defer server.Close()
	bindAt(t, server, ep)
	if err := <-waited; err != nil {
		t.Fatal(err)
	}
	msg, err := server.Recv(psCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	if string(msg[0]) != "new" {
		t.Errorf("the next connection got %d old bytes first", len(msg[0]))
	}
}

// pingServer is a ROUTER that loses its first connection and hands the later
// ones to serve, which decides what becomes of the PING.
func pingServer(t *testing.T, serve func(n int, raw net.Conn)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for i := 0; ; i++ {
			raw, err := ln.Accept()
			if err != nil {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			_, err = conn.ServerHandshake(ctx, raw,
				null.New(wire.Metadata{{Name: []byte("Socket-Type"), Value: []byte("ROUTER")}}))
			cancel()
			if err != nil || i == 0 {
				raw.Close()
				continue
			}
			t.Cleanup(func() { raw.Close() })
			go serve(i, raw)
		}
	}()
	return "tcp://" + ln.Addr().String()
}

// readUntil reads bytes, not frames: ReadFrame would answer the PING.
func readUntil(raw net.Conn, want string) bool {
	var all []byte
	buf := make([]byte, 4096)
	for {
		n, err := raw.Read(buf)
		all = append(all, buf[:n]...)
		if bytes.Contains(all, []byte(want)) {
			return true
		}
		if err != nil {
			return false
		}
	}
}

// A ROUTER can turn a reconnect away after the handshake. Nothing is taken for
// such a connection: the Send waits for one that the peer confirms.
func TestImmediateWaitsForThePeerToTakeTheReconnect(t *testing.T) {
	received := make(chan int, 1)
	ep := pingServer(t, func(n int, raw net.Conn) {
		if n == 1 { // turned away, once the client had time to write
			time.Sleep(200 * time.Millisecond)
			raw.Close()
			return
		}
		if readUntil(raw, "command") {
			received <- n
		}
	})
	client := zmq4.NewDEALER(quickReconnect, zmq4.WithImmediate(), zmq4.WithHandshakeTimeout(500*time.Millisecond))
	connectTo(t, client, ep)
	time.Sleep(100 * time.Millisecond) // on the second connection, unconfirmed

	start := time.Now()
	if err := sendWithin(client, 5*time.Second, []byte("command")); err != nil {
		t.Fatal(err)
	}
	// The third connection never answers PING, so it counts after the timeout.
	if d := time.Since(start); d < 400*time.Millisecond {
		t.Errorf("Send returned after %v, before the connection was confirmed", d)
	}
	select {
	case n := <-received:
		if n != 2 {
			t.Errorf("received on connection %d, want 2", n)
		}
	case <-time.After(3 * time.Second):
		t.Error("the message was lost")
	}
}

// A ROUTER that connects has no route while there is no connection.
func TestImmediateRouterHasNoRouteWhileDisconnected(t *testing.T) {
	ep := freeEndpoint(t)
	server := zmq4.NewDEALER(zmq4.WithIdentity([]byte("srv")))
	bindAt(t, server, ep)
	client := zmq4.NewROUTER(quickReconnect, zmq4.WithImmediate())
	connectTo(t, client, ep)
	server.Close()
	time.Sleep(lossSeen)
	err := client.Send(psCtx(t), zmq4.NewMsg([]byte("srv"), []byte("stale")))
	if !errors.Is(err, zmq4.ErrNoRoute) {
		t.Errorf("Send: %v, want ErrNoRoute", err)
	}

	server = zmq4.NewDEALER(zmq4.WithIdentity([]byte("srv")))
	defer server.Close()
	bindAt(t, server, ep)
	for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		err = client.Send(psCtx(t), zmq4.NewMsg([]byte("srv"), []byte("fresh")))
		if err == nil {
			break
		}
		if !errors.Is(err, zmq4.ErrNoRoute) || time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
	if got := recvBody(t, server); got != "fresh" {
		t.Errorf("got %q after the reconnect", got)
	}
}

// REQ too waits for a connection, and works on the next one.
func TestImmediateREQAcrossAnOutage(t *testing.T) {
	ep := freeEndpoint(t)
	serve := func() *zmq4.REP {
		rep := zmq4.NewREP()
		bindAt(t, rep, ep)
		go func() {
			for {
				msg, err := rep.Recv(context.Background())
				if err != nil || rep.Send(context.Background(), msg) != nil {
					return
				}
			}
		}()
		return rep
	}
	server := serve()
	client := zmq4.NewREQ(quickReconnect, zmq4.WithImmediate())
	connectTo(t, client, ep)
	roundTrip := func(body string) {
		t.Helper()
		if err := sendWithin(client, 3*time.Second, []byte(body)); err != nil {
			t.Fatal(err)
		}
		if got := recvBody(t, client); got != body {
			t.Errorf("got %q, want %q", got, body)
		}
	}
	roundTrip("before")
	server.Close()
	time.Sleep(lossSeen)
	if err := sendWithin(client, lossSeen, []byte("stale")); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Send without a connection: %v", err)
	}
	server = serve()
	defer server.Close()
	roundTrip("after")
}

// A publisher keeps nothing for a subscriber that it has lost.
func TestImmediatePublisherKeepsNothing(t *testing.T) {
	ep := freeEndpoint(t)
	sub := zmq4.NewSUB()
	sub.Subscribe("")
	bindAt(t, sub, ep)
	pub := zmq4.NewPUB(quickReconnect, zmq4.WithImmediate())
	connectTo(t, pub, ep)
	sub.Close()
	time.Sleep(lossSeen)
	if err := pub.Send(psCtx(t), zmq4.NewStringMsg("stale")); err != nil {
		t.Fatal(err)
	}
	sub = zmq4.NewSUB()
	defer sub.Close()
	sub.Subscribe("")
	bindAt(t, sub, ep)
	time.Sleep(lossSeen)
	if err := pub.Send(psCtx(t), zmq4.NewStringMsg("fresh")); err != nil {
		t.Fatal(err)
	}
	msg, err := sub.Recv(psCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	if string(msg[0]) != "fresh" {
		t.Errorf("got %q, want %q", msg[0], "fresh")
	}
}

// A Poller does not call a socket writable that would not take a message.
func TestImmediatePollerWhileDisconnected(t *testing.T) {
	ep := freeEndpoint(t)
	server := zmq4.NewROUTER()
	bindAt(t, server, ep)
	client := zmq4.NewDEALER(quickReconnect, zmq4.WithImmediate())
	connectTo(t, client, ep)
	poller := zmq4.NewPoller()
	if err := poller.Add(client, zmq4.POLLOUT); err != nil {
		t.Fatal(err)
	}
	server.Close()
	time.Sleep(lossSeen)
	if got, err := poller.Poll(0); err != nil || len(got) != 0 {
		t.Errorf("Poll without a connection: %v, %v", got, err)
	}
	server = zmq4.NewROUTER()
	defer server.Close()
	bindAt(t, server, ep)
	if got, err := poller.Poll(3 * time.Second); err != nil || len(got) != 1 {
		t.Errorf("Poll after the reconnect: %v, %v", got, err)
	}
}
